#include "network/EventLoop.hpp"

#include <stdexcept>
#include <system_error>
#include <utility>

namespace mq
{
    namespace
    {
        constexpr std::uint64_t listener_id = 0;
        constexpr std::uint64_t response_id = 1;
        constexpr std::uint32_t read_events = EPOLLIN | EPOLLRDHUP;

        // Keep client failures local. Errors from epoll itself must propagate.
        bool advance(Connection &connection, std::uint32_t events, std::optional<std::string> &request)
        {
            if (events & (EPOLLERR | EPOLLHUP))
                return false;

            try
            {
                if (connection.state() == Connection::State::Reading && (events & read_events))
                    request = connection.readRequest();
                else if (connection.state() == Connection::State::Writing && (events & EPOLLOUT))
                    connection.flushResponse();
                return connection.state() != Connection::State::PeerClosed;
            }
            catch (const std::invalid_argument &) // Empty frame
            {
                return false;
            }
            catch (const std::length_error &) // Oversized frame
            {
                return false;
            }
            catch (const std::runtime_error &) // Truncated frame or socket error
            {
                return false;
            }
        }
    }

    EventLoop::EventLoop(std::uint16_t port, std::uint32_t max_body_bytes, std::size_t response_capacity)
        : listener_(port, SocketMode::NonBlocking), responses_(response_capacity, max_body_bytes),
          max_body_bytes_(max_body_bytes)
    {
        poller_.add(listener_.nativeHandle(), listener_id, EPOLLIN); // TCP server socket
        poller_.add(responses_.nativeHandle(), response_id, EPOLLIN); // Response queue notification
    }

    void EventLoop::acceptOne()
    {
        // Level-triggered epoll reports the listener again if more clients are waiting.
        auto socket = listener_.tryAccept();
        if (!socket)
            return;
        if (next_id_ == listener_id)
            throw std::overflow_error("Connection IDs exhausted");

        const auto id = next_id_++;
        poller_.add(socket->nativeHandle(), id, read_events);
        connections_.try_emplace(id, id, std::move(*socket), max_body_bytes_);
    }

    std::vector<EventLoop::RequestFrame> EventLoop::runOnce(int timeout_ms)
    {
        std::vector<RequestFrame> requests;
        for (const auto &event : poller_.wait(timeout_ms))
        {
            const auto id = event.data.u64;
            if (id == listener_id)
            {
                if (event.events & (EPOLLERR | EPOLLHUP))
                    throw std::runtime_error("Listener failed");
                acceptOne();
                continue;
            }

            if (id == response_id)
            {
                if (event.events & (EPOLLERR | EPOLLHUP))
                    throw std::runtime_error("Response notification failed");
                for (auto &response : responses_.drain())
                    queueResponse(response.connection_id, std::move(response.body));
                continue;
            }

            auto it = connections_.find(id);
            if (it == connections_.end())
                continue;

            auto &connection = it->second;
            const auto before = connection.state();
            std::optional<std::string> request;
            if (!advance(connection, event.events, request))
            {
                closeConnection(id);
                continue;
            }

            if (request)
            {
                // Pause reads until the reply is sent. Errors and hangups still arrive.
                poller_.modify(connection.nativeHandle(), id, 0);
                requests.push_back({id, std::move(*request)});
            }
            else if (before == Connection::State::Writing && connection.state() == Connection::State::Reading)
                poller_.modify(connection.nativeHandle(), id, read_events);
        }
        return requests;
    }

    void EventLoop::closeConnection(std::uint64_t id)
    {
        auto it = connections_.find(id);
        if (it == connections_.end())
            return;
        poller_.remove(it->second.nativeHandle());
        connections_.erase(it);
    }

    bool EventLoop::queueResponse(std::uint64_t id, std::string body)
    {
        auto it = connections_.find(id);
        if (it == connections_.end())
            return false;
        it->second.queueResponse(std::move(body));
        poller_.modify(it->second.nativeHandle(), id, EPOLLOUT);
        return true;
    }
}
