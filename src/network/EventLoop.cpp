#include "network/EventLoop.hpp"

#include <chrono>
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

    EventLoop::EventLoop(std::uint16_t port, std::uint32_t max_body_bytes, std::size_t response_capacity,
                         DisconnectHandler on_disconnect, bool tcp_no_delay)
        : listener_(port, SocketMode::NonBlocking), responses_(response_capacity, max_body_bytes),
          max_body_bytes_(max_body_bytes), on_disconnect_(std::move(on_disconnect)), tcp_no_delay_(tcp_no_delay)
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

        if (tcp_no_delay_)
            socket->enableNoDelay();
        const auto id = next_id_++;
        poller_.add(socket->nativeHandle(), id, read_events);
        connections_.try_emplace(id, id, std::move(*socket), max_body_bytes_);
    }

    std::vector<EventLoop::RequestFrame> EventLoop::runOnce(int timeout_ms)
    {
        const bool draining = listener_.nativeHandle() == -1;
        if (draining && connections_.empty())
            throw std::logic_error("Event loop has stopped");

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
                {
                    // A queued CLAIM can run after its socket was removed.
                    if (!queueResponse(response.connection_id, std::move(response.body)) && on_disconnect_)
                        on_disconnect_(response.connection_id);
                }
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
            {
                if (draining)
                    closeConnection(id);
                else
                    poller_.modify(connection.nativeHandle(), id, read_events);
            }
        }
        return requests;
    }

    bool EventLoop::drainAndClose(int timeout_ms)
    {
        using namespace std::chrono;
        if (timeout_ms < 0)
            throw std::invalid_argument("Negative drain timeout");
        const auto deadline = steady_clock::now() + milliseconds(timeout_ms);
        listener_.close();
        // Closing the sole descriptor also removes it from epoll. Only sockets
        // awaiting a worker reply or finishing a write still need service.
        std::erase_if(connections_, [this](const auto &entry) {
            if (entry.second.state() != Connection::State::Reading)
                return false;
            if (on_disconnect_)
                on_disconnect_(entry.first);
            return true;
        });

        while (!connections_.empty())
        {
            const auto remaining = ceil<milliseconds>(deadline - steady_clock::now());
            if (remaining.count() <= 0)
            {
                while (!connections_.empty())
                    closeConnection(connections_.begin()->first);
                return false;
            }
            (void)runOnce(static_cast<int>(remaining.count()));
        }
        return true;
    }

    void EventLoop::closeConnection(std::uint64_t id)
    {
        auto it = connections_.find(id);
        if (it == connections_.end())
            return;
        poller_.remove(it->second.nativeHandle());
        connections_.erase(it);
        if (on_disconnect_)
            on_disconnect_(id);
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
