#pragma once

#include "concurrency/ResponseQueue.hpp"
#include "network/Connection.hpp"
#include "network/Epoll.hpp"

#include <functional>
#include <unordered_map>
#include <vector>

namespace mq
{
    // The Reactor owns all socket I/O. Workers only push to the response queue.
    class EventLoop
    {
    public:
        struct RequestFrame
        {
            std::uint64_t connection_id;
            std::string body;
        };

        // Cleanup must be idempotent. A late worker reply can trigger it again.
        using DisconnectHandler = std::function<void(std::uint64_t)>;
        EventLoop(std::uint16_t port, std::uint32_t max_body_bytes, std::size_t response_capacity = 64,
                  DisconnectHandler on_disconnect = {}, bool tcp_no_delay = false);
        std::uint16_t port() const noexcept { return listener_.port(); }
        std::uint32_t maxBodyBytes() const noexcept { return max_body_bytes_; }
        void closeConnection(std::uint64_t id);
        std::size_t connectionCount() const noexcept { return connections_.size(); }
        // Shut down the queue and join producers before destroying the loop.
        ResponseQueue &responses() noexcept { return responses_; }

        // One readiness batch. Accepts and partial I/O may yield no complete frames.
        [[nodiscard]] std::vector<RequestFrame> runOnce(int timeout_ms = -1);
        // Stop admission and service pending replies. False means the deadline expired.
        [[nodiscard]] bool drainAndClose(int timeout_ms);
        // Reactor thread only. Returns false for a removed connection.
        bool queueResponse(std::uint64_t id, std::string body);

    private:
        void acceptOne();

        TcpServer listener_;
        ResponseQueue responses_;
        Epoll poller_;
        std::uint32_t max_body_bytes_;
        DisconnectHandler on_disconnect_;
        bool tcp_no_delay_;
        std::uint64_t next_id_ = 2; // IDs 0 and 1 belong to the listener and response queue.
        std::unordered_map<std::uint64_t, Connection> connections_;
    };
}
