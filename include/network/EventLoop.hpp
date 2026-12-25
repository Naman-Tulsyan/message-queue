#pragma once

#include "network/Connection.hpp"
#include "network/Epoll.hpp"

#include <unordered_map>
#include <vector>

namespace mq
{
    // All operations run on the same thread, including response submission.
    class EventLoop
    {
    public:
        struct RequestFrame
        {
            std::uint64_t connection_id;
            std::string body;
        };

        EventLoop(std::uint16_t port, std::uint32_t max_body_bytes);
        std::uint16_t port() const noexcept { return listener_.port(); }
        std::size_t connectionCount() const noexcept { return connections_.size(); }

        // One readiness batch. Accepts and partial I/O may yield no complete frames.
        [[nodiscard]] std::vector<RequestFrame> runOnce(int timeout_ms = -1);
        // Returns false for a connection that has already been removed.
        bool queueResponse(std::uint64_t id, std::string body);

    private:
        void acceptOne();

        TcpServer listener_;
        Epoll poller_;
        std::uint32_t max_body_bytes_;
        std::uint64_t next_id_ = 1;
        std::unordered_map<std::uint64_t, Connection> connections_;
    };
}
