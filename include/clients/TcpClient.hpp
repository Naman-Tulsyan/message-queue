#pragma once

#include "network/TcpServer.hpp"

#include <string>

namespace mq
{
    // One blocking exchange at a time on a persistent IPv4 loopback connection.
    class TcpClient
    {
    public:
        explicit TcpClient(std::uint16_t port, std::uint32_t max_body_bytes = 1024 * 1024);

        void enableNoDelay() { connection_.enableNoDelay(); }
        std::uint32_t maxBodyBytes() const noexcept { return max_body_bytes_; }

        // The caller supplies an encoded request body and decodes the returned body.
        std::string request(std::string_view body);

    private:
        TcpConnection connection_;
        std::uint32_t max_body_bytes_;
    };
}
