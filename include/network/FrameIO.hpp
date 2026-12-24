#pragma once

#include "network/TcpServer.hpp"

#include <optional>
#include <string>

namespace mq
{
    // Limits count body bytes only. An empty optional means EOF between frames.
    std::optional<std::string> receiveFrame(TcpConnection &connection, std::uint32_t max_body_bytes);
    void sendFrame(TcpConnection &connection, std::string_view body, std::uint32_t max_body_bytes);
}
