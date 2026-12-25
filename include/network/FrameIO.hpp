#pragma once

#include "network/TcpServer.hpp"

#include <array>
#include <optional>
#include <string>

namespace mq
{
    using FrameHeader = std::array<char, 4>;
    FrameHeader encodeFrameHeader(std::size_t size, std::uint32_t max_body_bytes);
    std::uint32_t decodeFrameHeader(const FrameHeader &header, std::uint32_t max_body_bytes);

    // Limits count body bytes only. An empty optional means EOF between frames.
    std::optional<std::string> receiveFrame(TcpConnection &connection, std::uint32_t max_body_bytes);
    void sendFrame(TcpConnection &connection, std::string_view body, std::uint32_t max_body_bytes);
}
