#include "network/FrameIO.hpp"

#include <arpa/inet.h>
#include <cstring>
#include <stdexcept>

namespace mq
{
    namespace
    {
        void checkSize(std::size_t size, std::uint32_t limit)
        {
            if (size == 0)
                throw std::invalid_argument("Empty frame body");
            if (size > limit)
                throw std::length_error("Frame exceeds body limit");
        }

        // Return false only if the peer closed before sending any bytes.
        bool receiveExact(TcpConnection &connection, std::span<char> buffer)
        {
            std::size_t done = 0;
            while (done < buffer.size())
            {
                const auto count = connection.receive(buffer.subspan(done));
                if (count == 0)
                {
                    if (done == 0)
                        return false;
                    throw std::runtime_error("Truncated frame");
                }
                done += count;
            }
            return true;
        }
    }

    FrameHeader encodeFrameHeader(std::size_t size, std::uint32_t max_body_bytes)
    {
        checkSize(size, max_body_bytes);
        const auto network_size = htonl(static_cast<std::uint32_t>(size));
        FrameHeader header{};
        std::memcpy(header.data(), &network_size, sizeof(network_size));
        return header;
    }

    std::uint32_t decodeFrameHeader(const FrameHeader &header, std::uint32_t max_body_bytes)
    {
        std::uint32_t network_size;
        std::memcpy(&network_size, header.data(), sizeof(network_size));
        const auto size = ntohl(network_size);
        checkSize(size, max_body_bytes);
        return size;
    }

    std::optional<std::string> receiveFrame(TcpConnection &connection, std::uint32_t max_body_bytes)
    {
        FrameHeader header{};
        if (!receiveExact(connection, header))
            return std::nullopt;

        std::string body(decodeFrameHeader(header, max_body_bytes), '\0');
        if (!receiveExact(connection, body))
            throw std::runtime_error("Missing frame body");
        return body;
    }

    void sendFrame(TcpConnection &connection, std::string_view body, std::uint32_t max_body_bytes)
    {
        const auto header = encodeFrameHeader(body.size(), max_body_bytes);
        connection.sendAll({header.data(), header.size()});
        connection.sendAll(body);
    }
}
