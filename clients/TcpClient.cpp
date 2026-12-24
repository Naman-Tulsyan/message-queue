#include "clients/TcpClient.hpp"
#include "network/FrameIO.hpp"
#include "protocol/ProtocolCodec.hpp"

#include <cerrno>
#include <netinet/in.h>
#include <sys/socket.h>
#include <system_error>
#include <utility>

namespace mq
{
    TcpClient::TcpClient(std::uint16_t port, std::uint32_t max_body_bytes)
        : connection_(::socket(AF_INET, SOCK_STREAM, 0)), max_body_bytes_(max_body_bytes)
    {
        if (connection_.fd_ == -1)
            throw std::system_error(errno, std::generic_category(), "socket");
        if (port == 0 || max_body_bytes < 8)
            throw std::invalid_argument("Invalid port or frame limit");

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(port);
        if (::connect(connection_.fd_, reinterpret_cast<sockaddr *>(&address), sizeof(address)) == -1)
            throw std::system_error(errno, std::generic_category(), "connect");
    }

    std::string TcpClient::request(std::string_view body)
    {
        if (connection_.fd_ == -1)
            throw std::logic_error("Client connection is closed");
        if (body.size() > max_body_bytes_)
            throw std::length_error("Request exceeds body limit");
        const auto expected = decodeRequestHeader(body);

        try
        {
            sendFrame(connection_, body, max_body_bytes_);
            auto response = receiveFrame(connection_, max_body_bytes_);
            if (!response)
                throw std::runtime_error("Broker disconnected before replying");
            validateResponseHeader(*response, expected);
            return std::move(*response);
        }
        catch (...)
        {
            // A request may have been applied. Do not retry on an uncertain stream.
            connection_.close();
            throw;
        }
    }
}
