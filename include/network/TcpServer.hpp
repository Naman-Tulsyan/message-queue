#pragma once

#include <cstdint>
#include <span>
#include <string_view>

namespace mq
{
    class TcpConnection
    {
    public:
        ~TcpConnection();
        TcpConnection(const TcpConnection &) = delete;
        TcpConnection &operator=(const TcpConnection &) = delete;

        // A zero return means the peer finished sending.
        std::size_t receive(std::span<char> buffer); // span is pointer + size, so we can use it to receive into a stack buffer.
        void sendAll(std::string_view bytes);

    private:
        friend class TcpClient;
        void close() noexcept;
        friend class TcpServer; // TcpServer needs to construct TcpConnection objects.
        explicit TcpConnection(int fd) : fd_(fd) {} // private constructor, explicit to avoid implicit conversions from int to TcpConnection
        int fd_;
    };

    class TcpServer
    {
    public:
        // Bind to IPv4 loopback. Port zero lets the OS select a free port.
        explicit TcpServer(std::uint16_t port = 0); // explicit to avoid implicit conversions from int to TcpServer
        ~TcpServer();
        TcpServer(const TcpServer &) = delete;
        TcpServer &operator=(const TcpServer &) = delete;

        std::uint16_t port() const noexcept { return port_; }
        TcpConnection accept();

    private:
        int fd_;
        std::uint16_t port_;
    };
}
