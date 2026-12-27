#pragma once

#include <cstdint>
#include <optional>
#include <span>
#include <string_view>

namespace mq
{
    enum class SocketMode { Blocking, NonBlocking };

    class TcpConnection
    {
    public:
        ~TcpConnection();
        TcpConnection(TcpConnection &&other) noexcept;
        TcpConnection(const TcpConnection &) = delete;
        TcpConnection &operator=(const TcpConnection &) = delete;

        // A zero return means the peer finished sending.
        std::size_t receive(std::span<char> buffer); // span is pointer + size, so we can use it to receive into a stack buffer.
        void sendAll(std::string_view bytes);
        void enableNoDelay();

        // nullopt means would block. A received count of zero means EOF.
        std::optional<std::size_t> tryReceive(std::span<char> buffer);
        std::optional<std::size_t> trySend(std::string_view bytes);
        int nativeHandle() const noexcept { return fd_; }

    private:
        friend class TcpClient;
        void close() noexcept;
        std::optional<std::size_t> receiveSome(std::span<char> buffer);
        std::optional<std::size_t> sendSome(std::string_view bytes);
        friend class TcpServer; // TcpServer needs to construct TcpConnection objects.
        explicit TcpConnection(int fd, SocketMode mode = SocketMode::Blocking) : fd_(fd), mode_(mode) {}
        int fd_;
        SocketMode mode_;
    };

    class TcpServer
    {
    public:
        // Bind to IPv4 loopback. Port zero lets the OS select a free port.
        explicit TcpServer(std::uint16_t port = 0, SocketMode mode = SocketMode::Blocking);
        ~TcpServer();
        void close() noexcept;
        TcpServer(const TcpServer &) = delete;
        TcpServer &operator=(const TcpServer &) = delete;

        std::uint16_t port() const noexcept { return port_; }
        int nativeHandle() const noexcept { return fd_; }
        TcpConnection accept();
        std::optional<TcpConnection> tryAccept();

    private:
        int fd_;
        std::uint16_t port_;
        SocketMode mode_;
    };
}
