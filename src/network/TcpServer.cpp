#include "network/TcpServer.hpp"

#include <cerrno>
#include <fcntl.h>
#include <utility>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <stdexcept>
#include <sys/socket.h>
#include <system_error>
#include <unistd.h>

namespace mq
{
    namespace
    {
        void makeNonBlocking(int fd)
        {
            const int flags = ::fcntl(fd, F_GETFL); // fcntl is POSIX function to control file descriptor
            if (flags == -1 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == -1)
                throw std::system_error(errno, std::generic_category(), "fcntl O_NONBLOCK");
        }

        bool wouldBlock()
        {
            return errno == EAGAIN || errno == EWOULDBLOCK; // it means no data available for non-blocking socket
        }

        int acceptSocket(int fd)
        {
            int client;
            do
            {
                client = ::accept(fd, nullptr, nullptr);
            } while (client == -1 && errno == EINTR);
            return client;
        }
    }

    TcpServer::TcpServer(std::uint16_t port, SocketMode mode) : mode_(mode)
    {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ == -1)
            throw std::system_error(errno, std::generic_category(), "socket");

        try
        {
            if (mode_ == SocketMode::NonBlocking)
                makeNonBlocking(fd_);

            sockaddr_in address{};
            address.sin_family = AF_INET;
            address.sin_addr.s_addr = htonl(INADDR_LOOPBACK); // host to network byte order for IPv4 loopback address
            address.sin_port = htons(port); // host to network byte order for port number
            auto *addr = reinterpret_cast<sockaddr *>(&address);
            socklen_t length = sizeof(address);
            if (::bind(fd_, addr, length) == -1)
                throw std::system_error(errno, std::generic_category(), "bind");
            if (::listen(fd_, SOMAXCONN) == -1)
                throw std::system_error(errno, std::generic_category(), "listen");
            if (::getsockname(fd_, addr, &length) == -1)
                throw std::system_error(errno, std::generic_category(), "getsockname");
            port_ = ntohs(address.sin_port);
        }
        catch (...)
        {
            ::close(fd_);
            throw;
        }
    }

    TcpServer::~TcpServer()
    {
        close();
    }

    void TcpServer::close() noexcept
    {
        if (fd_ != -1)
            ::close(std::exchange(fd_, -1));
    }

    TcpConnection TcpServer::accept()
    {
        if (mode_ != SocketMode::Blocking)
            throw std::logic_error("Use tryAccept on a non-blocking listener");
        const int client = acceptSocket(fd_);
        if (client == -1)
            throw std::system_error(errno, std::generic_category(), "accept");
        return TcpConnection(client);
    }

    std::optional<TcpConnection> TcpServer::tryAccept()
    {
        if (mode_ != SocketMode::NonBlocking)
            throw std::logic_error("tryAccept requires a non-blocking listener");
        const int client = acceptSocket(fd_);
        if (client == -1)
        {
            if (wouldBlock())
                return std::nullopt;
            throw std::system_error(errno, std::generic_category(), "accept");
        }

        // On Linux an accepted socket does not inherit O_NONBLOCK.
        TcpConnection connection(client, mode_);
        makeNonBlocking(client);
        return connection;
    }

    TcpConnection::TcpConnection(TcpConnection &&other) noexcept
        : fd_(std::exchange(other.fd_, -1)), mode_(other.mode_)
    {
    }

    TcpConnection::~TcpConnection()
    {
        close();
    }

    void TcpConnection::enableNoDelay()
    {
        const int enabled = 1;
        if (::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &enabled, sizeof(enabled)) == -1)
            throw std::system_error(errno, std::generic_category(), "setsockopt TCP_NODELAY");
    }

    void TcpConnection::close() noexcept
    {
        if (fd_ != -1)
        {
            ::close(fd_);
            fd_ = -1;
        }
    }

    std::size_t TcpConnection::receive(std::span<char> buffer)
    {
        if (mode_ != SocketMode::Blocking)
            throw std::logic_error("Use tryReceive on a non-blocking connection");
        return receiveSome(buffer).value();
    }

    std::optional<std::size_t> TcpConnection::tryReceive(std::span<char> buffer)
    {
        if (mode_ != SocketMode::NonBlocking)
            throw std::logic_error("tryReceive requires a non-blocking connection");
        return receiveSome(buffer);
    }

    std::optional<std::size_t> TcpConnection::receiveSome(std::span<char> buffer)
    {
        if (buffer.empty())
            throw std::invalid_argument("Empty receive buffer");

        ssize_t count;
        do
        {
            count = ::recv(fd_, buffer.data(), buffer.size(), 0);
        } while (count == -1 && errno == EINTR);

        if (count == -1 && mode_ == SocketMode::NonBlocking && wouldBlock())
            return std::nullopt;
        if (count == -1)
            throw std::system_error(errno, std::generic_category(), "recv");
        return static_cast<std::size_t>(count);
    }

    void TcpConnection::sendAll(std::string_view bytes)
    {
        if (mode_ != SocketMode::Blocking)
            throw std::logic_error("Use trySend on a non-blocking connection");
        while (!bytes.empty())
            bytes.remove_prefix(sendSome(bytes).value());
    }

    std::optional<std::size_t> TcpConnection::trySend(std::string_view bytes)
    {
        if (mode_ != SocketMode::NonBlocking)
            throw std::logic_error("trySend requires a non-blocking connection");
        return sendSome(bytes);
    }

    std::optional<std::size_t> TcpConnection::sendSome(std::string_view bytes)
    {
        if (bytes.empty())
            return 0;
        ssize_t sent;
        do
        {
            sent = ::send(fd_, bytes.data(), bytes.size(), MSG_NOSIGNAL);
        } while (sent == -1 && errno == EINTR);

        if (sent == -1 && mode_ == SocketMode::NonBlocking && wouldBlock())
            return std::nullopt;
        if (sent <= 0)
            throw std::system_error(sent == 0 ? EPIPE : errno, std::generic_category(), "send");
        return static_cast<std::size_t>(sent);
    }
}
