#include "network/TcpServer.hpp"

#include <cerrno>
#include <netinet/in.h>
#include <stdexcept>
#include <sys/socket.h>
#include <system_error>
#include <unistd.h>

namespace mq
{
    TcpServer::TcpServer(std::uint16_t port)
    {
        fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (fd_ == -1)
            throw std::system_error(errno, std::generic_category(), "socket");

        try
        {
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
        ::close(fd_);
    }

    TcpConnection TcpServer::accept()
    {
        int client;
        do
        {
            client = ::accept(fd_, nullptr, nullptr);
        } while (client == -1 && errno == EINTR);

        if (client == -1)
            throw std::system_error(errno, std::generic_category(), "accept");
        return TcpConnection(client);
    }

    TcpConnection::~TcpConnection()
    {
        close();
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
        if (buffer.empty())
            throw std::invalid_argument("Empty receive buffer");

        ssize_t count;
        do
        {
            count = ::recv(fd_, buffer.data(), buffer.size(), 0);
        } while (count == -1 && errno == EINTR);

        if (count == -1)
            throw std::system_error(errno, std::generic_category(), "recv");
        return static_cast<std::size_t>(count);
    }

    void TcpConnection::sendAll(std::string_view bytes)
    {
        while (!bytes.empty())
        {
            // A disconnected peer should produce an error instead of SIGPIPE.
            const auto sent = ::send(fd_, bytes.data(), bytes.size(), MSG_NOSIGNAL);
            if (sent == -1 && errno == EINTR)
                continue;
            if (sent <= 0)
                throw std::system_error(sent == 0 ? EPIPE : errno, std::generic_category(), "send");
            bytes.remove_prefix(sent);
        }
    }
}
