#include "TestSupport.hpp"
#include "network/Connection.hpp"

#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <thread>

using State = mq::Connection::State;
using namespace std::string_literals;

void waitReady(int fd, short event)
{
    pollfd descriptor{fd, event, 0};
    const auto ready = ::poll(&descriptor, 1, 3000);
    assert(ready == 1 && (descriptor.revents & event));
}

void withConnection(std::uint32_t limit, auto test)
{
    mq::TcpServer server(0, mq::SocketMode::NonBlocking);
    const int client = ::socket(AF_INET, SOCK_STREAM, 0);
    assert(client >= 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(server.port());
    const auto result = ::connect(client, reinterpret_cast<sockaddr *>(&address), sizeof(address));
    assert(result == 0);
    waitReady(server.nativeHandle(), POLLIN);
    auto socket = server.tryAccept();
    assert(socket);
    constexpr std::uint64_t id = 0x100000001ULL;
    mq::Connection connection(id, std::move(*socket), limit);
    assert(connection.id() == id);
    test(connection, client);
    ::close(client);
}

void sendBytes(int fd, std::string_view bytes)
{
    while (!bytes.empty())
    {
        const auto sent = ::send(fd, bytes.data(), bytes.size(), 0);
        assert(sent > 0);
        bytes.remove_prefix(sent);
    }
}

std::string readRequest(mq::Connection &connection)
{
    while (connection.state() == State::Reading)
    {
        waitReady(connection.nativeHandle(), POLLIN);
        auto request = connection.readRequest();
        if (request)
            return std::move(*request);
    }
    throw std::runtime_error("Expected a request");
}

void testFrames(mq::Connection &connection, int client)
{
    const auto idle = connection.readRequest();
    assert(!idle && connection.state() == State::Reading);
    expectError<std::logic_error>([&] { connection.queueResponse("x"); });

    for (const char byte : "\0\0\0\3a\0"s)
    {
        sendBytes(client, {&byte, 1});
        waitReady(connection.nativeHandle(), POLLIN);
        const auto partial = connection.readRequest();
        assert(!partial && connection.state() == State::Reading);
    }

    sendBytes(client, "\xff\0\0\0\1z"s);
    const auto finished = ::shutdown(client, SHUT_WR);
    assert(finished == 0);
    const auto first = readRequest(connection);
    assert(first == "a\0\xff"s && connection.state() == State::AwaitingResponse);
    expectError<std::logic_error>([&] { (void)connection.readRequest(); });
    expectError<std::length_error>([&] { connection.queueResponse("long"); });
    connection.queueResponse("ok");
    expectError<std::logic_error>([&] { connection.queueResponse("x"); });
    expectError<std::logic_error>([&] { (void)connection.readRequest(); });
    connection.flushResponse();
    assert(connection.state() == State::Reading);

    const auto second = readRequest(connection);
    assert(second == "z");
    connection.queueResponse("y");
    connection.flushResponse();
    waitReady(connection.nativeHandle(), POLLIN);
    const auto eof = connection.readRequest();
    assert(!eof && connection.state() == State::PeerClosed);

    std::string replies(11, '\0');
    const auto count = ::recv(client, replies.data(), replies.size(), MSG_WAITALL);
    assert(count == 11 && replies == "\0\0\0\2ok\0\0\0\1y"s);
}

void testSlowReader(mq::Connection &connection, int client)
{
    const int size = 4096;
    const auto configured = ::setsockopt(connection.nativeHandle(), SOL_SOCKET, SO_SNDBUF, &size, sizeof(size));
    assert(configured == 0);
    sendBytes(client, "\0\0\0\1x"s);
    const auto request = readRequest(connection);
    assert(request == "x");

    std::string body(1024 * 1024, '\0');
    for (std::size_t i = 0; i < body.size(); ++i)
        body[i] = static_cast<char>(i % 251);
    connection.queueResponse(body);
    connection.flushResponse();
    assert(connection.state() == State::Writing);

    std::string received(body.size() + 4, '\0');
    std::thread reader([&] {
        const auto count = ::recv(client, received.data(), received.size(), MSG_WAITALL);
        assert(count == static_cast<ssize_t>(received.size()));
    });
    while (connection.state() == State::Writing)
    {
        waitReady(connection.nativeHandle(), POLLOUT);
        connection.flushResponse();
    }
    reader.join();
    assert(received == "\0\x10\0\0"s + body);
    assert(connection.state() == State::Reading);
}

int main()
{
    withConnection(3, testFrames);
    withConnection(1024 * 1024, testSlowReader);
    for (const auto &partial : {"\0\0"s, "\0\0\0\2x"s})
    {
        withConnection(3, [&](auto &connection, int client) {
            sendBytes(client, partial);
            const auto finished = ::shutdown(client, SHUT_WR);
            assert(finished == 0);
            expectError<std::runtime_error>([&] { (void)readRequest(connection); });
            assert(connection.state() != State::PeerClosed);
        });
    }
    withConnection(3, [](auto &connection, int client) {
        sendBytes(client, "\xff\xff\xff\xff"s);
        expectError<std::length_error>([&] { (void)readRequest(connection); });
    });
    withConnection(3, [](auto &connection, int client) {
        sendBytes(client, "\0\0\0\0"s);
        expectError<std::invalid_argument>([&] { (void)readRequest(connection); });
    });
}
