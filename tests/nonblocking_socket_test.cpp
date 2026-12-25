#include "TestSupport.hpp"
#include "network/TcpServer.hpp"

#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>

void waitReady(int fd, short event)
{
    pollfd descriptor{fd, event, 0};
    const int ready = ::poll(&descriptor, 1, 3000);
    assert(ready == 1 && (descriptor.revents & event));
}

void assertNonBlocking(int fd)
{
    const int flags = ::fcntl(fd, F_GETFL);
    assert(flags != -1 && (flags & O_NONBLOCK));
}

int main()
{
    using namespace std::string_literals;
    mq::TcpServer blocking;
    expectError<std::logic_error>([&] { (void)blocking.tryAccept(); });

    mq::TcpServer server(0, mq::SocketMode::NonBlocking);
    assertNonBlocking(server.nativeHandle());
    const auto idle = server.tryAccept();
    assert(!idle);

    const int client = ::socket(AF_INET, SOCK_STREAM, 0);
    assert(client >= 0);
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    address.sin_port = htons(server.port());
    const int connected = ::connect(client, reinterpret_cast<sockaddr *>(&address), sizeof(address));
    assert(connected == 0);

    waitReady(server.nativeHandle(), POLLIN);
    auto accepted = server.tryAccept();
    assert(accepted);
    auto peer = std::move(*accepted);
    assert(accepted->nativeHandle() == -1);
    assertNonBlocking(peer.nativeHandle());

    char buffer[2];
    const auto pending = peer.tryReceive(buffer);
    assert(!pending);
    expectError<std::logic_error>([&] { peer.receive(buffer); });
    expectError<std::logic_error>([&] { peer.sendAll("x"); });

    const auto input = "a\0b\xff"s;
    const auto sent = ::send(client, input.data(), input.size(), 0);
    assert(sent == static_cast<ssize_t>(input.size()));
    const auto finished = ::shutdown(client, SHUT_WR);
    assert(finished == 0);
    std::string received;
    while (true)
    {
        waitReady(peer.nativeHandle(), POLLIN);
        const auto count = peer.tryReceive(buffer);
        if (!count)
            continue;
        if (*count == 0)
            break;
        received.append(buffer, *count);
    }
    assert(received == input);

    // The peer can still send after receiving EOF. Stop reading to force backpressure.
    const int size = 4096;
    const int configured = ::setsockopt(peer.nativeHandle(), SOL_SOCKET, SO_SNDBUF, &size, sizeof(size));
    assert(configured == 0);
    const std::string payload(8 * 1024 * 1024, 'x');
    std::string_view remaining(payload);
    while (!remaining.empty())
    {
        const auto count = peer.trySend(remaining);
        if (!count)
            break;
        remaining.remove_prefix(*count);
    }
    assert(!remaining.empty() && remaining.size() < payload.size());

    const auto queued = payload.size() - remaining.size();
    std::string drained(queued, '\0');
    const auto bytes = ::recv(client, drained.data(), drained.size(), MSG_WAITALL);
    assert(bytes == static_cast<ssize_t>(queued));
    assert(drained == std::string_view(payload).substr(0, queued));

    waitReady(peer.nativeHandle(), POLLOUT);
    const auto resumed = peer.trySend(remaining.substr(0, 1));
    assert(resumed == 1);
    char last{};
    const auto read = ::recv(client, &last, 1, 0);
    assert(read == 1 && last == remaining.front());
    ::close(client);
}
