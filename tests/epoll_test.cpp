#include "TestSupport.hpp"
#include "network/Epoll.hpp"
#include "network/TcpServer.hpp"

#include <netinet/in.h>
#include <sys/socket.h>
#include <system_error>

namespace
{
    int connectClient(std::uint16_t port)
    {
        const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        assert(fd >= 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(port);
        const auto result = ::connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address));
        assert(result == 0);
        return fd;
    }

    void expectReady(mq::Epoll &poller, std::uint64_t id, std::uint32_t mask)
    {
        const auto events = poller.wait(2000);
        assert(events.size() == 1);
        assert(events.front().data.u64 == id);
        assert((events.front().events & mask) == mask);
    }
}

int main()
{
    mq::TcpServer listener(0, mq::SocketMode::NonBlocking);
    mq::Epoll poller;
    constexpr std::uint64_t listener_id = 1;
    constexpr std::uint64_t idle_id = 2;
    constexpr std::uint64_t active_id = 0x100000002ULL;
    poller.add(listener.nativeHandle(), listener_id, EPOLLIN);
    expectError<std::system_error>([&] { poller.add(listener.nativeHandle(), 3, EPOLLIN); });
    expectError<std::invalid_argument>([&] { poller.wait(-2); });
    const auto empty = poller.wait(1);
    assert(empty.empty());

    const int idle = connectClient(listener.port());
    expectReady(poller, listener_id, EPOLLIN);
    auto first = listener.tryAccept();
    assert(first);
    poller.add(first->nativeHandle(), idle_id, EPOLLIN | EPOLLRDHUP);

    const int active = connectClient(listener.port());
    expectReady(poller, listener_id, EPOLLIN);
    auto second = listener.tryAccept();
    assert(second);
    const int fd = second->nativeHandle();
    poller.add(fd, active_id, EPOLLIN | EPOLLRDHUP);

    const auto sent = ::send(active, "ab", 2, 0);
    assert(sent == 2);
    char byte[1];
    for (const char expected : {'a', 'b'})
    {
        // Level-triggered readiness persists while bytes remain unread.
        expectReady(poller, active_id, EPOLLIN);
        const auto count = second->tryReceive(byte);
        assert(count == 1 && byte[0] == expected);
    }
    const auto drained = poller.wait(0);
    assert(drained.empty());

    poller.modify(fd, active_id, EPOLLOUT | EPOLLRDHUP);
    expectReady(poller, active_id, EPOLLOUT);
    poller.modify(fd, active_id, EPOLLIN | EPOLLRDHUP);
    const auto quiet = poller.wait(0);
    assert(quiet.empty());

    const auto finished = ::shutdown(active, SHUT_WR);
    assert(finished == 0);
    expectReady(poller, active_id, EPOLLRDHUP);
    const auto eof = second->tryReceive(byte);
    assert(eof == 0);
    poller.remove(fd);
    const auto removed = poller.wait(0);
    assert(removed.empty());
    expectError<std::system_error>([&] { poller.modify(fd, active_id, EPOLLIN); });

    // Removing interest leaves the socket usable for the final response.
    const auto written = second->trySend("x");
    assert(written == 1);
    const auto received = ::recv(active, byte, sizeof(byte), 0);
    assert(received == 1 && byte[0] == 'x');
    ::close(active);
    ::close(idle);
}
