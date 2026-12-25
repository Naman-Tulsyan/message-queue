#include "TestSupport.hpp"
#include "network/EventLoop.hpp"

#include <netinet/in.h>
#include <sys/socket.h>
#include <utility>

using namespace std::string_literals;

namespace
{
    void step(mq::EventLoop &loop)
    {
        const auto frames = loop.runOnce(1000);
        assert(frames.empty());
    }

    int connectClient(mq::EventLoop &loop)
    {
        const auto before = loop.connectionCount();
        const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        assert(fd >= 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(loop.port());
        const auto result = ::connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address));
        assert(result == 0);
        step(loop);
        assert(loop.connectionCount() == before + 1);
        return fd;
    }

    void sendBytes(int fd, std::string_view bytes)
    {
        while (!bytes.empty())
        {
            const auto count = ::send(fd, bytes.data(), bytes.size(), MSG_NOSIGNAL);
            assert(count > 0);
            bytes.remove_prefix(count);
        }
    }

    std::uint64_t expectRequest(mq::EventLoop &loop, std::string_view expected)
    {
        auto frames = loop.runOnce(1000);
        assert(frames.size() == 1 && frames.front().body == expected);
        return frames.front().connection_id;
    }

    void reply(mq::EventLoop &loop, std::uint64_t id, int fd, char value)
    {
        const auto queued = loop.queueResponse(id, std::string(1, value));
        assert(queued);
        step(loop);
        std::string bytes(5, '\0');
        const auto received = ::recv(fd, bytes.data(), bytes.size(), MSG_WAITALL);
        assert(received == 5 && bytes == "\0\0\0\1"s + value);
    }
}

int main()
{
    expectError<std::invalid_argument>([] { mq::EventLoop invalid(0, 0); });
    mq::EventLoop loop(0, 8);
    const int slow = connectClient(loop);
    const int active = connectClient(loop);

    // A partial request must not prevent another client from making progress.
    sendBytes(slow, "\0\0\0\2a"s);
    step(loop);
    sendBytes(active, "\0\0\0\1x\0\0\0\1y"s);
    const auto active_id = expectRequest(loop, "x");
    const auto pending = loop.runOnce(0);
    assert(pending.empty());
    reply(loop, active_id, active, 'X');
    const auto second_id = expectRequest(loop, "y");
    assert(second_id == active_id);

    // Finish the other request while the second reply is still outstanding.
    sendBytes(slow, "b");
    const auto finished = ::shutdown(slow, SHUT_WR);
    assert(finished == 0);
    const auto slow_id = expectRequest(loop, "ab");
    assert(slow_id != active_id);
    reply(loop, slow_id, slow, 'S');
    step(loop);
    assert(loop.connectionCount() == 1);
    ::close(slow);

    const int replacement = connectClient(loop);
    sendBytes(replacement, "\0\0\0\1z"s);
    const auto new_id = expectRequest(loop, "z");
    assert(new_id != slow_id && new_id != active_id);
    const auto stale = loop.queueResponse(slow_id, "late");
    assert(!stale);
    reply(loop, new_id, replacement, 'Z');

    // A bad length closes only the offending socket.
    sendBytes(replacement, "\0\0\0\11"s);
    step(loop);
    assert(loop.connectionCount() == 1);
    ::close(replacement);
    reply(loop, active_id, active, 'Y');
    ::close(active);
    step(loop);
    assert(loop.connectionCount() == 0);
}
