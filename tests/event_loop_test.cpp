#include "TestSupport.hpp"
#include "concurrency/ThreadPool.hpp"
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

    void expectReply(int fd, char value)
    {
        std::string bytes(5, '\0');
        const auto received = ::recv(fd, bytes.data(), bytes.size(), MSG_WAITALL);
        assert(received == 5 && bytes == "\0\0\0\1"s + value);
    }

    void reply(mq::EventLoop &loop, std::uint64_t id, int fd, char value)
    {
        const auto queued = loop.queueResponse(id, std::string(1, value));
        assert(queued);
        step(loop);
        expectReply(fd, value);
    }

    void testWorkerReplies()
    {
        mq::EventLoop loop(0, 8, 3);
        const int old = connectClient(loop);
        sendBytes(old, "\0\0\0\1a"s);
        const auto old_id = expectRequest(loop, "a");
        reply(loop, old_id, old, 'A');
        ::close(old);
        step(loop);
        assert(loop.connectionCount() == 0);

        const int first = connectClient(loop);
        const int second = connectClient(loop);
        sendBytes(first, "\0\0\0\1b"s);
        const auto first_id = expectRequest(loop, "b");
        sendBytes(second, "\0\0\0\1c"s);
        const auto second_id = expectRequest(loop, "c");

        mq::ThreadPool pool(1, 1);
        mq::ThreadPool::Task worker([&responses = loop.responses(), old_id, first_id, second_id] {
            const auto stale = responses.push({old_id, 1, "late"});
            const auto second_result = responses.push({second_id, 2, "C"});
            const auto first_result = responses.push({first_id, 2, "B"});
            assert(stale == mq::PushResult::Accepted);
            assert(second_result == mq::PushResult::Accepted);
            assert(first_result == mq::PushResult::Accepted);
        });
        auto done = worker.get_future();
        const auto submitted = pool.trySubmit(std::move(worker));
        assert(submitted == mq::PushResult::Accepted);
        done.get(); // All three notifications are pending in one eventfd counter.

        step(loop); // Drain the batch and enable EPOLLOUT for the two live clients.
        step(loop); // Flush the replies.
        expectReply(first, 'B');
        expectReply(second, 'C');
        sendBytes(first, "\0\0\0\1d"s);
        const auto next_id = expectRequest(loop, "d");
        assert(next_id == first_id);
        mq::ThreadPool::Task next([&responses = loop.responses(), next_id] {
            const auto result = responses.push({next_id, 3, "D"});
            assert(result == mq::PushResult::Accepted);
        });
        const auto accepted = pool.trySubmit(std::move(next));
        assert(accepted == mq::PushResult::Accepted);
        // No socket is ready. Only the worker's eventfd signal can wake this wait.
        const auto frames = loop.runOnce();
        assert(frames.empty());
        step(loop);
        expectReply(first, 'D');

        loop.responses().shutdown();
        pool.shutdown();
        const auto shutdown_frames = loop.runOnce();
        assert(shutdown_frames.empty());
        ::close(first);
        ::close(second);
    }
}

int main()
{
    testWorkerReplies();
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
