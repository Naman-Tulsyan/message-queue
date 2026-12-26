#include "TestSupport.hpp"
#include "concurrency/ThreadPool.hpp"
#include "network/EventLoop.hpp"
#include "network/WorkerDispatch.hpp"
#include "protocol/ProtocolCodec.hpp"

#include <latch>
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

    void testDrain()
    {
        mq::EventLoop loop(0, 8, 1);
        const int partial = connectClient(loop);
        const int first = connectClient(loop);
        const int second = connectClient(loop);
        sendBytes(partial, "\0\0"s);
        step(loop);
        sendBytes(first, "\0\0\0\1a"s);
        const auto first_id = expectRequest(loop, "a");
        sendBytes(second, "\0\0\0\1b"s);
        const auto second_id = expectRequest(loop, "b");

        // The second response cannot enter the queue until shutdown drains the first.
        const auto queued = loop.responses().push({first_id, 1, "A"});
        assert(queued == mq::PushResult::Accepted);
        std::jthread worker([&] {
            const auto result = loop.responses().push({second_id, 2, "B"});
            assert(result == mq::PushResult::Accepted);
        });
        const auto drained = loop.drainAndClose(2000);
        assert(drained && loop.connectionCount() == 0);
        expectReply(first, 'A');
        expectReply(second, 'B');
        for (const int fd : {partial, first, second})
        {
            char byte;
            const auto eof = ::recv(fd, &byte, 1, 0);
            assert(eof == 0);
            ::close(fd);
        }
    }

    void testDrainTimeout()
    {
        constexpr auto size = 8 * 1024 * 1024;
        mq::EventLoop loop(0, size);
        const int slow = connectClient(loop);
        const int buffer = 4096;
        const auto configured = ::setsockopt(slow, SOL_SOCKET, SO_RCVBUF, &buffer, sizeof(buffer));
        assert(configured == 0);
        sendBytes(slow, "\0\0\0\1x"s);
        const auto id = expectRequest(loop, "x");
        const auto queued = loop.queueResponse(id, std::string(size, 'x'));
        assert(queued);
        step(loop); // The peer never reads, leaving a partial write.
        const auto drained = loop.drainAndClose(20);
        assert(!drained && loop.connectionCount() == 0);
        ::close(slow);
    }

    void testAutomaticDispatch()
    {
        mq::EventLoop loop(0, 64);
        const auto reactor = std::this_thread::get_id();
        std::latch started(1), release(1);
        mq::ThreadPool pool(1, 1);
        const int client = connectClient(loop);
        const int bad = connectClient(loop);
        const mq::RequestHandler handler = [reactor](std::uint64_t, std::string_view bytes) {
            assert(std::this_thread::get_id() != reactor);
            const auto request = mq::decodeRequest(bytes);
            if (request.request_id == 3)
                throw std::runtime_error("Simulated handler failure");
            return mq::encodeResponse({request.operation, request.request_id, mq::Status::Ok, 4});
        };
        auto request = [&](std::uint32_t id) {
            const auto body = mq::encodeRequest({mq::Operation::GetMetadata, id, "orders", {}});
            const auto header = mq::encodeFrameHeader(body.size(), loop.maxBodyBytes());
            sendBytes(client, std::string(header.data(), header.size()) + body);
            mq::dispatchOnce(loop, pool, handler);
        };
        auto receive = [&](std::uint32_t id, mq::Status expected) {
            mq::dispatchOnce(loop, pool, handler); // EPOLLOUT
            mq::FrameHeader header{};
            const auto prefix = ::recv(client, header.data(), header.size(), MSG_WAITALL);
            assert(prefix == 4);
            std::string body(mq::decodeFrameHeader(header, loop.maxBodyBytes()), '\0');
            const auto count = ::recv(client, body.data(), body.size(), MSG_WAITALL);
            assert(count == static_cast<ssize_t>(body.size()));
            const auto reply = mq::decodeResponse(body);
            assert(reply.request_id == id && reply.status == expected);
            if (expected == mq::Status::Ok)
                assert(reply.partition_count == 4);
        };

        // Hold the only worker and fill its single pending slot deterministically.
        const auto busy = pool.trySubmit(mq::ThreadPool::Task([&] {
            started.count_down();
            release.wait();
        }));
        assert(busy == mq::PushResult::Accepted);
        started.wait();
        mq::ThreadPool::Task pending([] {});
        auto done = pending.get_future();
        const auto queued = pool.trySubmit(std::move(pending));
        assert(queued == mq::PushResult::Accepted);
        request(1);
        receive(1, mq::Status::Overloaded);
        release.count_down();
        done.get();

        sendBytes(bad, "\0\0\0\1x"s);
        mq::dispatchOnce(loop, pool, handler);
        assert(loop.connectionCount() == 1);
        ::close(bad);

        // Retry on the same socket, then verify recovery after a worker exception.
        for (const auto id : {1u, 3u, 4u})
        {
            request(id);
            mq::dispatchOnce(loop, pool, handler); // worker eventfd
            receive(id, id == 3 ? mq::Status::IoError : mq::Status::Ok);
        }
        pool.shutdown();
        request(5);
        receive(5, mq::Status::Overloaded);
        ::close(client);
    }

    void testWorkerReplies()
    {
        std::vector<std::uint64_t> disconnected;
        mq::EventLoop loop(0, 8, 3, [&](std::uint64_t id) { disconnected.push_back(id); });
        const int old = connectClient(loop);
        sendBytes(old, "\0\0\0\1a"s);
        const auto old_id = expectRequest(loop, "a");
        reply(loop, old_id, old, 'A');
        ::close(old);
        step(loop);
        assert(loop.connectionCount() == 0);

        assert(disconnected.size() == 1 && disconnected.front() == old_id);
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
        assert(disconnected.size() == 2 && disconnected.back() == old_id);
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
    testDrain();
    testDrainTimeout();
    testAutomaticDispatch();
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
