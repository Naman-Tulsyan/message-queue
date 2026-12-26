#include "TestSupport.hpp"
#include "concurrency/ResponseQueue.hpp"
#include "concurrency/ThreadPool.hpp"
#include "network/Epoll.hpp"

#include <latch>
#include <utility>

using namespace std::string_literals;
using mq::PushResult;

namespace
{
    constexpr std::uint64_t wakeup_id = 42;

    void expectWakeup(mq::Epoll &poller)
    {
        const auto events = poller.wait(2000);
        assert(events.size() == 1);
        assert(events.front().data.u64 == wakeup_id);
        assert(events.front().events & EPOLLIN);
    }

    void testBatch()
    {
        mq::ResponseQueue responses(2, 3);
        mq::Epoll poller;
        poller.add(responses.nativeHandle(), wakeup_id, EPOLLIN);
        const auto empty = responses.drain();
        assert(empty.empty());
        expectError<std::invalid_argument>([&] { (void)responses.push({1, 1, ""}); });
        expectError<std::length_error>([&] { (void)responses.push({1, 1, "long"}); });
        const auto quiet = poller.wait(0);
        assert(quiet.empty());

        constexpr std::uint64_t id = 0x100000001ULL;
        const auto first = responses.push({id, 17, "a\0b"s});
        const auto second = responses.push({2, 19, "ok"});
        assert(first == PushResult::Accepted && second == PushResult::Accepted);
        expectWakeup(poller);
        const auto batch = responses.drain();
        assert(batch.size() == 2);
        assert(batch[0].connection_id == id && batch[0].request_id == 17 && batch[0].body == "a\0b"s);
        assert(batch[1].connection_id == 2 && batch[1].request_id == 19 && batch[1].body == "ok");
        const auto cleared = poller.wait(0);
        assert(cleared.empty());

        responses.shutdown();
        expectWakeup(poller);
        const auto final_batch = responses.drain();
        assert(final_batch.empty());
        const auto rejected = responses.push({2, 20, "x"});
        assert(rejected == PushResult::Closed);
        const auto after_close = poller.wait(0);
        assert(after_close.empty());
    }

    void testWorkerWakeup()
    {
        mq::ResponseQueue responses(1, 8);
        mq::Epoll poller;
        poller.add(responses.nativeHandle(), wakeup_id, EPOLLIN);
        mq::ThreadPool pool(1, 1);
        mq::ThreadPool::Task worker([&] {
            for (std::uint32_t i = 1; i <= 100; ++i)
            {
                const auto result = responses.push({7, i, "reply"});
                assert(result == PushResult::Accepted);
            }
        });
        auto done = worker.get_future();
        const auto submitted = pool.trySubmit(std::move(worker));
        assert(submitted == PushResult::Accepted);
        for (std::uint32_t i = 1; i <= 100; ++i)
        {
            expectWakeup(poller);
            const auto batch = responses.drain();
            assert(batch.size() == 1 && batch.front().request_id == i);
        }
        done.get();
    }

    void testShutdownWithFullQueue()
    {
        mq::ResponseQueue responses(1, 8);
        const auto first = responses.push({1, 1, "first"});
        assert(first == PushResult::Accepted);
        std::latch started(1);
        mq::ThreadPool pool(1, 1);
        mq::ThreadPool::Task worker([&] {
            started.count_down();
            const auto result = responses.push({2, 2, "second"});
            assert(result == PushResult::Closed);
        });
        auto done = worker.get_future();
        const auto submitted = pool.trySubmit(std::move(worker));
        assert(submitted == PushResult::Accepted);
        started.wait();
        responses.shutdown();
        done.get();
        const auto batch = responses.drain();
        assert(batch.size() == 1 && batch.front().body == "first");
    }
}

int main()
{
    expectError<std::invalid_argument>([] { mq::ResponseQueue invalid(0, 1); });
    expectError<std::invalid_argument>([] { mq::ResponseQueue invalid(1, 0); });
    testBatch();
    testWorkerWakeup();
    testShutdownWithFullQueue();
}
