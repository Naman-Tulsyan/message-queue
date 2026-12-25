#include "TestSupport.hpp"
#include "concurrency/ThreadPool.hpp"

#include <atomic>
#include <latch>
#include <memory>

using mq::PushResult;
using mq::ThreadPool;

void testCapacityAndRetry()
{
    std::latch started(2);
    std::latch release(1);
    ThreadPool pool(2, 2);
    auto hold = [&] {
        started.count_down();
        release.wait();
    };
    const auto first = pool.trySubmit(ThreadPool::Task(hold));
    const auto second = pool.trySubmit(ThreadPool::Task(hold));
    assert(first == PushResult::Accepted && second == PushResult::Accepted);
    started.wait(); // Both workers are occupied. The pending queue is empty.

    std::atomic<int> completed{0};
    ThreadPool::Task pending([&] { ++completed; });
    auto done = pending.get_future();
    const auto queued = pool.trySubmit(std::move(pending));
    const auto queued_again = pool.trySubmit(ThreadPool::Task([&] { ++completed; }));
    assert(queued == PushResult::Accepted && queued_again == PushResult::Accepted);

    ThreadPool::Task retry([&, value = std::make_unique<int>(10)] { completed += *value; });
    const auto full = pool.trySubmit(std::move(retry));
    assert(full == PushResult::Full && retry.valid());
    release.count_down();
    done.get(); // At least one queue slot is free.
    const auto accepted = pool.trySubmit(std::move(retry));
    assert(accepted == PushResult::Accepted && !retry.valid());

    pool.shutdown();
    pool.shutdown();
    assert(completed == 12);
    ThreadPool::Task late([] {});
    const auto closed = pool.trySubmit(std::move(late));
    assert(closed == PushResult::Closed && late.valid());
}

void testExceptionAndDrain()
{
    int completed = 0;
    {
        ThreadPool pool(1, 4);
        ThreadPool::Task failing([] { throw std::runtime_error("Task failed"); });
        auto result = failing.get_future();
        const auto submitted = pool.trySubmit(std::move(failing));
        assert(submitted == PushResult::Accepted);
        expectError<std::runtime_error>([&] { result.get(); });

        ThreadPool::Task self_shutdown([&] { pool.shutdown(); });
        auto rejected = self_shutdown.get_future();
        const auto queued = pool.trySubmit(std::move(self_shutdown));
        assert(queued == PushResult::Accepted);
        expectError<std::logic_error>([&] { rejected.get(); });

        // The same worker must survive the exception and drain on destruction.
        for (int i = 0; i < 4; ++i)
        {
            const auto accepted = pool.trySubmit(ThreadPool::Task([&] { ++completed; }));
            assert(accepted == PushResult::Accepted);
        }
    }
    assert(completed == 4);
}

int main()
{
    expectError<std::invalid_argument>([] { ThreadPool invalid(0, 1); });
    expectError<std::invalid_argument>([] { ThreadPool invalid(1, 0); });
    ThreadPool idle(2, 1);
    expectError<std::invalid_argument>([&] { (void)idle.trySubmit(ThreadPool::Task{}); });
    idle.shutdown();
    testCapacityAndRetry();
    testExceptionAndDrain();
}
