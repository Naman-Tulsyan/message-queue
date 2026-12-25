#include "TestSupport.hpp"
#include "concurrency/BlockingQueue.hpp"

#include <algorithm>
#include <future>
#include <latch>
#include <memory>
#include <thread>
#include <vector>

using mq::BlockingQueue;
using mq::PushResult;

void testCapacityAndDrain()
{
    expectError<std::invalid_argument>([] { BlockingQueue<int> invalid(0); });
    BlockingQueue<std::unique_ptr<int>> queue(2);
    const auto empty = queue.tryPop();
    assert(!empty);

    const auto first = queue.tryPush(std::make_unique<int>(1));
    const auto second = queue.push(std::make_unique<int>(2));
    assert(first == PushResult::Accepted && second == PushResult::Accepted);

    auto item = std::make_unique<int>(3);
    const auto full = queue.tryPush(std::move(item));
    assert(full == PushResult::Full && item && *item == 3);
    const auto one = queue.tryPop();
    assert(one && **one == 1);
    const auto retried = queue.tryPush(std::move(item));
    assert(retried == PushResult::Accepted && !item);

    queue.shutdown();
    queue.shutdown();
    auto rejected = std::make_unique<int>(4);
    const auto closed = queue.tryPush(std::move(rejected));
    assert(closed == PushResult::Closed && rejected);
    const auto two = queue.pop();
    const auto three = queue.pop();
    const auto end = queue.pop();
    assert(two && **two == 2 && three && **three == 3 && !end);
    const auto late = queue.push(std::move(rejected));
    assert(late == PushResult::Closed && rejected);
}

void testShutdownWakesWaiters()
{
    using namespace std::chrono_literals;
    BlockingQueue<int> empty(1);
    BlockingQueue<int> full(1);
    const auto initial = full.push(42);
    assert(initial == PushResult::Accepted);

    std::latch started(4);
    std::vector<std::future<std::optional<int>>> readers;
    std::vector<std::future<PushResult>> writers;
    for (int i = 0; i < 2; ++i)
    {
        readers.push_back(std::async(std::launch::async, [&] {
            started.count_down();
            return empty.pop();
        }));
        writers.push_back(std::async(std::launch::async, [&] {
            started.count_down();
            return full.push(99);
        }));
    }
    started.wait();
    for (auto &reader : readers)
    {
        const auto state = reader.wait_for(10ms);
        assert(state == std::future_status::timeout);
    }
    for (auto &writer : writers)
    {
        const auto state = writer.wait_for(10ms);
        assert(state == std::future_status::timeout);
    }

    empty.shutdown();
    full.shutdown();
    for (auto &reader : readers)
    {
        const auto result = reader.get();
        assert(!result);
    }
    for (auto &writer : writers)
    {
        const auto result = writer.get();
        assert(result == PushResult::Closed);
    }
    const auto saved = full.pop();
    const auto end = full.pop();
    assert(saved == 42 && !end);
}

void testFailedInsertion()
{
    struct Item
    {
        explicit Item(int value) : value(value)
        {
            if (value < 0)
                throw std::invalid_argument("Negative item");
        }
        int value;
    };

    BlockingQueue<Item> queue(1);
    expectError<std::invalid_argument>([&] { queue.push(-1); });
    const auto result = queue.tryPush(7);
    const auto item = queue.pop();
    assert(result == PushResult::Accepted && item && item->value == 7);
}

void testConcurrentDelivery()
{
    BlockingQueue<int> queue(3);
    constexpr int total = 2000;
    std::vector<int> received[2];
    auto consume = [&](int index) {
        while (auto item = queue.pop())
            received[index].push_back(*item);
    };
    auto produce = [&](int start) {
        for (int value = start; value < total; value += 2)
        {
            const auto result = queue.push(value);
            assert(result == PushResult::Accepted);
        }
    };
    std::thread reader1(consume, 0);
    std::thread reader2(consume, 1);
    std::thread even(produce, 0);
    std::thread odd(produce, 1);
    even.join();
    odd.join();
    queue.shutdown();
    reader1.join();
    reader2.join();

    auto &all = received[0];
    all.insert(all.end(), received[1].begin(), received[1].end());
    std::sort(all.begin(), all.end());
    assert(all.size() == total);
    for (int i = 0; i < total; ++i)
        assert(all[i] == i);
}

int main()
{
    testCapacityAndDrain();
    testShutdownWakesWaiters();
    testFailedInsertion();
    testConcurrentDelivery();
}
