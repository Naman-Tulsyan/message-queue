#include "TestSupport.hpp"
#include "broker/ConsumerAssignments.hpp"

#include <array>
#include <latch>
#include <thread>

namespace
{
    const mq::ConsumerPartition orders{"analytics", "orders", 0};
    constexpr std::uint64_t first = 42;
    constexpr std::uint64_t second = (1ULL << 32) + first;

    void testOwnership()
    {
        mq::ConsumerAssignments assignments;
        assert(!assignments.owns(orders, first));
        const auto claimed = assignments.claim(orders, first);
        const auto repeated = assignments.claim(orders, first);
        const auto conflict = assignments.claim(orders, second);
        assert(claimed && repeated && !conflict);
        assert(assignments.owns(orders, first) && !assignments.owns(orders, second));

        const auto unauthorized = assignments.release(orders, second);
        assert(!unauthorized && assignments.owns(orders, first));
        const auto released = assignments.release(orders, first);
        const auto missing = assignments.release(orders, first);
        assert(released && !missing && !assignments.owns(orders, first));

        const auto replaced = assignments.claim(orders, second);
        const auto stale = assignments.release(orders, first);
        assert(replaced && !stale && assignments.owns(orders, second));
    }

    void testIndependentClaims()
    {
        mq::ConsumerAssignments assignments;
        const mq::ConsumerPartition other_group{"email", "orders", 0};
        const mq::ConsumerPartition other_topic{"analytics", "payments", 0};
        const mq::ConsumerPartition other_partition{"analytics", "orders", 1};
        const auto a = assignments.claim(orders, first);
        const auto b = assignments.claim(other_group, second);
        const auto c = assignments.claim(other_topic, first);
        const auto d = assignments.claim(other_partition, first);
        assert(a && b && c && d);

        const auto released = assignments.release(orders, first);
        assert(released && assignments.owns(other_group, second));
        assert(assignments.owns(other_topic, first));
        assert(assignments.owns(other_partition, first));

        assignments.releaseAll(first);
        assert(!assignments.owns(other_topic, first) && !assignments.owns(other_partition, first));
        assert(assignments.owns(other_group, second));
        const auto replacement = assignments.claim(other_topic, second);
        assignments.releaseAll(first);
        assert(replacement && assignments.owns(other_topic, second));
    }

    void testConcurrentClaim()
    {
        mq::ConsumerAssignments assignments;
        constexpr std::size_t count = 8;
        std::latch ready(count);
        std::array<bool, count> accepted{};
        std::array<std::thread, count> workers;
        for (std::size_t i = 0; i < count; ++i)
        {
            workers[i] = std::thread([&, i] {
                ready.arrive_and_wait();
                accepted[i] = assignments.claim(orders, first + i);
            });
        }
        for (auto &worker : workers)
            worker.join();

        std::size_t winners = 0;
        for (std::size_t i = 0; i < count; ++i)
        {
            assert(assignments.owns(orders, first + i) == accepted[i]);
            if (accepted[i])
                ++winners;
        }
        assert(winners == 1);
    }
}

int main()
{
    testOwnership();
    testIndependentClaims();
    testConcurrentClaim();
    mq::ConsumerAssignments assignments;
    expectError<std::invalid_argument>([&] { (void)assignments.claim({"", "orders", 0}, first); });
    expectError<std::invalid_argument>([&] { (void)assignments.claim({"g", "../orders", 0}, first); });
}
