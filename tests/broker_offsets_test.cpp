#include "TestSupport.hpp"
#include "broker/Broker.hpp"

#include <latch>
#include <thread>

namespace
{
    const mq::ConsumerPartition orders{"analytics", "orders", 0};
    const mq::ConsumerPartition email{"email", "orders", 0};
    constexpr std::uint64_t first = 42;
    constexpr std::uint64_t replacement = 43;

    void testCommitAndReplay()
    {
        TestDirectory temp;
        {
            mq::Broker broker(temp.path, 128);
            expectError<std::out_of_range>([&] { (void)broker.claim(orders, first); });
            broker.createTopic("orders", 2);
            expectError<std::out_of_range>([&] {
                (void)broker.claim({"analytics", "orders", 2}, first);
            });
            const auto start = broker.claim(orders, first);
            const auto conflict = broker.claim(orders, replacement);
            assert(start == 0 && !conflict);
            expectError<std::out_of_range>([&] { (void)broker.commitOffset(orders, first, 1); });

            broker.publish("orders", 0, {"a", "paid"});
            broker.publish("orders", 0, {"b", "shipped"});
            const auto unauthorized = broker.commitOffset(orders, replacement, 1);
            assert(!unauthorized);
            const auto committed = broker.commitOffset(orders, first, 1);
            const auto retried = broker.commitOffset(orders, first, 1);
            assert(committed && retried);
            expectError<std::invalid_argument>([&] { (void)broker.commitOffset(orders, first, 0); });
            expectError<std::out_of_range>([&] { (void)broker.commitOffset(orders, first, 3); });

            const auto independent = broker.claim(email, replacement);
            const auto other = broker.claim({"analytics", "orders", 1}, first);
            assert(independent == 0 && other == 0);
            const auto denied = broker.release(orders, replacement);
            const auto released = broker.release(orders, first);
            assert(!denied && released);
            const auto resume = broker.claim(orders, replacement);
            assert(resume == 1);
            const auto stale = broker.commitOffset(orders, first, 2);
            assert(!stale);
            const auto uncommitted = broker.fetch("orders", 0, *resume);
            assert(uncommitted && uncommitted->message.payload == "shipped");
        }

        // Restart drops the claim. A fetch without a commit must replay.
        {
            mq::Broker broker(temp.path, 128);
            const auto resume = broker.claim(orders, first);
            assert(resume == 1);
            const auto replay = broker.fetch("orders", 0, *resume);
            assert(replay && replay->message.payload == "shipped");
            const auto saved = broker.commitOffset(orders, first, 2);
            assert(saved);
        }
        mq::Broker reopened(temp.path, 128);
        const auto end = reopened.claim(orders, replacement);
        const auto independent = reopened.claim(email, first);
        assert(end == 2 && independent == 0);
    }

    void testCommitRacingWithRelease(bool disconnect)
    {
        TestDirectory temp;
        mq::Broker broker(temp.path, 128);
        broker.createTopic("orders", 1);
        broker.publish("orders", 0, {"a", "paid"});
        const auto start = broker.claim(orders, first);
        assert(start == 0);

        std::latch ready(2);
        bool committed = false;
        std::thread worker([&] {
            ready.arrive_and_wait();
            committed = broker.commitOffset(orders, first, 1);
        });
        ready.arrive_and_wait();
        if (disconnect)
            broker.releaseAll(first);
        else
        {
            const auto released = broker.release(orders, first);
            assert(released);
        }
        const auto resume = broker.claim(orders, replacement);
        worker.join();

        // An authorized commit must finish before the replacement reads progress.
        assert(resume == (committed ? 1u : 0u));
        const auto stale = broker.commitOffset(orders, first, 1);
        assert(!stale);
        const auto repeated = broker.claim(orders, replacement);
        assert(repeated == resume);
    }
}

int main()
{
    testCommitAndReplay();
    testCommitRacingWithRelease(false);
    testCommitRacingWithRelease(true);
}
