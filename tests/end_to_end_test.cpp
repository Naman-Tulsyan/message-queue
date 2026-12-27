#include "EndToEnd.hpp"
#include "TestSupport.hpp"
#include "broker/Broker.hpp"

int main()
{
    using namespace mq::bench;
    TestDirectory temp;
    const auto data = temp.path / "broker";
    constexpr std::size_t batches = 8;
    constexpr auto per_partition = batches * batch_size;
    const auto result = runEndToEnd(data, batches);
    assert(result.seconds > 0 && result.drain_ms >= 0);
    assert(result.commit.p50_ms >= result.delivery.p50_ms && result.delivery.p50_ms >= 0);
    assert(result.uncommitted_at_last_publish_ack <= partitions * per_partition);
    assert(result.uncommitted_at_last_publish_ack % batch_size == 0);
    expectError<std::invalid_argument>([&] { (void)runEndToEnd(data, batches); });

    mq::Broker reopened(data, 1024 * 1024);
    for (std::uint32_t p = 0; p < partitions; ++p)
    {
        const auto resume = reopened.claim({"analytics", "orders", p}, 42);
        assert(resume == per_partition);
        const auto end = reopened.fetch("orders", p, *resume);
        assert(!end);
        const auto last = reopened.fetch("orders", p, *resume - 1);
        assert(last && last->offset == per_partition - 1);
    }
}
