#include "EndToEndReport.hpp"
#include "TestSupport.hpp"
#include "broker/Broker.hpp"

int main()
{
    using namespace mq::bench;
    // Use fixed timings so the report checks do not depend on machine speed.
    RunResult sample{4.173, {94231.632, 24.123, 1263.402, 1498.139, 1532.575},
                     {94231.632, 24.123, 1264.477, 1499.375, 1533.897}, 200512, 1192.441};
    const auto report = formatResults(sample, 393216);
    assert(report.find("393,216 messages verified") != std::string::npos);
    assert(report.find("94,232 messages/sec") != std::string::npos);
    assert(report.find("24.123 MB/sec") != std::string::npos);
    assert(report.find("1532.575") < report.find("1533.897"));
    assert(report.find("1533.897") != std::string::npos);
    assert(report.find("200,512 messages (51.0%)") != std::string::npos);
    assert(report.find("1192.441 ms") != std::string::npos);
    sample.uncommitted_at_last_publish_ack = 0;
    sample.drain_ms = 0;
    const auto caught_up = formatResults(sample, 393216);
    assert(caught_up.find("already received all commit confirmations") != std::string::npos);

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
