#include "Stats.hpp"
#include "TestSupport.hpp"

int main()
{
    using mq::bench::summarize;
    std::vector<double> samples;
    for (int i = 101; i > 0; --i)
        samples.push_back(i);

    const auto stats = summarize(samples, 2, 1'000'000);
    assert(stats.messages_per_second == 50.5 && stats.payload_mb_per_second == 50.5);
    assert(stats.p50_ms == 51 && stats.p95_ms == 96 && stats.p99_ms == 100);

    const auto batch = summarize(samples, 2, 1'000'000, 16);
    assert(batch.messages_per_second == 808 && batch.payload_mb_per_second == 808);
    assert(batch.p99_ms == stats.p99_ms);
    const auto single = summarize({3.5}, 1, 256);
    assert(single.p50_ms == 3.5 && single.p95_ms == 3.5 && single.p99_ms == 3.5);
    expectError<std::invalid_argument>([] { summarize({}, 1, 256); });
    expectError<std::invalid_argument>([] { summarize({1}, 0, 256); });
}
