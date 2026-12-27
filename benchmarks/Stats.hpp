#pragma once

#include <algorithm>
#include <stdexcept>
#include <vector>

namespace mq::bench
{
    struct Stats
    {
        double messages_per_second;
        double payload_mb_per_second;
        double p50_ms;
        double p95_ms;
        double p99_ms;
    };

    inline Stats summarize(std::vector<double> latency_ms, double seconds, std::size_t payload_bytes,
                           std::size_t messages_per_request = 1)
    {
        if (latency_ms.empty() || seconds <= 0 || messages_per_request == 0)
            throw std::invalid_argument("Expected samples and a positive duration");

        std::sort(latency_ms.begin(), latency_ms.end());
        // Nearest rank, with one sample per request, regardless of batch size.
        auto percentile = [&](std::size_t percent) {
            const auto rank = (latency_ms.size() * percent + 99) / 100;
            return latency_ms[rank - 1];
        };
        const auto rate = latency_ms.size() / seconds * messages_per_request;
        return {rate, rate * payload_bytes / 1'000'000, percentile(50), percentile(95), percentile(99)};
    }
}
