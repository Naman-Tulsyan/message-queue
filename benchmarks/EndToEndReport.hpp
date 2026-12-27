#pragma once

#include "EndToEnd.hpp"

#include <cmath>
#include <iomanip>
#include <sstream>

namespace mq::bench
{
    inline std::string messageCount(std::size_t value)
    {
        auto digits = std::to_string(value);
        for (auto i = digits.size(); i > 3; i -= 3)
            digits.insert(i - 3, 1, ',');
        return digits;
    }

    inline std::string formatResults(const RunResult &result, std::size_t messages)
    {
        std::ostringstream out;
        out << std::fixed << std::setprecision(3)
            << "\nCompleted in " << result.seconds << " seconds\n"
            << "  All " << messageCount(messages) << " messages verified. All offset commits confirmed.\n"
            << "  Throughput     " << messageCount(std::llround(result.commit.messages_per_second)) << " messages/sec\n"
            << "  Payload rate   " << result.commit.payload_mb_per_second << " MB/sec\n";

        out << "\nBatch latency in milliseconds (including time waiting in the backlog)\n"
            << "  " << std::left << std::setw(30) << "Measured from publish"
            << std::right << std::setw(13) << "p50" << std::setw(13) << "p95" << std::setw(13) << "p99" << '\n';
        auto row = [&](const char *label, const Stats &stats) {
            out << "  " << std::left << std::setw(30) << label << std::right
                << std::setw(13) << stats.p50_ms << std::setw(13) << stats.p95_ms
                << std::setw(13) << stats.p99_ms << '\n';
        };
        row("Until consumer received batch", result.delivery);
        row("Until broker confirmed commit", result.commit);
        out << "  p50 is the median. 95% of batches reached each step within its p95 time,\n"
            << "  and 99% within its p99 time.\n";

        const auto pending = result.uncommitted_at_last_publish_ack;
        out << "\nWhen the last publish was acknowledged\n";
        if (pending == 0)
            out << "  Consumers had already received all commit confirmations.\n";
        else
            out << "  " << messageCount(pending) << " messages (" << std::setprecision(1)
                << 100.0 * pending / messages << "%) still awaited commit confirmation.\n"
                << "  Consumers caught up in another " << std::setprecision(3) << result.drain_ms << " ms.\n";
        return out.str();
    }
}
