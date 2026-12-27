#include "EndToEnd.hpp"

#include <iomanip>
#include <iostream>

int main(int argc, char **argv)
{
    using namespace mq::bench;
    try
    {
        if (argc != 2)
            throw std::invalid_argument("Usage: end_to_end_benchmark NEW_DATA_DIRECTORY");
        constexpr std::size_t batches = 2048;
        const auto result = runEndToEnd(argv[1], batches);
        std::cout << std::fixed << std::setprecision(3)
                  << "producers=" << partitions << " consumers=" << partitions << " partitions=" << partitions
                  << " batch=" << batch_size << " payload_bytes=" << payload_bytes
                  << " tcp_nodelay=on ack=fsync commit=per_batch\n"
                  << "messages=" << batches * batch_size * partitions << " seconds=" << result.seconds
                  << " msg/s=" << result.commit.messages_per_second
                  << " payload_MB/s=" << result.commit.payload_mb_per_second << '\n';
        auto print = [](const char *label, const Stats &stats) {
            std::cout << label << " p50_ms=" << stats.p50_ms << " p95_ms=" << stats.p95_ms
                      << " p99_ms=" << stats.p99_ms << '\n';
        };
        print("publish_to_fetch", result.delivery);
        print("publish_to_commit_ack", result.commit);
        std::cout << "records_awaiting_commit_ack_at_last_publish_ack=" << result.uncommitted_at_last_publish_ack
                  << " drain_ms=" << result.drain_ms << '\n';
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
