#pragma once

#include "Stats.hpp"

#include <cstdint>
#include <filesystem>

namespace mq::bench
{
    inline constexpr std::uint32_t partitions = 3;
    inline constexpr std::size_t batch_size = 64;
    inline constexpr std::size_t payload_bytes = 256;

    struct RunResult
    {
        double seconds;
        Stats delivery;
        Stats commit;
        std::size_t uncommitted_at_last_publish_ack;
        double drain_ms;
    };

    RunResult runEndToEnd(const std::filesystem::path &data, std::size_t batches_per_partition);
}
