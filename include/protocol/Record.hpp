#pragma once

#include "protocol/Message.hpp"

#include <cstdint>

namespace mq
{

    inline constexpr std::uint32_t max_publish_messages = 256;

    inline constexpr std::uint32_t max_fetch_records = 256;

    struct FetchLimits
    {
        std::uint32_t max_records;
        std::uint32_t max_bytes; // Combined encoded record bytes, excluding response overhead
    };

    struct OffsetRange
    {
        std::uint64_t first;
        std::uint64_t last;
    };

    struct Record
    {
        // {} means default initialization, which is zero for integers. equivalent to Record() = default;
        std::uint64_t offset{};       // Logical position within one partition.
        std::uint64_t timestamp_ms{}; // Milliseconds since the Unix epoch.
        Message message;
    };

} // namespace mq
