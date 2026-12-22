#pragma once

#include "protocol/Message.hpp"

#include <cstdint>

namespace mq
{

    struct Record
    {
        // {} means default initialization, which is zero for integers. equivalent to Record() = default;
        std::uint64_t offset{};       // Logical position within one partition.
        std::uint64_t timestamp_ms{}; // Milliseconds since the Unix epoch.
        Message message;
    };

} // namespace mq
