#pragma once

#include "protocol/Message.hpp"

#include <cstdint>

namespace mq {

struct Record {
    std::uint64_t offset{};        // Logical position within one partition.
    std::uint64_t timestamp_ms{};  // Milliseconds since the Unix epoch.
    Message message;
};

}  // namespace mq
