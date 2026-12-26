#pragma once

#include "broker/Broker.hpp"

#include <string_view>

namespace mq
{
    struct DispatchLimits
    {
        std::uint32_t max_body_bytes = 1024 * 1024;
        std::uint32_t max_partitions = 128;
        std::uint32_t max_record_bytes = 1024 * 1024;
    };

    // The server supplies a stable connection ID. The dispatcher never owns a socket.
    std::string dispatch(Broker &broker, std::uint64_t connection_id, std::string_view body, DispatchLimits limits);
}
