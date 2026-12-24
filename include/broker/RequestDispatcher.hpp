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

    // One complete frame body in, one response body out. No socket ownership.
    std::string dispatch(Broker &broker, std::string_view body, DispatchLimits limits);
}
