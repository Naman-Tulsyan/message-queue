#pragma once

#include "protocol/Record.hpp"

#include <cstdint>
#include <string>
#include <string_view>

namespace mq
{
    // The limit includes the four-byte length prefix.
    std::string encodeRecord(const Record &record, std::uint32_t max_record_bytes);
    Record decodeRecord(std::string_view bytes, std::uint32_t max_record_bytes);
}
