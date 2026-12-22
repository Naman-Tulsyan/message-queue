#pragma once

#include "protocol/Record.hpp"

#include <cstdint>
#include <string>
#include <string_view>

namespace mq
{
    // Validate a length prefix before allocating. A short prefix returns zero.
    std::uint32_t recordSize(std::string_view prefix, std::uint32_t max_record_bytes);
    void validateIncompleteRecord(std::string_view bytes, std::uint64_t expected_offset,
                                  std::uint32_t max_record_bytes);

    // The limit includes the four-byte length prefix.
    std::string encodeRecord(const Record &record, std::uint32_t max_record_bytes);
    Record decodeRecord(std::string_view bytes, std::uint32_t max_record_bytes);
}
