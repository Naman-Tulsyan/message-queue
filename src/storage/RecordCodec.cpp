#include "storage/RecordCodec.hpp"

#include <stdexcept>

namespace mq
{
    namespace
    {
        // Body length, offset, timestamp, key length and payload length.
        constexpr std::uint32_t fixed_bytes = 4 + 8 + 8 + 4 + 4;

        template <typename UInt>
        void appendInteger(std::string &bytes, UInt value)
        {
            for (int shift = (sizeof(UInt) - 1) * 8; shift >= 0; shift -= 8)
                bytes.push_back(static_cast<char>((value >> shift) & 0xff));
        }

        template <typename UInt>
        UInt readInteger(std::string_view &bytes)
        {
            if (bytes.size() < sizeof(UInt))
                throw std::invalid_argument("Incomplete record integer");

            UInt value = 0;
            for (unsigned char byte : bytes.substr(0, sizeof(UInt)))
                value = (value << 8) | byte;

            bytes.remove_prefix(sizeof(UInt));
            return value;
        }

        // Missing low bytes are zero in the smallest possible completion.
        std::uint32_t minimumLength(std::string_view prefix)
        {
            std::uint32_t value = 0;
            for (unsigned char byte : prefix)
                value = (value << 8) | byte;
            return value << (8 * (4 - prefix.size()));
        }

        template <typename UInt>
        void checkPrefix(std::string_view bytes, UInt expected)
        {
            std::string encoded;
            appendInteger(encoded, expected);
            if (!encoded.starts_with(bytes.substr(0, sizeof(UInt))))
                throw std::invalid_argument("Inconsistent partial record");
        }
    }

    std::uint32_t recordSize(std::string_view prefix, std::uint32_t max_record_bytes)
    {
        if (prefix.empty() || prefix.size() > 4)
            throw std::invalid_argument("Expected one to four length bytes");
        const auto body = minimumLength(prefix);
        if (max_record_bytes < fixed_bytes || body > max_record_bytes - 4)
            throw std::length_error("Record exceeds size limit");
        if (prefix.size() < 4)
            return 0;
        if (body < fixed_bytes - 4)
            throw std::invalid_argument("Record body too short");
        return body + 4;
    }

    void validateIncompleteRecord(std::string_view bytes, std::uint64_t expected_offset,
                                  std::uint32_t max_record_bytes)
    {
        const auto size = recordSize(bytes.substr(0, 4), max_record_bytes);
        if (size == 0)
            return;
        if (bytes.size() >= size)
            throw std::invalid_argument("Expected a partial record");

        checkPrefix(bytes.substr(4), expected_offset);
        // The timestamp can have any value. Key length begins at byte 20.
        if (bytes.size() <= 20)
            return;
        const auto key_size = minimumLength(bytes.substr(20, 4));
        const auto data_size = size - fixed_bytes;
        if (key_size > data_size)
            throw std::invalid_argument("Invalid partial key length");
        if (bytes.size() > 24 + key_size)
            checkPrefix(bytes.substr(24 + key_size), data_size - key_size);
    }

    std::string encodeRecord(const Record &record, std::uint32_t max_record_bytes)
    {
        const auto &[key, payload] = record.message;
        const auto size = fixed_bytes + key.size() + payload.size();

        if (size > max_record_bytes)
            throw std::length_error("Record exceeds size limit");

        std::string bytes;
        bytes.reserve(size);

        appendInteger<std::uint32_t>(bytes, size - 4);
        appendInteger(bytes, record.offset);
        appendInteger(bytes, record.timestamp_ms);
        appendInteger<std::uint32_t>(bytes, key.size());
        bytes.append(key);
        appendInteger<std::uint32_t>(bytes, payload.size());
        bytes.append(payload);
        return bytes;
    }

    Record decodeRecord(std::string_view bytes, std::uint32_t max_record_bytes)
    {
        if (bytes.size() > max_record_bytes)
            throw std::length_error("Record exceeds size limit");

        const auto body_size = readInteger<std::uint32_t>(bytes);
        if (body_size != bytes.size())
            throw std::invalid_argument("Record length mismatch");

        const auto offset = readInteger<std::uint64_t>(bytes);
        const auto timestamp = readInteger<std::uint64_t>(bytes);
        const auto key_size = readInteger<std::uint32_t>(bytes);
        if (key_size > bytes.size())
            throw std::invalid_argument("Invalid key length");

        const auto key = bytes.substr(0, key_size);
        bytes.remove_prefix(key_size);
        const auto payload_size = readInteger<std::uint32_t>(bytes);
        if (payload_size != bytes.size())
            throw std::invalid_argument("Invalid payload length");

        return {offset, timestamp, {std::string(key), std::string(bytes)}};
    }
}
