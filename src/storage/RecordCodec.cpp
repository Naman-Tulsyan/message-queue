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
