#include "storage/OffsetStore.hpp"

#include <charconv>
#include <stdexcept>

namespace mq
{
    namespace
    {
        // Record framing, two names, two separators, decimal uint32 and uint64.
        constexpr std::uint32_t max_entry_bytes = 28 + 255 + 255 + 2 + 10 + 20;

        std::filesystem::path offsetPath(const std::filesystem::path &data_dir)
        {
            std::filesystem::create_directories(data_dir);
            return data_dir / "consumer-offsets.dat";
        }

        void validateNames(std::string_view group, std::string_view topic)
        {
            if (group.empty() || group.size() > 255 || group.find('\0') != group.npos)
                throw std::invalid_argument("Invalid consumer group");
            if (topic.empty() || topic.size() > 255 || topic == "." || topic == ".." ||
                topic.find('/') != topic.npos || topic.find('\0') != topic.npos)
                throw std::invalid_argument("Invalid topic name");
        }

        std::string makeKey(std::string_view group, std::string_view topic, std::uint32_t partition)
        {
            validateNames(group, topic);
            return std::string(group) + '\0' + std::string(topic) + '\0' + std::to_string(partition);
        }

        template <typename UInt>
        UInt parseNumber(std::string_view text)
        {
            UInt value{};
            const auto end = text.data() + text.size();
            const auto [ptr, error] = std::from_chars(text.data(), end, value);
            if (error != std::errc{} || ptr != end || (text.size() > 1 && text.front() == '0'))
                throw std::runtime_error("Invalid number in offset log");
            return value;
        }

        void validateKey(std::string_view key)
        {
            const auto first = key.find('\0');
            if (first == key.npos)
                throw std::runtime_error("Missing group separator in offset log");
            const auto second = key.find('\0', first + 1);
            if (second == key.npos)
                throw std::runtime_error("Missing topic separator in offset log");
            validateNames(key.substr(0, first), key.substr(first + 1, second - first - 1));
            parseNumber<std::uint32_t>(key.substr(second + 1));
        }
    }

    OffsetStore::OffsetStore(const std::filesystem::path &data_dir)
        : log_(offsetPath(data_dir), max_entry_bytes)
    {
        for (std::uint64_t i = 0; i < log_.nextOffset(); ++i)
        {
            const auto entry = log_.read(i);
            validateKey(entry.message.key);
            const auto next = parseNumber<std::uint64_t>(entry.message.payload);
            auto &current = offsets_[entry.message.key];
            if (entry.timestamp_ms != 0 || next < current)
                throw std::runtime_error("Invalid consumer offset entry");
            current = next;
        }
    }

    std::uint64_t OffsetStore::nextOffset(std::string_view group, std::string_view topic,
                                          std::uint32_t partition) const
    {
        const auto key = makeKey(group, topic, partition);
        std::lock_guard lock(mutex_);
        const auto it = offsets_.find(key);
        return it == offsets_.end() ? 0 : it->second;
    }

    void OffsetStore::commit(std::string_view group, std::string_view topic, std::uint32_t partition,
                             std::uint64_t next_offset)
    {
        const auto key = makeKey(group, topic, partition);
        std::lock_guard lock(mutex_);
        // Allocate the map entry before writing. A failed append leaves progress unchanged.
        auto &current = offsets_[key];
        if (next_offset < current)
            throw std::invalid_argument("Cannot move a committed offset backwards");
        if (next_offset == current)
            return;

        log_.append({log_.nextOffset(), 0, {key, std::to_string(next_offset)}});
        current = next_offset;
    }
}
