#include "broker/Partition.hpp"

#include <chrono>
#include <utility>

namespace mq
{
    Partition::Partition(const std::filesystem::path &path, std::uint32_t max_record_bytes)
        : log_(path, max_record_bytes)
    {
    }

    std::uint64_t Partition::publish(Message message)
    {
        std::vector<Message> messages;
        messages.push_back(std::move(message));
        return publishBatch(std::move(messages)).first;
    }

    OffsetRange Partition::publishBatch(std::vector<Message> messages)
    {
        using namespace std::chrono;
        if (messages.empty() || messages.size() > max_publish_messages)
            throw std::invalid_argument("Invalid publish message count");

        std::vector<Record> records;
        records.reserve(messages.size());
        // One lock keeps competing writers out of the entire offset range.
        std::lock_guard lock(mutex_);
        const auto first = log_.nextOffset();
        const auto timestamp = duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
        for (auto &message : messages)
            records.push_back({first + records.size(), static_cast<std::uint64_t>(timestamp), std::move(message)});
        log_.appendBatch(records);
        return {first, records.back().offset};
    }

    std::uint64_t Partition::nextOffset() const
    {
        std::lock_guard lock(mutex_);
        return log_.nextOffset();
    }

    std::vector<Record> Partition::fetchBatch(std::uint64_t offset, FetchLimits limits) const
    {
        std::lock_guard lock(mutex_);
        return log_.readBatch(offset, limits);
    }

    std::optional<Record> Partition::fetch(std::uint64_t offset) const
    {
        std::lock_guard lock(mutex_);
        if (offset == log_.nextOffset())
            return std::nullopt;
        return log_.read(offset);
    }
}
