#pragma once

#include "storage/AppendLog.hpp"

#include <mutex>
#include <optional>

namespace mq
{
    class Partition
    {
    public:
        Partition(const std::filesystem::path &path, std::uint32_t max_record_bytes);

        std::uint64_t publish(Message message);
        OffsetRange publishBatch(std::vector<Message> messages);
        std::uint64_t nextOffset() const;
        std::vector<Record> fetchBatch(std::uint64_t offset, FetchLimits limits) const;
        // Exactly at the end returns nullopt. Beyond it throws std::out_of_range.
        std::optional<Record> fetch(std::uint64_t offset) const;

    private:
        mutable std::mutex mutex_;
        AppendLog log_;
    };
}
