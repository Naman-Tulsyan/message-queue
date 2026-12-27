#pragma once

#include "broker/Partition.hpp"

#include <memory>
#include <string>
#include <vector>

namespace mq
{
    class Topic
    {
    public:
        enum class OpenMode { CreateOrOpen, Restore };

        Topic(const std::filesystem::path &data_dir, std::string name,
              std::uint32_t partition_count, std::uint32_t max_record_bytes,
              OpenMode mode = OpenMode::CreateOrOpen);

        const std::string &name() const noexcept { return name_; }
        std::size_t partitionCount() const noexcept { return partitions_.size(); }

        std::uint64_t publish(std::uint32_t partition_id, Message message);
        OffsetRange publishBatch(std::uint32_t partition_id, std::vector<Message> messages);
        std::uint64_t nextOffset(std::uint32_t partition_id) const;
        std::vector<Record> fetchBatch(std::uint32_t partition_id, std::uint64_t offset, FetchLimits limits) const;
        std::optional<Record> fetch(std::uint32_t partition_id, std::uint64_t offset) const;

    private:
        std::string name_;
        std::vector<std::unique_ptr<Partition>> partitions_;
    };
}
