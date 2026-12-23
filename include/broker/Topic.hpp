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
        Topic(const std::filesystem::path &data_dir, std::string name,
              std::uint32_t partition_count, std::uint32_t max_record_bytes);

        const std::string &name() const noexcept { return name_; }
        std::size_t partitionCount() const noexcept { return partitions_.size(); }

        std::uint64_t publish(std::uint32_t partition_id, Message message);
        std::optional<Record> fetch(std::uint32_t partition_id, std::uint64_t offset) const;

    private:
        std::string name_;
        std::vector<std::unique_ptr<Partition>> partitions_;
    };
}
