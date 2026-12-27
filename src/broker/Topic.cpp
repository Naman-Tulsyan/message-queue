#include "broker/Topic.hpp"

#include <stdexcept>
#include <utility>

namespace mq
{
    namespace
    {
        void prepareDirectory(const std::filesystem::path &path, Topic::OpenMode mode)
        {
            if (mode == Topic::OpenMode::Restore)
            {
                if (!std::filesystem::is_directory(std::filesystem::symlink_status(path)))
                    throw std::runtime_error("Missing or invalid topic directory");
                return;
            }
            if (std::filesystem::is_symlink(path))
                throw std::invalid_argument("Unexpected symbolic link in topic storage");
            std::filesystem::create_directory(path);
        }
    }

    Topic::Topic(const std::filesystem::path &data_dir, std::string name,
                 std::uint32_t partition_count, std::uint32_t max_record_bytes, OpenMode mode)
        : name_(std::move(name))
    {
        // A topic name must be a single directory component.
        if (name_.empty() || name_ == "." || name_ == ".." ||
            name_.find('/') != std::string::npos || name_.find('\0') != std::string::npos)
            throw std::invalid_argument("Invalid topic name");
        if (partition_count == 0)
            throw std::invalid_argument("A topic needs at least one partition");

        if (mode == OpenMode::CreateOrOpen)
            std::filesystem::create_directories(data_dir);
        const auto topics = data_dir / "topics";
        const auto root = topics / name_;
        prepareDirectory(topics, mode);
        prepareDirectory(root, mode);

        for (std::uint32_t id = 0; id < partition_count; ++id)
        {
            const auto directory = root / ("partition-" + std::to_string(id));
            prepareDirectory(directory, mode);
            const auto path = directory / "00000000000000000000.log";
            if (mode == OpenMode::Restore && !std::filesystem::is_regular_file(std::filesystem::symlink_status(path)))
                throw std::runtime_error("Missing or invalid partition log");
            partitions_.push_back(std::make_unique<Partition>(path, max_record_bytes));
        }
    }

    std::uint64_t Topic::publish(std::uint32_t partition_id, Message message)
    {
        return partitions_.at(partition_id)->publish(std::move(message));
    }

    OffsetRange Topic::publishBatch(std::uint32_t partition_id, std::vector<Message> messages)
    {
        return partitions_.at(partition_id)->publishBatch(std::move(messages));
    }

    std::uint64_t Topic::nextOffset(std::uint32_t partition_id) const
    {
        return partitions_.at(partition_id)->nextOffset();
    }

    std::vector<Record> Topic::fetchBatch(std::uint32_t partition_id, std::uint64_t offset, FetchLimits limits) const
    {
        return partitions_.at(partition_id)->fetchBatch(offset, limits);
    }

    std::optional<Record> Topic::fetch(std::uint32_t partition_id, std::uint64_t offset) const
    {
        return partitions_.at(partition_id)->fetch(offset);
    }
}
