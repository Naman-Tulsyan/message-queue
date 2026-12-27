#pragma once

#include "broker/ConsumerAssignments.hpp"
#include "broker/Topic.hpp"
#include "storage/OffsetStore.hpp"

#include <mutex>
#include <stdexcept>
#include <unordered_map>

namespace mq
{
    class TopicExists : public std::invalid_argument
    {
    public:
        using std::invalid_argument::invalid_argument;
    };

    class Broker
    {
    public:
        Broker(std::filesystem::path data_dir, std::uint32_t max_record_bytes);

        void createTopic(const std::string &name, std::uint32_t partition_count);
        std::size_t partitionCount(const std::string &name) const;
        std::uint64_t publish(const std::string &name, std::uint32_t partition_id, Message message);
        OffsetRange publishBatch(const std::string &name, std::uint32_t partition_id, std::vector<Message> messages);
        std::vector<Record> fetchBatch(const std::string &name, std::uint32_t partition_id,
                                       std::uint64_t offset, FetchLimits limits) const;
        std::optional<Record> fetch(const std::string &name, std::uint32_t partition_id,
                                    std::uint64_t offset) const;

        // Return the next committed offset, or nullopt if another connection owns the claim.
        [[nodiscard]] std::optional<std::uint64_t> claim(const ConsumerPartition &key,
                                                       std::uint64_t connection_id);
        [[nodiscard]] bool owns(const ConsumerPartition &key, std::uint64_t connection_id) const;
        // False means the caller does not own this partition in the group.
        [[nodiscard]] bool commitOffset(const ConsumerPartition &key, std::uint64_t connection_id,
                                        std::uint64_t next_offset);
        [[nodiscard]] bool release(const ConsumerPartition &key, std::uint64_t connection_id);

        void releaseAll(std::uint64_t connection_id);

    private:
        std::shared_ptr<Topic> lookup(const std::string &name) const;

        std::filesystem::path data_dir_;
        std::uint32_t max_record_bytes_;
        AppendLog metadata_;
        OffsetStore offsets_;
        ConsumerAssignments assignments_;
        // Serialize compound operations spanning assignments and persisted offsets.
        std::mutex consumer_mutex_;
        std::mutex metadata_mutex_;
        mutable std::mutex mutex_;
        // A null entry reserves the name while the topic opens its logs.
        std::unordered_map<std::string, std::shared_ptr<Topic>> topics_;
    };
}
