#pragma once

#include "broker/Topic.hpp"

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
        std::optional<Record> fetch(const std::string &name, std::uint32_t partition_id,
                                    std::uint64_t offset) const;

    private:
        std::shared_ptr<Topic> lookup(const std::string &name) const;

        std::filesystem::path data_dir_;
        std::uint32_t max_record_bytes_;
        AppendLog metadata_;
        std::mutex metadata_mutex_;
        mutable std::mutex mutex_;
        // A null entry reserves the name while the topic opens its logs.
        std::unordered_map<std::string, std::shared_ptr<Topic>> topics_;
    };
}
