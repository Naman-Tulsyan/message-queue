#include "broker/Broker.hpp"

#include <stdexcept>
#include <utility>

namespace mq
{
    Broker::Broker(std::filesystem::path data_dir, std::uint32_t max_record_bytes)
        : data_dir_(std::move(data_dir)), max_record_bytes_(max_record_bytes)
    {
    }

    void Broker::createTopic(const std::string &name, std::uint32_t partition_count)
    {
        {
            std::lock_guard lock(mutex_);
            if (!topics_.try_emplace(name).second)
                throw std::invalid_argument("Topic already registered or being created");
        }

        // Opening and recovering logs may be slow. Other topics remain available.
        std::shared_ptr<Topic> topic;
        try
        {
            topic = std::make_shared<Topic>(data_dir_, name, partition_count, max_record_bytes_);
        }
        catch (...)
        {
            std::lock_guard lock(mutex_);
            topics_.erase(name);
            throw;
        }

        std::lock_guard lock(mutex_);
        topics_.at(name) = std::move(topic);
    }

    std::shared_ptr<Topic> Broker::lookup(const std::string &name) const
    {
        std::lock_guard lock(mutex_);
        const auto it = topics_.find(name);
        if (it == topics_.end() || !it->second)
            throw std::out_of_range("Topic unavailable");
        return it->second;
    }

    std::size_t Broker::partitionCount(const std::string &name) const
    {
        return lookup(name)->partitionCount();
    }

    std::uint64_t Broker::publish(const std::string &name, std::uint32_t partition_id, Message message)
    {
        return lookup(name)->publish(partition_id, std::move(message));
    }

    std::optional<Record> Broker::fetch(const std::string &name, std::uint32_t partition_id,
                                        std::uint64_t offset) const
    {
        return lookup(name)->fetch(partition_id, offset);
    }
}
