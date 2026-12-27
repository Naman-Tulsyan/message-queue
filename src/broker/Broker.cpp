#include "broker/Broker.hpp"

#include <charconv>
#include <stdexcept>
#include <utility>

namespace mq
{
    namespace
    {
        // 28 framing bytes, up to 255 name bytes and 10 decimal uint32 digits.
        constexpr std::uint32_t metadata_record_bytes = 28 + 255 + 10;

        std::filesystem::path metadataPath(const std::filesystem::path &data_dir)
        {
            std::filesystem::create_directories(data_dir);
            return data_dir / "topic-metadata.dat";
        }

        std::uint32_t parseCount(const std::string &text)
        {
            std::uint32_t count{};
            const auto end = text.data() + text.size();
            const auto [ptr, error] = std::from_chars(text.data(), end, count);
            if (error != std::errc{} || ptr != end || count == 0)
                throw std::runtime_error("Invalid partition count in topic metadata");
            return count;
        }
    }

    Broker::Broker(std::filesystem::path data_dir, std::uint32_t max_record_bytes)
        : data_dir_(std::move(data_dir)), max_record_bytes_(max_record_bytes),
          metadata_(metadataPath(data_dir_), metadata_record_bytes), offsets_(data_dir_)
    {
        for (std::uint64_t offset = 0; offset < metadata_.nextOffset(); ++offset)
        {
            const auto record = metadata_.read(offset);
            const auto &name = record.message.key;
            const auto count = parseCount(record.message.payload);
            if (topics_.contains(name))
                throw std::runtime_error("Duplicate topic in metadata");

            topics_.emplace(name, std::make_shared<Topic>(data_dir_, name, count, max_record_bytes_,
                                                         Topic::OpenMode::Restore));
        }
    }

    void Broker::createTopic(const std::string &name, std::uint32_t partition_count)
    {
        {
            std::lock_guard lock(mutex_);
            if (!topics_.try_emplace(name).second)
                throw TopicExists("Topic already registered or being created");
        }

        // Opening and recovering logs may be slow. Other topics remain available.
        std::shared_ptr<Topic> topic;
        try
        {
            topic = std::make_shared<Topic>(data_dir_, name, partition_count, max_record_bytes_);

            // Serialize only the metadata append. Publish the topic after the flush.
            std::lock_guard metadata_lock(metadata_mutex_);
            metadata_.append({metadata_.nextOffset(), 0, {name, std::to_string(partition_count)}});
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

    OffsetRange Broker::publishBatch(const std::string &name, std::uint32_t partition_id, std::vector<Message> messages)
    {
        return lookup(name)->publishBatch(partition_id, std::move(messages));
    }

    std::vector<Record> Broker::fetchBatch(const std::string &name, std::uint32_t partition_id,
                                       std::uint64_t offset, FetchLimits limits) const
    {
        return lookup(name)->fetchBatch(partition_id, offset, limits);
    }

    std::optional<Record> Broker::fetch(const std::string &name, std::uint32_t partition_id,
                                        std::uint64_t offset) const
    {
        return lookup(name)->fetch(partition_id, offset);
    }

    std::optional<std::uint64_t> Broker::claim(const ConsumerPartition &key, std::uint64_t connection_id)
    {
        const auto topic = lookup(key.topic);
        std::lock_guard lock(consumer_mutex_);
        const auto next = offsets_.nextOffset(key.group, key.topic, key.partition);
        if (next > topic->nextOffset(key.partition))
            throw std::out_of_range("Committed offset beyond partition end");
        if (!assignments_.claim(key, connection_id))
            return std::nullopt;
        return next;
    }

    bool Broker::owns(const ConsumerPartition &key, std::uint64_t connection_id) const
    {
        return assignments_.owns(key, connection_id);
    }

    bool Broker::commitOffset(const ConsumerPartition &key, std::uint64_t connection_id,
                              std::uint64_t next_offset)
    {
        // The log only grows. Release the partition lock before the offset store flush.
        const auto end = lookup(key.topic)->nextOffset(key.partition);
        std::lock_guard lock(consumer_mutex_);
        if (!assignments_.owns(key, connection_id))
            return false;
        if (next_offset > end)
            throw std::out_of_range("Cannot commit beyond partition end");
        offsets_.commit(key.group, key.topic, key.partition, next_offset);
        return true;
    }

    void Broker::releaseAll(std::uint64_t connection_id)
    {
        // The Reactor need not wait for a disk flush. A replacement claim still
        // takes consumer_mutex_ and therefore waits for any authorized commit.
        assignments_.releaseAll(connection_id);
    }

    bool Broker::release(const ConsumerPartition &key, std::uint64_t connection_id)
    {
        std::lock_guard lock(consumer_mutex_);
        return assignments_.release(key, connection_id);
    }
}
