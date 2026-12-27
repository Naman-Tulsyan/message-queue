#include "clients/Producer.hpp"

#include <stdexcept>
#include <utility>

namespace mq
{
    namespace
    {
        std::uint32_t partitionFor(std::string_view key, std::uint32_t count)
        {
            // FNV-1a over unsigned bytes. Unsigned arithmetic wraps modulo 2^64.
            std::uint64_t hash = 14695981039346656037ULL;
            for (unsigned char byte : key)
            {
                hash ^= byte;
                hash *= 1099511628211ULL;
            }
            return static_cast<std::uint32_t>(hash % count);
        }
    }

    PublishResult Producer::publish(std::string topic, Message message)
    {
        if (!cached_ || cached_->topic != topic)
        {
            const auto query = encodeRequest({Operation::GetMetadata, next_request_id_, topic, {}});
            ++next_request_id_;
            const auto metadata = decodeResponse(client_.request(query));
            if (metadata.status != Status::Ok)
                return {metadata.status, {}, {}};

            // The codec requires a positive partition count on success.
            cached_ = TopicMetadata{topic, *metadata.partition_count};
        }

        const auto id = partitionFor(message.key, cached_->partition_count);
        return publish(std::move(topic), id, std::move(message));
    }

    PublishResult Producer::publish(std::string topic, std::uint32_t partition_id, Message message)
    {
        std::vector<Message> messages;
        messages.push_back(std::move(message));
        const auto response = publishBatch(std::move(topic), partition_id, std::move(messages));
        if (response.status != Status::Ok)
            return {response.status, {}, {}};
        return {Status::Ok, response.offsets->first, partition_id};
    }

    PublishResponse Producer::publishBatch(std::string topic, std::uint32_t partition_id,
                                            std::vector<Message> messages)
    {
        const auto limit = client_.maxBodyBytes();
        PublishRequest request{next_request_id_, std::move(topic), partition_id, std::move(messages)};
        const auto body = encodePublishRequest(request, {limit, max_publish_messages, limit});

        ++next_request_id_;
        const auto response = decodePublishResponse(client_.request(body));
        if (response.status != Status::Ok)
        {
            if (cached_ && cached_->topic == request.topic &&
                (response.status == Status::UnknownTopic || response.status == Status::UnknownPartition))
                cached_.reset();
            return response;
        }

        if (response.offsets->last - response.offsets->first != request.messages.size() - 1)
            throw std::runtime_error("Unexpected offset range for publish batch");
        return response;
    }
}
