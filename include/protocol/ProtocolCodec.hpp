#pragma once

#include "protocol/Message.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace mq
{
    enum class Operation : std::uint8_t
    {
        CreateTopic = 1,
        GetMetadata = 2,
        Publish = 3
    };

    enum class Status : std::uint16_t
    {
        Ok = 0,
        InvalidRequest = 1,
        UnknownTopic = 2,
        TopicExists = 3,
        IoError = 4,
        UnknownPartition = 5
    };

    struct TopicRequest
    {
        Operation operation;
        std::uint32_t request_id;
        std::string topic;
        std::optional<std::uint32_t> partition_count; // CREATE_TOPIC only
    };

    struct TopicResponse
    {
        Operation operation;
        std::uint32_t request_id;
        Status status;
        std::optional<std::uint32_t> partition_count; // Success only
    };

    // These functions operate on one frame body, excluding the length prefix.
    std::string encodeRequest(const TopicRequest &request);
    TopicRequest decodeRequest(std::string_view body);
    std::string encodeResponse(const TopicResponse &response);
    TopicResponse decodeResponse(std::string_view body);

    struct PublishLimits
    {
        std::uint32_t max_body_bytes;
        std::uint32_t max_messages;
        std::uint32_t max_message_bytes; // Key and payload combined
    };

    struct PublishRequest
    {
        std::uint32_t request_id;
        std::string topic;
        std::uint32_t partition_id;
        std::vector<Message> messages;
    };

    struct OffsetRange
    {
        std::uint64_t first;
        std::uint64_t last;
    };

    struct PublishResponse
    {
        std::uint32_t request_id;
        Status status;
        std::optional<OffsetRange> offsets;
    };

    std::string encodePublishRequest(const PublishRequest &request, PublishLimits limits);
    PublishRequest decodePublishRequest(std::string_view body, PublishLimits limits);
    std::string encodePublishResponse(const PublishResponse &response);
    PublishResponse decodePublishResponse(std::string_view body);
}
