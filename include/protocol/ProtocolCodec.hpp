#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace mq
{
    enum class Operation : std::uint8_t
    {
        CreateTopic = 1,
        GetMetadata = 2
    };

    enum class Status : std::uint16_t
    {
        Ok = 0,
        InvalidRequest = 1,
        UnknownTopic = 2,
        TopicExists = 3,
        IoError = 4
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
}
