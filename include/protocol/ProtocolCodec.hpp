#pragma once

#include "protocol/Record.hpp"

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
        Publish = 3,
        Fetch = 4,
        Claim = 5,
        CommitOffset = 6,
        Release = 7
    };

    enum class Status : std::uint16_t
    {
        Ok = 0,
        InvalidRequest = 1,
        UnknownTopic = 2,
        TopicExists = 3,
        IoError = 4,
        UnknownPartition = 5,
        OffsetOutOfRange = 6,
        Overloaded = 7,
        ClaimConflict = 8,
        NotOwner = 9
    };

    struct RequestHeader
    {
        Operation operation;
        std::uint32_t request_id;
    };

    RequestHeader decodeRequestHeader(std::string_view body);
    std::string errorResponse(RequestHeader header, Status status);
    void validateResponseHeader(std::string_view body, RequestHeader expected);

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

    struct FetchLimits
    {
        std::uint32_t max_records;
        std::uint32_t max_bytes; // Combined encoded record bytes, excluding response overhead
    };

    struct FetchRequest
    {
        std::uint32_t request_id;
        std::string group;
        std::string topic;
        std::uint32_t partition_id;
        std::uint64_t start_offset;
        FetchLimits limits;
    };

    struct FetchResponse
    {
        std::uint32_t request_id;
        Status status;
        std::vector<Record> records;
        std::optional<std::uint64_t> next_offset; // Present on success, including empty batches
    };

    std::string encodeFetchRequest(const FetchRequest &request, FetchLimits allowed);
    FetchRequest decodeFetchRequest(std::string_view body, FetchLimits allowed);
    std::string encodeFetchResponse(const FetchResponse &response, FetchLimits limits);
    FetchResponse decodeFetchResponse(std::string_view body, FetchLimits limits);

    struct GroupRequest
    {
        Operation operation;
        std::uint32_t request_id;
        std::string group;
        std::string topic;
        std::uint32_t partition_id;
        std::optional<std::uint64_t> next_offset; // COMMIT_OFFSET only
    };

    struct GroupResponse
    {
        Operation operation;
        std::uint32_t request_id;
        Status status;
        std::optional<std::uint64_t> next_offset; // Successful CLAIM or COMMIT_OFFSET
    };

    std::string encodeGroupRequest(const GroupRequest &request);
    GroupRequest decodeGroupRequest(std::string_view body);
    std::string encodeGroupResponse(const GroupResponse &response);
    GroupResponse decodeGroupResponse(std::string_view body);
}
