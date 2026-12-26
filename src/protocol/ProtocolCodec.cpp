#include "protocol/ProtocolCodec.hpp"
#include "protocol/ConsumerNames.hpp"

#include <stdexcept>

namespace mq
{
    namespace
    {
        constexpr std::uint8_t version = 1;
        constexpr std::size_t max_topic_bytes = 255;

        template <typename UInt>
        void append(std::string &out, UInt value)
        {
            for (int shift = (sizeof(UInt) - 1) * 8; shift >= 0; shift -= 8)
                out.push_back(static_cast<char>((value >> shift) & 0xff));
        }

        template <typename UInt>
        UInt take(std::string_view &body)
        {
            if (body.size() < sizeof(UInt))
                throw std::invalid_argument("Truncated protocol field");
            UInt value = 0;
            for (unsigned char byte : body.substr(0, sizeof(UInt)))
                value = (value << 8) | byte;
            body.remove_prefix(sizeof(UInt));
            return value;
        }

        void checkTopicOperation(Operation op)
        {
            if (op != Operation::CreateTopic && op != Operation::GetMetadata)
                throw std::invalid_argument("Unsupported operation");
        }

        bool isGroupOperation(Operation op)
        {
            return op == Operation::Claim || op == Operation::CommitOffset || op == Operation::Release;
        }

        void checkStatus(Status status, Operation op)
        {
            const bool topic = op == Operation::CreateTopic || op == Operation::GetMetadata;
            const bool offset = op == Operation::Fetch || op == Operation::Claim || op == Operation::CommitOffset;
            const bool needs_owner = op == Operation::Fetch || op == Operation::CommitOffset || op == Operation::Release;
            if (status > Status::NotOwner ||
                (status == Status::OffsetOutOfRange && !offset) ||
                (status == Status::UnknownPartition && topic) ||
                (status == Status::TopicExists && !topic) ||
                (status == Status::ClaimConflict && op != Operation::Claim) ||
                (status == Status::NotOwner && !needs_owner))
                throw std::invalid_argument("Invalid response status for operation");
        }

        void checkName(std::string_view name)
        {
            if (name.empty() || name.size() > max_topic_bytes || name == "." || name == ".." ||
                name.find('/') != name.npos || name.find('\0') != name.npos)
                throw std::invalid_argument("Invalid topic name");
        }

        std::string header(Operation op, std::uint32_t id)
        {
            std::string out;
            append(out, version);
            append(out, static_cast<std::uint8_t>(op));
            append(out, id);
            return out;
        }

        Operation takeOperation(std::string_view &body)
        {
            if (take<std::uint8_t>(body) != version)
                throw std::invalid_argument("Unsupported protocol version");
            const auto op = static_cast<Operation>(take<std::uint8_t>(body));
            return op;
        }

        void appendBlob(std::string &out, std::string_view bytes)
        {
            append(out, static_cast<std::uint32_t>(bytes.size()));
            out.append(bytes);
        }

        std::string_view takeBlob(std::string_view &body)
        {
            const auto length = take<std::uint32_t>(body);
            if (length > body.size())
                throw std::invalid_argument("Truncated binary field");
            const auto bytes = body.substr(0, length);
            body.remove_prefix(length);
            return bytes;
        }

        void checkBatch(std::size_t count, PublishLimits limits)
        {
            if (count == 0 || count > limits.max_messages)
                throw std::invalid_argument("Invalid publish message count");
        }

        void checkMessage(std::string_view key, std::string_view payload, PublishLimits limits)
        {
            if (key.size() > limits.max_message_bytes ||
                payload.size() > limits.max_message_bytes - key.size())
                throw std::length_error("Message exceeds byte limit");
        }

        // Offset, timestamp and two blob lengths. The response also has an
        // 8-byte header, a 4-byte count and an 8-byte next offset.
        constexpr std::uint32_t record_overhead = 24;
        constexpr std::uint32_t response_overhead = 20;

        void checkFetchLimits(FetchLimits requested, FetchLimits allowed = {UINT32_MAX, UINT32_MAX})
        {
            if (requested.max_records == 0 || requested.max_records > allowed.max_records ||
                requested.max_bytes == 0 || requested.max_bytes > allowed.max_bytes ||
                requested.max_bytes > UINT32_MAX - response_overhead)
                throw std::invalid_argument("Invalid fetch limits");
        }

        void checkOffsets(const std::vector<Record> &records, std::uint64_t next)
        {
            if (next < records.size())
                throw std::invalid_argument("Invalid next fetch offset");
            auto expected = next - records.size();
            for (const auto &record : records)
                if (record.offset != expected++)
                    throw std::invalid_argument("Nonconsecutive fetch offsets");
        }

        void appendCount(std::string &out, bool required, std::optional<std::uint32_t> count)
        {
            if (required != count.has_value() || count == 0)
                throw std::invalid_argument("Invalid partition count for operation");
            if (count)
                append(out, *count);
        }

        std::optional<std::uint32_t> takeCount(std::string_view body, bool required)
        {
            std::optional<std::uint32_t> count;
            if (required)
                count = take<std::uint32_t>(body);
            if (count == 0 || !body.empty())
                throw std::invalid_argument("Invalid partition count or trailing data");
            return count;
        }
    }

    RequestHeader decodeRequestHeader(std::string_view body)
    {
        const auto op = takeOperation(body);
        if (op < Operation::CreateTopic || op > Operation::Release)
            throw std::invalid_argument("Unsupported operation");
        return {op, take<std::uint32_t>(body)};
    }

    std::string errorResponse(RequestHeader header, Status status)
    {
        if (status == Status::Ok)
            throw std::invalid_argument("Expected an error status");
        if (isGroupOperation(header.operation))
            return encodeGroupResponse({header.operation, header.request_id, status, {}});
        if (header.operation == Operation::Publish)
            return encodePublishResponse({header.request_id, status, {}});
        if (header.operation == Operation::Fetch)
            return encodeFetchResponse({header.request_id, status, {}, {}}, {});
        return encodeResponse({header.operation, header.request_id, status, {}});
    }

    void validateResponseHeader(std::string_view body, RequestHeader expected)
    {
        const auto op = takeOperation(body);
        const auto id = take<std::uint32_t>(body);
        if (op != expected.operation || id != expected.request_id)
            throw std::invalid_argument("Response does not match request");
        checkStatus(static_cast<Status>(take<std::uint16_t>(body)), op);
    }

    std::string encodeRequest(const TopicRequest &request)
    {
        checkName(request.topic);
        checkTopicOperation(request.operation);
        auto out = header(request.operation, request.request_id);
        appendBlob(out, request.topic);
        appendCount(out, request.operation == Operation::CreateTopic, request.partition_count);
        return out;
    }

    TopicRequest decodeRequest(std::string_view body)
    {
        const auto op = takeOperation(body);
        checkTopicOperation(op);
        const auto id = take<std::uint32_t>(body);
        const auto name = takeBlob(body);
        checkName(name);
        const auto count = takeCount(body, op == Operation::CreateTopic);
        return {op, id, std::string(name), count};
    }

    std::string encodeResponse(const TopicResponse &response)
    {
        checkTopicOperation(response.operation);
        checkStatus(response.status, response.operation);
        auto out = header(response.operation, response.request_id);
        append(out, static_cast<std::uint16_t>(response.status));
        appendCount(out, response.status == Status::Ok, response.partition_count);
        return out;
    }

    TopicResponse decodeResponse(std::string_view body)
    {
        const auto op = takeOperation(body);
        checkTopicOperation(op);
        const auto id = take<std::uint32_t>(body);
        const auto status = static_cast<Status>(take<std::uint16_t>(body));
        checkStatus(status, op);
        return {op, id, status, takeCount(body, status == Status::Ok)};
    }

    std::string encodePublishRequest(const PublishRequest &request, PublishLimits limits)
    {
        checkName(request.topic);
        checkBatch(request.messages.size(), limits);
        // Header, topic length, partition ID and message count occupy 18 bytes.
        std::uint64_t size = 18 + request.topic.size();
        for (const auto &message : request.messages)
        {
            checkMessage(message.key, message.payload, limits);
            size += 8ULL + message.key.size() + message.payload.size();
            if (size > limits.max_body_bytes)
                throw std::length_error("Publish body exceeds byte limit");
        }

        auto out = header(Operation::Publish, request.request_id);
        out.reserve(size);
        appendBlob(out, request.topic);
        append(out, request.partition_id);
        append(out, static_cast<std::uint32_t>(request.messages.size()));
        for (const auto &message : request.messages)
        {
            appendBlob(out, message.key);
            appendBlob(out, message.payload);
        }
        return out;
    }

    PublishRequest decodePublishRequest(std::string_view body, PublishLimits limits)
    {
        if (body.size() > limits.max_body_bytes)
            throw std::length_error("Publish body exceeds byte limit");
        if (takeOperation(body) != Operation::Publish)
            throw std::invalid_argument("Expected PUBLISH");
        const auto id = take<std::uint32_t>(body);
        const auto name = takeBlob(body);
        checkName(name);
        const auto partition = take<std::uint32_t>(body);
        const auto count = take<std::uint32_t>(body);
        checkBatch(count, limits);
        if (count > body.size() / 8)
            throw std::invalid_argument("Missing message length fields");

        PublishRequest request{id, std::string(name), partition, {}};
        request.messages.reserve(count);
        for (std::uint32_t i = 0; i < count; ++i)
        {
            const auto key = takeBlob(body);
            const auto payload = takeBlob(body);
            checkMessage(key, payload, limits);
            request.messages.push_back({std::string(key), std::string(payload)});
        }
        if (!body.empty())
            throw std::invalid_argument("Trailing publish data");
        return request;
    }

    std::string encodePublishResponse(const PublishResponse &response)
    {
        checkStatus(response.status, Operation::Publish);
        if ((response.status == Status::Ok) != response.offsets.has_value())
            throw std::invalid_argument("Publish offsets required only on success");
        auto out = header(Operation::Publish, response.request_id);
        append(out, static_cast<std::uint16_t>(response.status));
        if (response.offsets)
        {
            if (response.offsets->first > response.offsets->last)
                throw std::invalid_argument("Reversed offset range");
            append(out, response.offsets->first);
            append(out, response.offsets->last);
        }
        return out;
    }

    PublishResponse decodePublishResponse(std::string_view body)
    {
        if (takeOperation(body) != Operation::Publish)
            throw std::invalid_argument("Expected PUBLISH");
        const auto id = take<std::uint32_t>(body);
        const auto status = static_cast<Status>(take<std::uint16_t>(body));
        checkStatus(status, Operation::Publish);
        std::optional<OffsetRange> offsets;
        if (status == Status::Ok)
        {
            offsets = OffsetRange{take<std::uint64_t>(body), take<std::uint64_t>(body)};
            if (offsets->first > offsets->last)
                throw std::invalid_argument("Reversed offset range");
        }
        if (!body.empty())
            throw std::invalid_argument("Trailing publish response data");
        return {id, status, offsets};
    }

    std::string encodeFetchRequest(const FetchRequest &request, FetchLimits allowed)
    {
        validateConsumerNames(request.group, request.topic);
        checkFetchLimits(request.limits, allowed);
        auto out = header(Operation::Fetch, request.request_id);
        appendBlob(out, request.group);
        appendBlob(out, request.topic);
        append(out, request.partition_id);
        append(out, request.start_offset);
        append(out, request.limits.max_records);
        append(out, request.limits.max_bytes);
        return out;
    }

    FetchRequest decodeFetchRequest(std::string_view body, FetchLimits allowed)
    {
        if (takeOperation(body) != Operation::Fetch)
            throw std::invalid_argument("Expected FETCH");
        const auto id = take<std::uint32_t>(body);
        const auto group = takeBlob(body);
        const auto topic = takeBlob(body);
        validateConsumerNames(group, topic);
        const auto partition = take<std::uint32_t>(body);
        const auto start = take<std::uint64_t>(body);
        const FetchLimits limits{take<std::uint32_t>(body), take<std::uint32_t>(body)};
        checkFetchLimits(limits, allowed);
        if (!body.empty())
            throw std::invalid_argument("Trailing fetch request data");
        return {id, std::string(group), std::string(topic), partition, start, limits};
    }

    std::string encodeFetchResponse(const FetchResponse &response, FetchLimits limits)
    {
        checkStatus(response.status, Operation::Fetch);
        auto out = header(Operation::Fetch, response.request_id);
        append(out, static_cast<std::uint16_t>(response.status));
        if (response.status != Status::Ok)
        {
            if (!response.records.empty() || response.next_offset)
                throw std::invalid_argument("Unexpected data on fetch error");
            return out;
        }

        checkFetchLimits(limits);
        if (!response.next_offset || response.records.size() > limits.max_records)
            throw std::invalid_argument("Invalid fetch response");
        checkOffsets(response.records, *response.next_offset);
        append(out, static_cast<std::uint32_t>(response.records.size()));
        std::size_t remaining = limits.max_bytes;
        for (const auto &record : response.records)
        {
            const auto &[key, payload] = record.message;
            if (remaining < record_overhead || key.size() > remaining - record_overhead ||
                payload.size() > remaining - record_overhead - key.size())
                throw std::length_error("Fetch response exceeds byte limit");
            remaining -= record_overhead + key.size() + payload.size();
            append(out, record.offset);
            append(out, record.timestamp_ms);
            appendBlob(out, key);
            appendBlob(out, payload);
        }
        append(out, *response.next_offset);
        return out;
    }

    FetchResponse decodeFetchResponse(std::string_view body, FetchLimits limits)
    {
        if (takeOperation(body) != Operation::Fetch)
            throw std::invalid_argument("Expected FETCH");
        const auto id = take<std::uint32_t>(body);
        const auto status = static_cast<Status>(take<std::uint16_t>(body));
        checkStatus(status, Operation::Fetch);
        FetchResponse response{id, status, {}, {}};
        if (status == Status::Ok)
        {
            checkFetchLimits(limits);
            const auto count = take<std::uint32_t>(body);
            if (body.size() < 8)
                throw std::invalid_argument("Missing next offset");
            const auto record_bytes = body.size() - 8;
            if (record_bytes > limits.max_bytes)
                throw std::length_error("Fetch response exceeds byte limit");
            if (count > limits.max_records || count > record_bytes / record_overhead)
                throw std::invalid_argument("Invalid fetch record count");

            response.records.reserve(count);
            for (std::uint32_t i = 0; i < count; ++i)
            {
                const auto offset = take<std::uint64_t>(body);
                const auto timestamp = take<std::uint64_t>(body);
                const auto key = takeBlob(body);
                const auto payload = takeBlob(body);
                response.records.push_back({offset, timestamp, {std::string(key), std::string(payload)}});
            }
            response.next_offset = take<std::uint64_t>(body);
            checkOffsets(response.records, *response.next_offset);
        }
        if (!body.empty())
            throw std::invalid_argument("Trailing fetch response data");
        return response;
    }

    std::string encodeGroupRequest(const GroupRequest &request)
    {
        if (!isGroupOperation(request.operation) ||
            (request.operation == Operation::CommitOffset) != request.next_offset.has_value())
            throw std::invalid_argument("Invalid group request");
        validateConsumerNames(request.group, request.topic);
        auto out = header(request.operation, request.request_id);
        appendBlob(out, request.group);
        appendBlob(out, request.topic);
        append(out, request.partition_id);
        if (request.next_offset)
            append(out, *request.next_offset);
        return out;
    }

    GroupRequest decodeGroupRequest(std::string_view body)
    {
        const auto op = takeOperation(body);
        if (!isGroupOperation(op))
            throw std::invalid_argument("Expected group operation");
        const auto id = take<std::uint32_t>(body);
        const auto group = takeBlob(body);
        const auto topic = takeBlob(body);
        validateConsumerNames(group, topic);
        const auto partition = take<std::uint32_t>(body);
        std::optional<std::uint64_t> next;
        if (op == Operation::CommitOffset)
            next = take<std::uint64_t>(body);
        if (!body.empty())
            throw std::invalid_argument("Trailing group request data");
        return {op, id, std::string(group), std::string(topic), partition, next};
    }

    std::string encodeGroupResponse(const GroupResponse &response)
    {
        const bool needs_offset = response.status == Status::Ok && response.operation != Operation::Release;
        if (!isGroupOperation(response.operation) || needs_offset != response.next_offset.has_value())
            throw std::invalid_argument("Invalid group response");
        checkStatus(response.status, response.operation);
        auto out = header(response.operation, response.request_id);
        append(out, static_cast<std::uint16_t>(response.status));
        if (response.next_offset)
            append(out, *response.next_offset);
        return out;
    }

    GroupResponse decodeGroupResponse(std::string_view body)
    {
        const auto op = takeOperation(body);
        if (!isGroupOperation(op))
            throw std::invalid_argument("Expected group operation");
        const auto id = take<std::uint32_t>(body);
        const auto status = static_cast<Status>(take<std::uint16_t>(body));
        checkStatus(status, op);
        std::optional<std::uint64_t> next;
        if (status == Status::Ok && op != Operation::Release)
            next = take<std::uint64_t>(body);
        if (!body.empty())
            throw std::invalid_argument("Trailing group response data");
        return {op, id, status, next};
    }
}
