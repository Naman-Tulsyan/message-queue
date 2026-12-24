#include "protocol/ProtocolCodec.hpp"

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

        void checkStatus(Status status, Operation op)
        {
            if (status > Status::UnknownPartition ||
                (op == Operation::Publish ? status == Status::TopicExists : status == Status::UnknownPartition))
                throw std::invalid_argument("Unknown response status");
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
}
