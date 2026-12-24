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

        void checkOperation(Operation op)
        {
            if (op != Operation::CreateTopic && op != Operation::GetMetadata)
                throw std::invalid_argument("Unsupported operation");
        }

        void checkStatus(Status status)
        {
            if (status > Status::IoError)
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
            checkOperation(op);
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
            checkOperation(op);
            return op;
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
        auto out = header(request.operation, request.request_id);
        append(out, static_cast<std::uint32_t>(request.topic.size()));
        out.append(request.topic);
        appendCount(out, request.operation == Operation::CreateTopic, request.partition_count);
        return out;
    }

    TopicRequest decodeRequest(std::string_view body)
    {
        const auto op = takeOperation(body);
        const auto id = take<std::uint32_t>(body);
        const auto length = take<std::uint32_t>(body);
        if (length > body.size())
            throw std::invalid_argument("Truncated topic name");
        const auto name = body.substr(0, length);
        checkName(name);
        body.remove_prefix(length);
        const auto count = takeCount(body, op == Operation::CreateTopic);
        return {op, id, std::string(name), count};
    }

    std::string encodeResponse(const TopicResponse &response)
    {
        checkStatus(response.status);
        auto out = header(response.operation, response.request_id);
        append(out, static_cast<std::uint16_t>(response.status));
        appendCount(out, response.status == Status::Ok, response.partition_count);
        return out;
    }

    TopicResponse decodeResponse(std::string_view body)
    {
        const auto op = takeOperation(body);
        const auto id = take<std::uint32_t>(body);
        const auto status = static_cast<Status>(take<std::uint16_t>(body));
        checkStatus(status);
        return {op, id, status, takeCount(body, status == Status::Ok)};
    }
}
