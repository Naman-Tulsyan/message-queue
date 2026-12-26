#include "broker/RequestDispatcher.hpp"
#include "protocol/ProtocolCodec.hpp"

#include <algorithm>
#include <utility>

namespace mq
{
    namespace
    {
        std::string executeGroup(Broker &broker, std::uint64_t connection_id, RequestHeader header,
                                 std::string_view body)
        {
            const auto request = decodeGroupRequest(body);
            const ConsumerPartition key{request.group, request.topic, request.partition_id};
            // Missing topics propagate to dispatch. Check the partition before interpreting
            // an out-of-range offset from claim or commit.
            if (key.partition >= broker.partitionCount(key.topic))
                return errorResponse(header, Status::UnknownPartition);

            if (header.operation == Operation::Release)
            {
                if (!broker.release(key, connection_id))
                    return errorResponse(header, Status::NotOwner);
                return encodeGroupResponse({header.operation, header.request_id, Status::Ok, {}});
            }

            try
            {
                if (header.operation == Operation::Claim)
                {
                    const auto next = broker.claim(key, connection_id);
                    if (!next)
                        return errorResponse(header, Status::ClaimConflict);
                    return encodeGroupResponse({header.operation, header.request_id, Status::Ok, next});
                }

                if (!broker.commitOffset(key, connection_id, *request.next_offset))
                    return errorResponse(header, Status::NotOwner);
                return encodeGroupResponse({header.operation, header.request_id, Status::Ok, request.next_offset});
            }
            catch (const std::out_of_range &)
            {
                return errorResponse(header, Status::OffsetOutOfRange);
            }
        }

        std::string execute(Broker &broker, std::uint64_t connection_id, RequestHeader header,
                            std::string_view body, DispatchLimits limits)
        {
            const auto id = header.request_id;
            switch (header.operation)
            {
            case Operation::CreateTopic:
            case Operation::GetMetadata:
            {
                const auto request = decodeRequest(body);
                if (request.operation == Operation::CreateTopic)
                {
                    if (*request.partition_count > limits.max_partitions)
                        return errorResponse(header, Status::InvalidRequest);
                    broker.createTopic(request.topic, *request.partition_count);
                }
                const auto count = broker.partitionCount(request.topic);
                return encodeResponse({request.operation, id, Status::Ok, static_cast<std::uint32_t>(count)});
            }
            case Operation::Publish:
            {
                // Allow for storage framing (28) and a future FETCH reply (20 + 24).
                const auto max_message = std::min(limits.max_record_bytes - 28, limits.max_body_bytes - 44);
                auto request = decodePublishRequest(body, {limits.max_body_bytes, 1, max_message});
                if (request.partition_id >= broker.partitionCount(request.topic))
                    return errorResponse(header, Status::UnknownPartition);
                const auto offset = broker.publish(request.topic, request.partition_id,
                                                   std::move(request.messages.front()));
                return encodePublishResponse({id, Status::Ok, OffsetRange{offset, offset}});
            }
            case Operation::Fetch:
            {
                // Allow larger requested counts, but serve at most one record.
                const auto request = decodeFetchRequest(body, {UINT32_MAX, limits.max_body_bytes - 20});
                if (request.partition_id >= broker.partitionCount(request.topic))
                    return errorResponse(header, Status::UnknownPartition);

                if (!broker.owns({request.group, request.topic, request.partition_id}, connection_id))
                    return errorResponse(header, Status::NotOwner);

                FetchResponse response{id, Status::Ok, {}, request.start_offset};
                try
                {
                    auto record = broker.fetch(request.topic, request.partition_id, request.start_offset);
                    if (record)
                    {
                        response.records.push_back(std::move(*record));
                        response.next_offset = request.start_offset + 1;
                    }
                }
                catch (const std::out_of_range &)
                {
                    return errorResponse(header, Status::OffsetOutOfRange);
                }
                return encodeFetchResponse(response, request.limits);
            }
            case Operation::Claim:
            case Operation::CommitOffset:
            case Operation::Release:
                return executeGroup(broker, connection_id, header, body);
            }
            throw std::invalid_argument("Unsupported operation");
        }
    }

    std::string dispatch(Broker &broker, std::uint64_t connection_id, std::string_view body, DispatchLimits limits)
    {
        if (limits.max_body_bytes < 44 || limits.max_record_bytes < 28)
            throw std::invalid_argument("Invalid dispatch limits");
        // Without a valid header there is no supported response to correlate.
        const auto header = decodeRequestHeader(body);
        if (body.size() > limits.max_body_bytes)
            return errorResponse(header, Status::InvalidRequest);
        try
        {
            return execute(broker, connection_id, header, body, limits);
        }
        catch (const TopicExists &)
        {
            return errorResponse(header, Status::TopicExists);
        }
        catch (const std::out_of_range &)
        {
            return errorResponse(header, Status::UnknownTopic);
        }
        catch (const std::invalid_argument &)
        {
            return errorResponse(header, Status::InvalidRequest);
        }
        catch (const std::length_error &)
        {
            return errorResponse(header, Status::InvalidRequest);
        }
        catch (const std::logic_error &)
        {
            return errorResponse(header, Status::IoError);
        }
        catch (const std::runtime_error &)
        {
            return errorResponse(header, Status::IoError);
        }
    }
}
