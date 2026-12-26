#include "clients/Consumer.hpp"

#include <stdexcept>
#include <utility>

namespace mq
{
    Consumer::Consumer(TcpClient &client, std::string group, std::string topic,
                       std::uint32_t partition_id)
        : client_(client),
          request_{1, std::move(group), std::move(topic), partition_id, 0, {}}
    {
        // Leave room for the response header, record count and next offset.
        constexpr std::uint32_t overhead = 20;
        if (client.maxBodyBytes() <= overhead)
            throw std::invalid_argument("Client frame limit too small for FETCH");
        allowed_ = {UINT32_MAX, client.maxBodyBytes() - overhead};
    }

    GroupResponse Consumer::groupRequest(Operation operation, std::optional<std::uint64_t> offset)
    {
        const auto body = encodeGroupRequest({operation, request_.request_id, request_.group,
                                              request_.topic, request_.partition_id, offset});
        ++request_.request_id;
        return decodeGroupResponse(client_.request(body));
    }

    GroupResponse Consumer::claim()
    {
        auto response = groupRequest(Operation::Claim);
        if (response.status == Status::Ok)
            request_.start_offset = *response.next_offset;
        return response;
    }

    GroupResponse Consumer::commit()
    {
        auto response = groupRequest(Operation::CommitOffset, request_.start_offset);
        if (response.status == Status::Ok && *response.next_offset != request_.start_offset)
            throw std::runtime_error("COMMIT_OFFSET response does not match requested offset");
        return response;
    }

    GroupResponse Consumer::release()
    {
        return groupRequest(Operation::Release);
    }

    FetchResponse Consumer::fetch()
    {
        return fetch({1, allowed_.max_bytes});
    }

    FetchResponse Consumer::fetch(FetchLimits limits)
    {
        request_.limits = limits;
        const auto body = encodeFetchRequest(request_, allowed_);
        ++request_.request_id;
        auto response = decodeFetchResponse(client_.request(body), limits);
        if (response.status != Status::Ok)
            return response;

        // The codec checks internal continuity. Also verify where this batch began.
        const auto start = response.records.empty() ? *response.next_offset
                                                    : response.records.front().offset;
        if (start != request_.start_offset)
            throw std::runtime_error("FETCH response does not match requested offset");

        request_.start_offset = *response.next_offset;
        return response;
    }
}
