#include "clients/Producer.hpp"

#include <stdexcept>
#include <utility>

namespace mq
{
    PublishResult Producer::publish(std::string topic, std::uint32_t partition_id, Message message)
    {
        const auto limit = client_.maxBodyBytes();
        PublishRequest request{next_request_id_, std::move(topic), partition_id, {}};
        request.messages.push_back(std::move(message));
        const auto body = encodePublishRequest(request, {limit, 1, limit});

        ++next_request_id_;
        const auto response = decodePublishResponse(client_.request(body));
        if (response.status != Status::Ok)
            return {response.status, std::nullopt};

        // A single published message must have exactly one assigned offset.
        if (response.offsets->first != response.offsets->last)
            throw std::runtime_error("Unexpected offset range for single publish");
        return {Status::Ok, response.offsets->first};
    }
}
