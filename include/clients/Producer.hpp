#pragma once

#include "clients/TcpClient.hpp"
#include "protocol/ProtocolCodec.hpp"

namespace mq
{
    struct PublishResult
    {
        Status status;
        std::optional<std::uint64_t> offset;
    };

    // The client must outlive the producer. Use the connection serially.
    class Producer
    {
    public:
        explicit Producer(TcpClient &client) : client_(client) {}

        [[nodiscard]] PublishResult publish(std::string topic, std::uint32_t partition_id, Message message);

    private:
        TcpClient &client_;
        std::uint32_t next_request_id_ = 1;
    };
}
