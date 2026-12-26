#pragma once

#include "clients/TcpClient.hpp"
#include "protocol/ProtocolCodec.hpp"

namespace mq
{
    // One local read position. The caller owns the client and serializes requests.
    class Consumer
    {
    public:
        Consumer(TcpClient &client, std::string group, std::string topic,
                 std::uint32_t partition_id);

        [[nodiscard]] GroupResponse claim();
        // Commit only after processing all records fetched so far.
        [[nodiscard]] GroupResponse commit();
        [[nodiscard]] GroupResponse release();

        [[nodiscard]] FetchResponse fetch();
        [[nodiscard]] FetchResponse fetch(FetchLimits limits);
        std::uint64_t nextOffset() const noexcept { return request_.start_offset; }

    private:
        GroupResponse groupRequest(Operation operation, std::optional<std::uint64_t> offset = {});
        TcpClient &client_;
        FetchRequest request_;
        FetchLimits allowed_;
    };
}
