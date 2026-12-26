#include "TestSupport.hpp"
#include "clients/Consumer.hpp"
#include "clients/Producer.hpp"
#include "network/BrokerServer.hpp"

#include <latch>
#include <thread>
#include <vector>

namespace
{
    constexpr std::uint32_t partitions = 3;
    constexpr std::uint64_t records = 4;

    mq::Message message(std::uint32_t partition, std::uint64_t offset)
    {
        return {"partition-" + std::to_string(partition), "order-" + std::to_string(offset)};
    }

    void publish(std::uint16_t port)
    {
        mq::TcpClient client(port);
        const auto create = mq::encodeRequest({mq::Operation::CreateTopic, 1, "orders", partitions});
        const auto created = mq::decodeResponse(client.request(create));
        assert(created.status == mq::Status::Ok && created.partition_count == partitions);

        mq::Producer producer(client);
        for (std::uint32_t p = 0; p < partitions; ++p)
        {
            for (std::uint64_t offset = 0; offset < records; ++offset)
            {
                const auto ack = producer.publish("orders", p, message(p, offset));
                assert(ack.status == mq::Status::Ok && ack.partition_id == p && ack.offset == offset);
            }
        }
    }

    void readThroughEnd(mq::Consumer &consumer, std::uint32_t partition,
                        std::uint64_t start, std::uint64_t commit_at)
    {
        for (auto offset = start; offset < records; ++offset)
        {
            const auto batch = consumer.fetch();
            assert(batch.status == mq::Status::Ok && batch.records.size() == 1);
            const auto &record = batch.records.front();
            const auto expected = message(partition, offset);
            assert(record.offset == offset && record.message.key == expected.key);
            assert(record.message.payload == expected.payload);

            if (offset + 1 == commit_at)
            {
                const auto saved = consumer.commit();
                assert(saved.status == mq::Status::Ok && saved.next_offset == commit_at);
            }
        }
        const auto end = consumer.fetch();
        assert(end.status == mq::Status::Ok && end.records.empty() && end.next_offset == records);
    }

    void consumeConcurrently(std::uint16_t port)
    {
        std::latch claimed(2 * partitions);
        std::latch start(1);
        auto readPartition = [&](std::string group, std::uint32_t p, std::uint64_t commit_at) {
            mq::TcpClient client(port);
            mq::Consumer consumer(client, group, "orders", p);
            const auto claim = consumer.claim();
            assert(claim.status == mq::Status::Ok && claim.next_offset == 0);
            claimed.count_down();
            start.wait();
            readThroughEnd(consumer, p, 0, commit_at);
        };

        std::vector<std::jthread> readers;
        for (std::uint32_t p = 0; p < partitions; ++p)
        {
            readers.emplace_back(readPartition, "analytics", p, records);
            readers.emplace_back(readPartition, "audit", p, p + 1);
        }

        // Hold all six claims until the competing connection has been rejected.
        claimed.wait();
        mq::TcpClient client(port);
        mq::Consumer competitor(client, "analytics", "orders", 1);
        const auto conflict = competitor.claim();
        assert(conflict.status == mq::Status::ClaimConflict);
        const auto denied = competitor.fetch();
        assert(denied.status == mq::Status::NotOwner);
        start.count_down();
    }

    void verifyReplay(std::uint16_t port)
    {
        mq::TcpClient client(port);
        for (std::uint32_t p = 0; p < partitions; ++p)
        {
            mq::Consumer analytics(client, "analytics", "orders", p);
            const auto complete = analytics.claim();
            assert(complete.status == mq::Status::Ok && complete.next_offset == records);
            readThroughEnd(analytics, p, records, records);

            mq::Consumer audit(client, "audit", "orders", p);
            const auto partial = audit.claim();
            assert(partial.status == mq::Status::Ok && partial.next_offset == p + 1);
            readThroughEnd(audit, p, p + 1, records);
        }
    }

    void session(const fs::path &data, auto test)
    {
        mq::BrokerServer server(data, 0, 4, 8);
        std::jthread reactor([&server](std::stop_token stop) {
            const auto drained = server.run(stop);
            assert(drained);
        });
        test(server.port());
    }
}

int main()
{
    TestDirectory temp;
    session(temp.path, [](std::uint16_t port) {
        publish(port);
        consumeConcurrently(port);
    });
    session(temp.path, verifyReplay);
}
