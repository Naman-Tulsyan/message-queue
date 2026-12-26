#include "TestSupport.hpp"
#include "clients/Consumer.hpp"
#include "clients/Producer.hpp"
#include "network/BrokerServer.hpp"

#include <array>
#include <barrier>
#include <map>
#include <thread>
#include <vector>

namespace
{
    constexpr std::uint32_t producer_count = 4;
    constexpr std::uint32_t rounds = 8;
    constexpr std::uint32_t partition_count = 3;

    struct Acknowledgement
    {
        std::uint32_t partition;
        std::uint64_t offset;
        mq::Message message;
    };

    using Receipts = std::array<std::vector<Acknowledgement>, producer_count>;

    void publishConcurrently(std::uint16_t port, Receipts &receipts)
    {
        std::barrier start_round(producer_count);
        std::vector<std::jthread> writers;
        for (std::uint32_t id = 0; id < producer_count; ++id)
        {
            writers.emplace_back([&, id] {
                mq::TcpClient client(port);
                mq::Producer producer(client);
                for (std::uint32_t round = 0; round < rounds; ++round)
                {
                    // First contend for partition 0, then split into pairs on 1 and 2.
                    const auto partition = round < rounds / 2 ? 0u : 1u + id % 2;
                    const mq::Message message{"producer-" + std::to_string(id),
                                              "round-" + std::to_string(round)};
                    start_round.arrive_and_wait();
                    const auto ack = producer.publish("orders", partition, message);
                    assert(ack.status == mq::Status::Ok && ack.offset && ack.partition_id == partition);
                    receipts[id].push_back({partition, *ack.offset, message});
                }
            });
        }
        // Each writer owns one vector. All jthreads join before the caller reads them.
    }

    void verifyRecords(std::uint16_t port, const Receipts &receipts)
    {
        std::array<std::map<std::uint64_t, mq::Message>, partition_count> expected;
        for (const auto &writer : receipts)
        {
            assert(writer.size() == rounds);
            std::array<std::uint64_t, partition_count> next_minimum{};
            for (const auto &ack : writer)
            {
                assert(ack.offset >= next_minimum[ack.partition]);
                next_minimum[ack.partition] = ack.offset + 1;
                const auto inserted = expected[ack.partition].emplace(ack.offset, ack.message).second;
                assert(inserted);
            }
        }

        mq::TcpClient reader(port);
        for (std::uint32_t partition = 0; partition < partition_count; ++partition)
        {
            mq::Consumer consumer(reader, "audit", "orders", partition);
            const auto consumer_claim = consumer.claim();
            assert(consumer_claim.status == mq::Status::Ok);
            for (const auto &[offset, message] : expected[partition])
            {
                assert(offset == consumer.nextOffset());
                const auto result = consumer.fetch();
                assert(result.status == mq::Status::Ok && result.records.size() == 1);
                const auto &record = result.records.front();
                assert(record.offset == offset);
                assert(record.message.key == message.key && record.message.payload == message.payload);
            }
            const auto end = consumer.fetch();
            assert(end.status == mq::Status::Ok && end.records.empty());
            assert(end.next_offset == expected[partition].size());
        }
    }
}

int main()
{
    TestDirectory temp;
    mq::BrokerServer server(temp.path, 0, producer_count, producer_count);
    const auto port = server.port();
    std::jthread reactor([&server](std::stop_token stop) {
        const auto drained = server.run(stop);
        assert(drained);
    });

    mq::TcpClient admin(port);
    const auto request = mq::encodeRequest({mq::Operation::CreateTopic, 1, "orders", partition_count});
    const auto created = mq::decodeResponse(admin.request(request));
    assert(created.status == mq::Status::Ok && created.partition_count == partition_count);

    Receipts receipts;
    publishConcurrently(port, receipts);
    verifyRecords(port, receipts);
}
