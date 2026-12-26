#include "TestSupport.hpp"
#include "clients/Consumer.hpp"
#include "clients/Producer.hpp"
#include "network/BrokerServer.hpp"

#include <thread>

using namespace std::string_literals;

namespace
{
    void session(const fs::path &data, auto test)
    {
        mq::BrokerServer server(data, 0, 2, 4);
        const auto port = server.port();
        // A finite wait lets the test join the Reactor even when all clients are idle.
        std::jthread reactor([&server](std::stop_token stop) {
            while (!stop.stop_requested())
                server.runOnce(20);
        });
        test(port);
    }

    void expectRecord(mq::Consumer &consumer, std::uint64_t offset, const mq::Message &message)
    {
        const auto result = consumer.fetch();
        assert(result.status == mq::Status::Ok && result.records.size() == 1);
        const auto &record = result.records.front();
        assert(record.offset == offset && record.message.key == message.key);
        assert(record.message.payload == message.payload);
        assert(consumer.nextOffset() == offset + 1);
    }
}

int main()
{
    TestDirectory temp;
    const mq::Message first{"order-1", "created\0paid"s};
    const mq::Message second{"order-2", "shipped"};

    session(temp.path, [&](std::uint16_t port) {
        mq::TcpClient writer(port);
        mq::TcpClient reader(port);
        mq::Producer producer(writer);
        mq::Consumer consumer(reader, "analytics", "orders", 1);

        const auto create = mq::encodeRequest({mq::Operation::CreateTopic, 1, "orders", 2});
        const auto created = mq::decodeResponse(writer.request(create));
        assert(created.status == mq::Status::Ok && created.partition_count == 2);

        const auto empty = consumer.fetch();
        assert(empty.status == mq::Status::Ok && empty.records.empty() && consumer.nextOffset() == 0);
        const auto invalid = producer.publish("orders", 2, first);
        assert(invalid.status == mq::Status::UnknownPartition && !invalid.offset);

        const auto ack = producer.publish("orders", 1, first);
        assert(ack.status == mq::Status::Ok && ack.offset == 0);
        expectRecord(consumer, 0, first);
        const auto next = producer.publish("orders", 1, second);
        assert(next.status == mq::Status::Ok && next.offset == 1);
        expectRecord(consumer, 1, second);
    });

    // Reopen the same logs through a fresh server and fresh TCP connections.
    session(temp.path, [&](std::uint16_t port) {
        mq::TcpClient reader(port);
        const auto query = mq::encodeRequest({mq::Operation::GetMetadata, 1, "orders", {}});
        const auto metadata = mq::decodeResponse(reader.request(query));
        assert(metadata.status == mq::Status::Ok && metadata.partition_count == 2);
        mq::Consumer replay(reader, "replay", "orders", 1);
        expectRecord(replay, 0, first);
        expectRecord(replay, 1, second);
        const auto end = replay.fetch();
        assert(end.status == mq::Status::Ok && end.records.empty() && end.next_offset == 2);
    });
}
