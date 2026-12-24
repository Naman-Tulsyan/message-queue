#include "TestSupport.hpp"
#include "clients/Producer.hpp"
#include "network/FrameIO.hpp"

#include <thread>

int main()
{
    using namespace std::string_literals;
    using mq::Status;
    constexpr std::uint32_t limit = 128;
    mq::TcpServer server;
    mq::TcpClient client(server.port(), limit);
    mq::Producer producer(client);

    std::thread peer([&] {
        auto connection = server.accept();
        std::uint32_t id = 1;
        auto lookup = [&](std::string_view topic, std::optional<std::uint32_t> count) {
            const auto body = mq::receiveFrame(connection, limit);
            assert(body);
            const auto query = mq::decodeRequest(*body);
            assert(query.operation == mq::Operation::GetMetadata && query.topic == topic);
            assert(query.request_id == id);
            const auto status = count ? Status::Ok : Status::UnknownTopic;
            mq::sendFrame(connection, mq::encodeResponse({query.operation, id, status, count}), limit);
            ++id;
        };
        auto publish = [&](std::string_view topic, std::uint32_t partition, Status status = Status::Ok) {
            const auto body = mq::receiveFrame(connection, limit);
            assert(body);
            const auto request = mq::decodePublishRequest(*body, {limit, 1, limit});
            assert(request.topic == topic && request.request_id == id);
            assert(request.partition_id == partition);
            mq::PublishResponse reply{id, status, {}};
            if (status == Status::Ok)
                reply.offsets = mq::OffsetRange{0, 0};
            mq::sendFrame(connection, mq::encodePublishResponse(reply), limit);
            ++id;
        };

        lookup("orders", {});
        lookup("orders", 7);
        publish("orders", 5); // "hello"
        publish("orders", 5);
        publish("orders", 2); // Empty key
        publish("orders", 1); // Explicit override
        lookup("events", 11);
        publish("events", 4, Status::UnknownPartition);
        lookup("events", 11);
        publish("events", 4); // Key bytes 6b 00 ff
        lookup("orders", 7);
        publish("orders", 5);
    });

    const auto missing = producer.publish("orders", {"hello", "first"});
    assert(missing.status == Status::UnknownTopic && !missing.partition_id && !missing.offset);
    for (const auto &payload : {"second", "third"})
    {
        const auto result = producer.publish("orders", {"hello", payload});
        assert(result.status == Status::Ok && result.partition_id == 5 && result.offset == 0);
    }
    const auto empty = producer.publish("orders", {"", "empty"});
    assert(empty.partition_id == 2);
    const auto manual = producer.publish("orders", 1, {"hello", "manual"});
    assert(manual.partition_id == 1);
    const mq::Message binary{"k\0\xff"s, "data"};
    const auto stale = producer.publish("events", binary);
    assert(stale.status == Status::UnknownPartition && !stale.partition_id && !stale.offset);
    const auto refreshed = producer.publish("events", binary);
    assert(refreshed.partition_id == 4);
    const auto original = producer.publish("orders", {"hello", "last"});
    assert(original.partition_id == 5);
    peer.join();
}
