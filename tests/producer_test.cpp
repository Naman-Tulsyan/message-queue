#include "TestSupport.hpp"
#include "clients/Producer.hpp"
#include "network/FrameIO.hpp"

#include <thread>

int main()
{
    using namespace std::string_literals;
    constexpr std::uint32_t limit = 64;
    constexpr std::uint64_t offset = 0x100000001ULL;
    mq::TcpServer server;
    mq::TcpClient client(server.port(), limit);
    mq::Producer producer(client);

    std::thread peer([&] {
        auto connection = server.accept();
        for (std::uint32_t id = 1; id <= 4; ++id)
        {
            const auto body = mq::receiveFrame(connection, limit);
            assert(body);
            const auto request = mq::decodePublishRequest(*body, {limit, 2, limit});
            assert(request.request_id == id && request.topic == "orders");
            assert(request.partition_id == 2 && request.messages.size() == (id == 4 ? 2 : 1));
            assert(request.messages.front().key == "k\0"s);
            assert(request.messages.front().payload == "\xff\0"s);

            mq::PublishResponse reply{id, mq::Status::Ok, mq::OffsetRange{offset, offset}};
            if (id == 1)
                reply = {id, mq::Status::UnknownTopic, {}};
            if (id == 3)
                reply.offsets->last = offset + 1;
            mq::sendFrame(connection, mq::encodePublishResponse(reply), limit);
        }
    });

    const mq::Message message{"k\0"s, "\xff\0"s};
    expectError<std::length_error>([&] {
        (void)producer.publish("orders", 2, {"", std::string(limit, 'x')});
    });
    const auto missing = producer.publish("orders", 2, message);
    assert(missing.status == mq::Status::UnknownTopic && !missing.offset);
    const auto result = producer.publish("orders", 2, message);
    assert(result.status == mq::Status::Ok && result.offset == offset);
    expectError<std::runtime_error>([&] { (void)producer.publish("orders", 2, message); });
    expectError<std::invalid_argument>([&] { (void)producer.publishBatch("orders", 2, {}); });
    expectError<std::invalid_argument>([&] {
        (void)producer.publishBatch("orders", 2, std::vector<mq::Message>(257));
    });
    expectError<std::length_error>([&] {
        (void)producer.publishBatch("orders", 2, {{}, {"", std::string(25, 'x')}});
    });
    expectError<std::runtime_error>([&] { (void)producer.publishBatch("orders", 2, {message, message}); });
    peer.join();
}
