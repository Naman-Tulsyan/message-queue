#include "TestSupport.hpp"
#include "clients/Consumer.hpp"
#include "network/FrameIO.hpp"

#include <thread>

int main()
{
    using namespace std::string_literals;
    constexpr std::uint32_t limit = 128;
    constexpr std::uint64_t start = 0x100000001ULL;
    mq::TcpServer server;
    mq::TcpClient client(server.port(), limit);
    mq::Consumer consumer(client, "analytics", "orders", 2, start);

    std::thread peer([&] {
        auto connection = server.accept();
        auto exchange = [&](const mq::FetchResponse &reply, std::uint64_t expected_start) {
            const auto body = mq::receiveFrame(connection, limit);
            assert(body);
            const auto request = mq::decodeFetchRequest(*body, {2, 108});
            assert(request.request_id == reply.request_id);
            assert(request.group == "analytics" && request.topic == "orders");
            assert(request.partition_id == 2 && request.start_offset == expected_start);
            const auto encoded = mq::encodeFetchResponse(reply, request.limits);
            mq::sendFrame(connection, encoded, limit);
        };

        // Each reply is well-formed, but the first two disagree with the requested position.
        exchange({1, mq::Status::Ok, {}, start + 1}, start);
        exchange({2, mq::Status::Ok, {{start + 1, 5, {}}}, start + 2}, start);
        exchange({3, mq::Status::Ok, {{start, 6, {"k", "a\0b"s}}, {start + 1, 7, {}}}, start + 2}, start);
        exchange({4, mq::Status::Ok, {}, start + 2}, start + 2);
        exchange({5, mq::Status::Ok, {{start + 2, 8, {}}}, start + 3}, start + 2);
    });

    expectError<std::invalid_argument>([&] { (void)consumer.fetch({1, 109}); });
    expectError<std::runtime_error>([&] { (void)consumer.fetch(); });
    expectError<std::runtime_error>([&] { (void)consumer.fetch(); });
    assert(consumer.nextOffset() == start);

    const auto batch = consumer.fetch({2, 108});
    assert(batch.records.size() == 2 && batch.records.front().message.payload == "a\0b"s);
    assert(consumer.nextOffset() == start + 2);
    const auto empty = consumer.fetch();
    assert(empty.records.empty() && consumer.nextOffset() == start + 2);
    const auto later = consumer.fetch();
    assert(later.records.size() == 1 && consumer.nextOffset() == start + 3);
    peer.join();

    expectError<std::runtime_error>([&] { (void)consumer.fetch(); });
    assert(consumer.nextOffset() == start + 3);
}
