#include "TestSupport.hpp"
#include "clients/Consumer.hpp"
#include "clients/Producer.hpp"
#include "network/BrokerServer.hpp"

#include <chrono>
#include <netinet/in.h>
#include <sys/socket.h>
#include <system_error>
#include <thread>

using namespace std::string_literals;

namespace
{
    void testStopAfterDispatch()
    {
        TestDirectory temp;
        mq::BrokerServer server(temp.path, 0, 1, 1);
        const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        assert(fd >= 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(server.port());
        const auto connected = ::connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address));
        assert(connected == 0);
        server.runOnce(); // Accept the client.

        const auto body = mq::encodeRequest({mq::Operation::CreateTopic, 7, "orders", 2});
        const auto header = mq::encodeFrameHeader(body.size(), 1024);
        const auto frame = std::string(header.data(), header.size()) + body;
        const auto sent = ::send(fd, frame.data(), frame.size(), MSG_NOSIGNAL);
        assert(sent == static_cast<ssize_t>(frame.size()));
        server.runOnce(); // Submit the task. No reply has been processed yet.

        std::stop_source stop;
        stop.request_stop();
        const auto drained = server.run(stop.get_token());
        assert(drained);
        const auto reply = mq::encodeResponse({mq::Operation::CreateTopic, 7, mq::Status::Ok, 2});
        const auto prefix = mq::encodeFrameHeader(reply.size(), 1024);
        const auto expected = std::string(prefix.data(), prefix.size()) + reply;
        std::string received(expected.size(), '\0');
        const auto count = ::recv(fd, received.data(), received.size(), MSG_WAITALL);
        assert(count == static_cast<ssize_t>(expected.size()) && received == expected);
        const auto eof = ::recv(fd, received.data(), 1, 0);
        assert(eof == 0);
        ::close(fd);
    }

    void session(const fs::path &data, auto test)
    {
        mq::BrokerServer server(data, 0, 2, 4);
        const auto port = server.port();
        std::jthread reactor([&server](std::stop_token stop) {
            const auto drained = server.run(stop);
            assert(drained);
        });
        test(port);
        reactor.request_stop();
        reactor.join();
        expectError<std::system_error>([&] { mq::TcpClient refused(port); });
        expectError<std::logic_error>([&] { server.runOnce(0); });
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
    testStopAfterDispatch();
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

        const auto consumer_claim = consumer.claim();
        assert(consumer_claim.status == mq::Status::Ok);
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

    // Recover on the same running broker without an explicit RELEASE.
    session(temp.path, [&](std::uint16_t port) {
        mq::TcpClient standby(port);
        mq::Consumer replacement(standby, "analytics", "orders", 1);
        {
            mq::TcpClient reader(port);
            mq::Consumer owner(reader, "analytics", "orders", 1);
            const auto start = owner.claim();
            assert(start.status == mq::Status::Ok && start.next_offset == 0);
            expectRecord(owner, 0, first);
            const auto saved = owner.commit();
            assert(saved.status == mq::Status::Ok && saved.next_offset == 1);
            expectRecord(owner, 1, second); // Processed but never committed.
            const auto conflict = replacement.claim();
            assert(conflict.status == mq::Status::ClaimConflict);
        }

        // The standby socket may become readable before epoll reports the old EOF.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(2);
        auto resume = replacement.claim();
        while (resume.status == mq::Status::ClaimConflict && std::chrono::steady_clock::now() < deadline)
            resume = replacement.claim();
        assert(resume.status == mq::Status::Ok && resume.next_offset == 1);
        expectRecord(replacement, 1, second);
    });

    // Reopen the same logs through a fresh server and fresh TCP connections.
    session(temp.path, [&](std::uint16_t port) {
        mq::TcpClient reader(port);
        const auto query = mq::encodeRequest({mq::Operation::GetMetadata, 1, "orders", {}});
        const auto metadata = mq::decodeResponse(reader.request(query));
        assert(metadata.status == mq::Status::Ok && metadata.partition_count == 2);
        mq::Consumer replay(reader, "replay", "orders", 1);
        const auto replay_claim = replay.claim();
        assert(replay_claim.status == mq::Status::Ok);
        const auto batch = replay.fetch({8, 1024});
        assert(batch.status == mq::Status::Ok && batch.records.size() == 2 && replay.nextOffset() == 2);
        assert(batch.records[0].offset == 0 && batch.records[0].message.payload == first.payload);
        assert(batch.records[1].offset == 1 && batch.records[1].message.payload == second.payload);
        const auto end = replay.fetch();
        assert(end.status == mq::Status::Ok && end.records.empty() && end.next_offset == 2);
    });
}
