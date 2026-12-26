#include "TestSupport.hpp"
#include "clients/Consumer.hpp"
#include "clients/Producer.hpp"
#include "protocol/ProtocolCodec.hpp"

#include <cstdio>
#include <csignal>
#include <string_view>
#include <sys/wait.h>

namespace
{
    // Run the actual executable and read the ephemeral port from its startup line.
    void withBroker(const char *executable, const char *mode, const fs::path &data, auto run)
    {
        int output[2];
        const auto result = ::pipe(output);
        assert(result == 0);
        const auto pid = ::fork();
        assert(pid >= 0);
        if (pid == 0)
        {
            ::close(output[0]);
            if (::dup2(output[1], STDOUT_FILENO) == -1)
                ::_exit(1);
            ::close(output[1]);
            ::execl(executable, executable, mode, data.c_str(), nullptr);
            ::_exit(1);
        }

        ::close(output[1]);
        auto *stream = ::fdopen(output[0], "r");
        assert(stream);
        unsigned port{};
        const auto fields = std::fscanf(stream, "Listening on 127.0.0.1:%u", &port);
        std::fclose(stream);
        assert(fields == 1 && port > 0 && port <= 65535);

        run(static_cast<std::uint16_t>(port), pid);

        int status{};
        const auto waited = ::waitpid(pid, &status, 0);
        assert(waited == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }

    void session(const char *executable, const fs::path &data, auto run)
    {
        withBroker(executable, "--serve-once", data, [&](std::uint16_t port, pid_t) {
            mq::TcpClient client(port);
            run(client);
        });
    }

    void testConcurrentServer(const char *executable, const fs::path &data)
    {
        const mq::Message message{"order-7", "paid"};
        withBroker(executable, "--serve", data, [&](std::uint16_t port, pid_t pid) {
            mq::TcpClient writer(port);
            const auto create = mq::encodeRequest({mq::Operation::CreateTopic, 1, "orders", 1});
            const auto created = mq::decodeResponse(writer.request(create));
            assert(created.status == mq::Status::Ok);

            mq::Producer producer(writer);
            const auto ack = producer.publish("orders", 0, message);
            assert(ack.status == mq::Status::Ok && ack.offset == 0);

            // Keep the writer connected while a second socket fetches the record.
            mq::TcpClient reader(port);
            mq::Consumer consumer(reader, "audit", "orders", 0);
            const auto result = consumer.fetch();
            assert(result.status == mq::Status::Ok && result.records.size() == 1);
            assert(result.records.front().message.payload == message.payload);
            const auto sent = ::kill(pid, SIGINT);
            assert(sent == 0);
        });

        withBroker(executable, "--serve", data, [&](std::uint16_t port, pid_t pid) {
            mq::TcpClient reader(port);
            mq::Consumer replay(reader, "replay", "orders", 0);
            const auto result = replay.fetch();
            assert(result.status == mq::Status::Ok && result.records.size() == 1);
            const auto &record = result.records.front();
            assert(record.offset == 0 && record.message.key == message.key);
            assert(record.message.payload == message.payload);
            const auto sent = ::kill(pid, SIGTERM);
            assert(sent == 0);
        });
    }
}

int main(int argc, char **argv)
{
    using namespace std::string_literals;
    using mq::Operation;
    using mq::Status;
    TestDirectory temp;
    if (argc == 3 && std::string_view(argv[2]) == "--serve")
    {
        testConcurrentServer(argv[1], temp.path);
        return 0;
    }
    assert(argc == 2);
    const mq::PublishLimits publish_limits{1024, 2, 128};
    const mq::Message message{"k", "a\0b"s};

    session(argv[1], temp.path, [&](mq::TcpClient &client) {
        const auto create = mq::encodeRequest({Operation::CreateTopic, 1, "orders", 2});
        const auto malformed = mq::decodeResponse(client.request(create.substr(0, 6)));
        assert(malformed.request_id == 1 && malformed.status == Status::InvalidRequest);
        const auto excessive = mq::encodeRequest({Operation::CreateTopic, 2, "orders", UINT32_MAX});
        const auto rejected = mq::decodeResponse(client.request(excessive));
        assert(rejected.status == Status::InvalidRequest);
        const auto created = mq::decodeResponse(client.request(create));
        assert(created.status == Status::Ok && created.partition_count == 2);
        const auto duplicate = mq::decodeResponse(client.request(create));
        assert(duplicate.status == Status::TopicExists);

        auto publish = [&](const mq::PublishRequest &request) {
            const auto body = mq::encodePublishRequest(request, publish_limits);
            return mq::decodePublishResponse(client.request(body));
        };
        mq::Producer producer(client);
        const auto unknown = producer.publish("missing", 0, message);
        assert(unknown.status == Status::UnknownTopic && !unknown.offset);
        const auto invalid = producer.publish("orders", 2, message);
        assert(invalid.status == Status::UnknownPartition && !invalid.offset);
        const auto batch = publish({5, "orders", 1, {message, message}});
        assert(batch.status == Status::InvalidRequest);
        // Fits the publish frame but would exceed the 1 MiB fetch response by one byte.
        constexpr std::uint32_t cap = 1024 * 1024;
        const auto large = mq::encodePublishRequest(
            {9, "orders", 1, {{"", std::string(cap - 43, 'x')}}}, {cap, 1, cap});
        const auto too_large = mq::decodePublishResponse(client.request(large));
        assert(too_large.status == Status::InvalidRequest);
        const auto ack = producer.publish("orders", 1, message);
        assert(ack.status == Status::Ok && ack.offset == 0);
        const auto other = producer.publish("orders", 0, message);
        const auto next = producer.publish("orders", 0, message);
        assert(other.offset == 0 && next.offset == 1);
        const auto routed = producer.publish("orders", {"a", "before restart"});
        assert(routed.partition_id == 0 && routed.offset == 2);
    });

    session(argv[1], temp.path, [&](mq::TcpClient &client) {
        const auto query = mq::encodeRequest({Operation::GetMetadata, 7, "orders", {}});
        const auto metadata = mq::decodeResponse(client.request(query));
        assert(metadata.request_id == 7 && metadata.partition_count == 2);
        mq::Consumer consumer(client, "g", "orders", 1);
        const auto small = consumer.fetch({1, 24});
        assert(small.status == Status::InvalidRequest && consumer.nextOffset() == 0);
        const auto record = consumer.fetch();
        assert(record.next_offset == 1 && record.records.size() == 1);
        assert(record.records.front().message.payload == message.payload);
        const auto end = consumer.fetch();
        assert(end.records.empty() && end.next_offset == 1);

        mq::Consumer replay(client, "other", "orders", 1);
        const auto again = replay.fetch();
        assert(again.records.size() == 1 && again.records.front().offset == 0);
        mq::Consumer other(client, "g", "orders", 0, 1);
        const auto next = other.fetch();
        assert(next.records.size() == 1 && next.records.front().offset == 1);
        assert(other.nextOffset() == 2 && consumer.nextOffset() == 1);

        mq::Producer fresh(client);
        const auto routed = fresh.publish("orders", {"a", "after restart"});
        assert(routed.partition_id == 0 && routed.offset == 3);
        const auto before = other.fetch();
        const auto after = other.fetch();
        assert(before.records.size() == 1 && before.records.front().message.payload == "before restart");
        assert(after.records.size() == 1 && after.records.front().message.payload == "after restart");

        mq::Consumer ahead(client, "g", "orders", 1, 2);
        const auto beyond = ahead.fetch();
        assert(beyond.status == Status::OffsetOutOfRange && ahead.nextOffset() == 2);
    });
}
