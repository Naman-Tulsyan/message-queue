#include "TestSupport.hpp"
#include "clients/Consumer.hpp"
#include "clients/Producer.hpp"
#include "protocol/ProtocolCodec.hpp"

#include <cstdio>
#include <csignal>
#include <string_view>
#include <sys/wait.h>
#include <vector>

namespace
{
    // Run the actual executable and read the ephemeral port from its startup line.
    void withBroker(const char *executable, const char *mode, const fs::path &data, auto run,
                    int expected_signal = 0)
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
        assert(waited == pid);
        if (expected_signal)
            assert(WIFSIGNALED(status) && WTERMSIG(status) == expected_signal);
        else
            assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }

    void session(const char *executable, const fs::path &data, auto run)
    {
        withBroker(executable, "--serve-once", data, [&](std::uint16_t port, pid_t) {
            mq::TcpClient client(port);
            run(client);
        });
    }

    mq::GroupResponse groupRequest(mq::TcpClient &client, const mq::GroupRequest &request)
    {
        const auto reply = client.request(mq::encodeGroupRequest(request));
        const auto result = mq::decodeGroupResponse(reply);
        assert(result.operation == request.operation && result.request_id == request.request_id);
        return result;
    }

    void testCrashRecovery(const char *executable, const fs::path &data)
    {
        using mq::Status;
        const std::vector<mq::Message> messages{
            {"a", "created"}, {"a", "paid"}, {"b", "created"}, {"b", "paid"}};

        auto checkRecords = [&](const mq::FetchResponse &batch, std::size_t first, std::size_t end) {
            assert(batch.status == Status::Ok && batch.next_offset == end);
            assert(batch.records.size() == end - first);
            for (auto i = first; i < end; ++i)
            {
                const auto &record = batch.records[i - first];
                assert(record.offset == i && record.message.key == messages[i].key);
                assert(record.message.payload == messages[i].payload);
            }
        };

        withBroker(executable, "--serve", data, [&](std::uint16_t port, pid_t pid) {
            mq::TcpClient writer(port);
            const auto create = mq::encodeRequest({mq::Operation::CreateTopic, 1, "orders", 1});
            const auto created = mq::decodeResponse(writer.request(create));
            assert(created.status == Status::Ok);
            mq::Producer producer(writer);
            const auto first = producer.publishBatch("orders", 0, {messages[0], messages[1]});
            assert(first.status == Status::Ok && first.offsets->first == 0 && first.offsets->last == 1);

            mq::TcpClient reader(port);
            mq::Consumer consumer(reader, "analytics", "orders", 0);
            const auto claim = consumer.claim();
            assert(claim.next_offset == 0);
            const auto processed = consumer.fetch();
            checkRecords(processed, 0, 1);
            const auto saved = consumer.commit();
            assert(saved.status == Status::Ok && saved.next_offset == 1);
            const auto uncommitted = consumer.fetch();
            checkRecords(uncommitted, 1, 2);

            // Leave both sockets open and interrupt the broker at the publish ACK.
            const auto last = producer.publishBatch("orders", 0, {messages[2], messages[3]});
            assert(last.status == Status::Ok && last.offsets->first == 2 && last.offsets->last == 3);
            const auto sent = ::kill(pid, SIGKILL);
            assert(sent == 0);
        }, SIGKILL);

        withBroker(executable, "--serve", data, [&](std::uint16_t port, pid_t pid) {
            mq::TcpClient reader(port);
            mq::Consumer audit(reader, "audit", "orders", 0);
            const auto start = audit.claim();
            assert(start.next_offset == 0);
            const auto all = audit.fetch({8, 1024});
            checkRecords(all, 0, 4);

            mq::Consumer resumed(reader, "analytics", "orders", 0);
            const auto claim = resumed.claim();
            assert(claim.next_offset == 1);
            const auto replay = resumed.fetch({8, 1024});
            checkRecords(replay, 1, 4);
            const auto saved = resumed.commit();
            assert(saved.status == Status::Ok && saved.next_offset == 4);
            const auto sent = ::kill(pid, SIGKILL);
            assert(sent == 0);
        }, SIGKILL);

        withBroker(executable, "--serve", data, [&](std::uint16_t port, pid_t pid) {
            mq::TcpClient client(port);
            mq::Consumer resumed(client, "analytics", "orders", 0);
            const auto claim = resumed.claim();
            assert(claim.next_offset == 4);
            const auto end = resumed.fetch();
            checkRecords(end, 4, 4);

            mq::Producer producer(client);
            const auto next = producer.publish("orders", 0, {"b", "shipped"});
            assert(next.status == Status::Ok && next.offset == 4);
            const auto appended = resumed.fetch();
            assert(appended.status == Status::Ok && appended.records.size() == 1);
            assert(appended.records.front().offset == 4 && appended.records.front().message.payload == "shipped");
            const auto sent = ::kill(pid, SIGTERM);
            assert(sent == 0);
        });
    }

    void testConcurrentServer(const char *executable, const fs::path &data)
    {
        using mq::Operation;
        using mq::Status;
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
            mq::Consumer competitor(writer, "audit", "orders", 0);
            const auto start = consumer.claim();
            assert(start.status == Status::Ok && start.next_offset == 0);
            // Reuse identical request IDs and bytes on a different connection.
            const auto conflict = competitor.claim();
            const auto blocked = competitor.fetch();
            assert(blocked.status == Status::NotOwner && competitor.nextOffset() == 0);
            const auto denied = competitor.commit();
            const auto unauthorized = competitor.release();
            assert(conflict.status == Status::ClaimConflict && !conflict.next_offset);
            assert(denied.status == Status::NotOwner && unauthorized.status == Status::NotOwner);

            const auto result = consumer.fetch();
            assert(result.status == mq::Status::Ok && result.records.size() == 1);
            assert(result.records.front().message.payload == message.payload);
            const auto saved = consumer.commit();
            assert(saved.status == Status::Ok && saved.next_offset == 1);
            const auto released = consumer.release();
            assert(released.status == Status::Ok && !released.next_offset);
            const auto replacement = competitor.claim();
            assert(replacement.status == Status::Ok && replacement.next_offset == 1);
            assert(competitor.nextOffset() == 1);
            const auto stale_fetch = consumer.fetch();
            assert(stale_fetch.status == Status::NotOwner && consumer.nextOffset() == 1);
            const auto stale = consumer.commit();
            assert(stale.status == Status::NotOwner);
            const auto sent = ::kill(pid, SIGINT);
            assert(sent == 0);
        });

        withBroker(executable, "--serve", data, [&](std::uint16_t port, pid_t pid) {
            mq::TcpClient reader(port);
            mq::Consumer resumed(reader, "audit", "orders", 0);
            const auto resume = resumed.claim();
            assert(resume.status == Status::Ok && resume.next_offset == 1);
            mq::Consumer replay(reader, "replay", "orders", 0);
            const auto replay_claim = replay.claim();
            assert(replay_claim.status == mq::Status::Ok);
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
    if (argc == 3 && std::string_view(argv[2]) == "--crash-recovery")
    {
        testCrashRecovery(argv[1], temp.path);
        return 0;
    }
    assert(argc == 2);
    const mq::PublishLimits publish_limits{8192, 257, 128};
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

        const auto missing = groupRequest(client, {Operation::Claim, 10, "g", "missing", 0, {}});
        const auto bad_partition = groupRequest(client, {Operation::Release, 11, "g", "orders", 2, {}});
        assert(missing.status == Status::UnknownTopic && bad_partition.status == Status::UnknownPartition);
        const auto claim = groupRequest(client, {Operation::Claim, 12, "g", "orders", 0, {}});
        assert(claim.status == Status::Ok && claim.next_offset == 0);
        const auto beyond = groupRequest(client, {Operation::CommitOffset, 13, "g", "orders", 0, 1});
        assert(beyond.status == Status::OffsetOutOfRange);
        auto truncated = mq::encodeGroupRequest({Operation::CommitOffset, 14, "g", "orders", 0, 0});
        truncated.pop_back();
        const auto bad_commit = mq::decodeGroupResponse(client.request(truncated));
        assert(bad_commit.status == Status::InvalidRequest);

        auto publish = [&](const mq::PublishRequest &request) {
            const auto body = mq::encodePublishRequest(request, publish_limits);
            return mq::decodePublishResponse(client.request(body));
        };
        mq::Producer producer(client);
        const auto unknown = producer.publish("missing", 0, message);
        assert(unknown.status == Status::UnknownTopic && !unknown.offset);
        const auto invalid = producer.publish("orders", 2, message);
        assert(invalid.status == Status::UnknownPartition && !invalid.offset);
        const auto batch = publish({5, "orders", 1, std::vector<mq::Message>(257, message)});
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
        const auto pair = producer.publishBatch("orders", 0, {message, {"", "last"}});
        assert(pair.status == Status::Ok && pair.offsets->first == 3 && pair.offsets->last == 4);
        const auto saved = groupRequest(client, {Operation::CommitOffset, 15, "g", "orders", 0, 1});
        assert(saved.status == Status::Ok && saved.next_offset == 1);
        const auto backwards = groupRequest(client, {Operation::CommitOffset, 16, "g", "orders", 0, 0});
        assert(backwards.status == Status::InvalidRequest);
    });

    session(argv[1], temp.path, [&](mq::TcpClient &client) {
        const auto query = mq::encodeRequest({Operation::GetMetadata, 7, "orders", {}});
        const auto metadata = mq::decodeResponse(client.request(query));
        assert(metadata.request_id == 7 && metadata.partition_count == 2);
        const auto resume = groupRequest(client, {Operation::Claim, 17, "g", "orders", 0, {}});
        assert(resume.status == Status::Ok && resume.next_offset == 1);
        mq::Consumer consumer(client, "g", "orders", 1);
        const auto consumer_claim = consumer.claim();
        assert(consumer_claim.status == mq::Status::Ok);
        const auto small = consumer.fetch({1, 24});
        assert(small.status == Status::InvalidRequest && consumer.nextOffset() == 0);
        const auto record = consumer.fetch();
        assert(record.next_offset == 1 && record.records.size() == 1);
        assert(record.records.front().message.payload == message.payload);
        const auto end = consumer.fetch();
        assert(end.records.empty() && end.next_offset == 1);

        mq::Consumer replay(client, "other", "orders", 1);
        const auto replay_claim = replay.claim();
        assert(replay_claim.status == mq::Status::Ok);
        const auto again = replay.fetch();
        assert(again.records.size() == 1 && again.records.front().offset == 0);
        mq::Consumer other(client, "g", "orders", 0);
        const auto restored = other.claim();
        assert(restored.status == Status::Ok && other.nextOffset() == 1);
        const auto next = other.fetch();
        assert(next.records.size() == 1 && next.records.front().offset == 1);
        assert(other.nextOffset() == 2 && consumer.nextOffset() == 1);

        mq::Producer fresh(client);
        const auto routed = fresh.publish("orders", {"a", "after restart"});
        assert(routed.partition_id == 0 && routed.offset == 5);
        const auto before = other.fetch();
        const auto middle = other.fetch();
        const auto last = other.fetch();
        assert(middle.records.size() == 1 && middle.records.front().message.payload == message.payload);
        assert(last.records.size() == 1 && last.records.front().message.payload == "last");
        const auto after = other.fetch();
        assert(before.records.size() == 1 && before.records.front().message.payload == "before restart");
        assert(after.records.size() == 1 && after.records.front().message.payload == "after restart");

        const auto full = fresh.publishBatch("orders", 0, std::vector<mq::Message>(256, message));
        assert(full.status == Status::Ok && full.offsets->first == 6 && full.offsets->last == 261);

        const auto extra = fresh.publish("orders", 0, {"", "tail"});
        assert(extra.offset == 262);
        const auto capped = other.fetch({UINT32_MAX, 8192});
        assert(capped.status == Status::Ok && capped.records.size() == 256 && other.nextOffset() == 262);
        const auto tail = other.fetch({8, 128});
        assert(tail.records.size() == 1 && tail.records.front().message.payload == "tail");
        const auto end_batch = other.fetch({8, 1});
        assert(end_batch.status == Status::Ok && end_batch.records.empty() && other.nextOffset() == 263);

        // The first two records use 28 bytes each. The third needs 39.
        mq::Consumer batched(client, "batched", "orders", 0);
        const auto start = batched.claim();
        assert(start.next_offset == 0);
        const auto small_batch = batched.fetch({4, 27});
        assert(small_batch.status == Status::InvalidRequest && batched.nextOffset() == 0);
        const auto pair = batched.fetch({4, 56});
        assert(pair.records.size() == 2 && pair.next_offset == 2);
        const auto saved = batched.commit();
        assert(saved.status == Status::Ok && saved.next_offset == 2);
        const auto limited = batched.fetch({2, 1024});
        assert(limited.records.size() == 2 && limited.records[0].message.payload == "before restart");
        assert(limited.records[1].message.payload == message.payload && batched.nextOffset() == 4);
        const auto reset = batched.claim();
        assert(reset.next_offset == 2);
        const auto replay_batch = batched.fetch({4, 66});
        assert(replay_batch.records.size() == 1 && replay_batch.next_offset == 3);

        const mq::FetchLimits limits{1, 128};
        const auto ahead = mq::encodeFetchRequest({20, "g", "orders", 1, 2, limits}, limits);
        const auto beyond = mq::decodeFetchResponse(client.request(ahead), limits);
        assert(beyond.status == Status::OffsetOutOfRange);
    });
}
