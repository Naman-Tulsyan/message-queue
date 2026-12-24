#include "TestSupport.hpp"
#include "protocol/ProtocolCodec.hpp"

#include <cstdio>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/wait.h>

namespace
{
    // Run the actual executable and read the ephemeral port from its startup line.
    void session(const char *executable, const fs::path &data, auto run)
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
            ::execl(executable, executable, "--serve-once", data.c_str(), nullptr);
            ::_exit(1);
        }

        ::close(output[1]);
        auto *stream = ::fdopen(output[0], "r");
        assert(stream);
        unsigned port{};
        const auto fields = std::fscanf(stream, "Listening on 127.0.0.1:%u", &port);
        std::fclose(stream);
        assert(fields == 1 && port > 0 && port <= 65535);

        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(port);
        const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
        assert(fd >= 0);
        const auto connected = ::connect(fd, reinterpret_cast<sockaddr *>(&address), sizeof(address));
        assert(connected == 0);
        run(fd);
        ::close(fd);

        int status{};
        const auto waited = ::waitpid(pid, &status, 0);
        assert(waited == pid && WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }

    std::string roundTrip(int fd, const std::string &body)
    {
        const auto size = htonl(static_cast<std::uint32_t>(body.size()));
        const std::string frame = std::string(reinterpret_cast<const char *>(&size), 4) + body;
        std::size_t done = 0;
        while (done < frame.size())
        {
            const auto sent = ::send(fd, frame.data() + done, frame.size() - done, 0);
            assert(sent > 0);
            done += sent;
        }
        std::uint32_t length{};
        const auto prefix = ::recv(fd, &length, 4, MSG_WAITALL);
        assert(prefix == 4 && ntohl(length) <= 1024);
        std::string reply(ntohl(length), '\0');
        const auto received = ::recv(fd, reply.data(), reply.size(), MSG_WAITALL);
        assert(received == static_cast<ssize_t>(reply.size()));
        return reply;
    }
}

int main(int argc, char **argv)
{
    using namespace std::string_literals;
    using mq::Operation;
    using mq::Status;
    assert(argc == 2);
    TestDirectory temp;
    const mq::PublishLimits publish_limits{1024, 2, 128};
    const mq::FetchLimits fetch_limits{10, 512};
    const mq::Message message{"k", "a\0b"s};

    session(argv[1], temp.path, [&](int fd) {
        const auto create = mq::encodeRequest({Operation::CreateTopic, 1, "orders", 2});
        const auto malformed = mq::decodeResponse(roundTrip(fd, create.substr(0, 6)));
        assert(malformed.request_id == 1 && malformed.status == Status::InvalidRequest);
        const auto excessive = mq::encodeRequest({Operation::CreateTopic, 2, "orders", UINT32_MAX});
        const auto rejected = mq::decodeResponse(roundTrip(fd, excessive));
        assert(rejected.status == Status::InvalidRequest);
        const auto created = mq::decodeResponse(roundTrip(fd, create));
        assert(created.status == Status::Ok && created.partition_count == 2);
        const auto duplicate = mq::decodeResponse(roundTrip(fd, create));
        assert(duplicate.status == Status::TopicExists);

        auto publish = [&](const mq::PublishRequest &request) {
            const auto body = mq::encodePublishRequest(request, publish_limits);
            return mq::decodePublishResponse(roundTrip(fd, body));
        };
        const auto unknown = publish({3, "missing", 0, {message}});
        assert(unknown.status == Status::UnknownTopic);
        const auto invalid = publish({4, "orders", 2, {message}});
        assert(invalid.status == Status::UnknownPartition);
        const auto batch = publish({5, "orders", 1, {message, message}});
        assert(batch.status == Status::InvalidRequest);
        // Fits the publish frame but would exceed the 1 MiB fetch response by one byte.
        constexpr std::uint32_t cap = 1024 * 1024;
        const auto large = mq::encodePublishRequest(
            {9, "orders", 1, {{"", std::string(cap - 43, 'x')}}}, {cap, 1, cap});
        const auto too_large = mq::decodePublishResponse(roundTrip(fd, large));
        assert(too_large.status == Status::InvalidRequest);
        const auto ack = publish({6, "orders", 1, {message}});
        assert(ack.status == Status::Ok && ack.request_id == 6);
        assert(ack.offsets && ack.offsets->first == 0 && ack.offsets->last == 0);
    });

    session(argv[1], temp.path, [&](int fd) {
        const auto query = mq::encodeRequest({Operation::GetMetadata, 7, "orders", {}});
        const auto metadata = mq::decodeResponse(roundTrip(fd, query));
        assert(metadata.request_id == 7 && metadata.partition_count == 2);
        auto fetch = [&](std::uint64_t offset, mq::FetchLimits limits) {
            const auto body = mq::encodeFetchRequest({8, "g", "orders", 1, offset, limits}, fetch_limits);
            return mq::decodeFetchResponse(roundTrip(fd, body), limits);
        };
        const auto small = fetch(0, {1, 24});
        assert(small.status == Status::InvalidRequest);
        const auto record = fetch(0, fetch_limits);
        assert(record.request_id == 8 && record.next_offset == 1 && record.records.size() == 1);
        assert(record.records.front().message.payload == message.payload);
        const auto end = fetch(1, fetch_limits);
        assert(end.records.empty() && end.next_offset == 1);
        const auto beyond = fetch(2, fetch_limits);
        assert(beyond.status == Status::OffsetOutOfRange);
    });
}
