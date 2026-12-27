#include "Stats.hpp"
#include "clients/Consumer.hpp"
#include "clients/Producer.hpp"
#include "network/BrokerServer.hpp"

#include <chrono>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <thread>

namespace
{
    using Clock = std::chrono::steady_clock;
    constexpr std::size_t payload_bytes = 256;
    constexpr std::size_t warmup = 10;
    constexpr std::size_t samples = 200;

    void measure(std::string_view name, auto operation, std::size_t batch_size = 1,
                 std::size_t warmup_requests = warmup, std::size_t requests = samples)
    {
        for (std::size_t i = 0; i < warmup_requests; ++i)
            operation(i);

        std::vector<double> latency_ms;
        latency_ms.reserve(requests);
        const auto start = Clock::now();
        for (std::size_t i = 0; i < requests; ++i)
        {
            const auto before = Clock::now();
            operation(warmup_requests + i);
            latency_ms.push_back(std::chrono::duration<double, std::milli>(Clock::now() - before).count());
        }
        const double seconds = std::chrono::duration<double>(Clock::now() - start).count();
        const auto stats = mq::bench::summarize(std::move(latency_ms), seconds, payload_bytes, batch_size);
        std::cout << name << " seconds=" << seconds << " msg/s=" << stats.messages_per_second
                  << " payload_MB/s=" << stats.payload_mb_per_second
                  << " p50_ms=" << stats.p50_ms << " p95_ms=" << stats.p95_ms
                  << " p99_ms=" << stats.p99_ms << std::endl;
    }

    void comparePublish(std::uint16_t port)
    {
        mq::TcpClient writer(port);
        writer.enableNoDelay();
        mq::Producer producer(writer);
        std::cout << std::fixed << std::setprecision(6)
                  << "tcp_nodelay=on producers=1 consumers=0 partitions=1 ack=fsync payload_bytes="
                  << payload_bytes << " warmup_messages=640 measured_messages=12800" << std::endl;
        for (const std::uint32_t count : {1u, 16u, 64u})
        {
            const auto topic = "batch-" + std::to_string(count);
            const auto request = mq::encodeRequest({mq::Operation::CreateTopic, count, topic, 1});
            const auto created = mq::decodeResponse(writer.request(request));
            if (created.status != mq::Status::Ok)
                throw std::runtime_error("Topic creation failed");

            const std::vector<mq::Message> messages(count, {"", std::string(payload_bytes, 'x')});
            measure("publish batch=" + std::to_string(count), [&](std::size_t index) {
                const auto ack = producer.publishBatch(topic, 0, messages);
                const auto first = index * count;
                if (ack.status != mq::Status::Ok || ack.offsets->first != first ||
                    ack.offsets->last != first + count - 1)
                    throw std::runtime_error("Unexpected batch acknowledgement");
            }, count, 640 / count, 12800 / count);
        }
    }

    void run(std::uint16_t port, bool tcp_no_delay)
    {
        mq::TcpClient writer(port);
        if (tcp_no_delay)
            writer.enableNoDelay();
        const auto request = mq::encodeRequest({mq::Operation::CreateTopic, 1, "baseline", 1});
        const auto created = mq::decodeResponse(writer.request(request));
        if (created.status != mq::Status::Ok)
            throw std::runtime_error("Topic creation failed");

        mq::Producer producer(writer);
        const mq::Message message{"", std::string(payload_bytes, 'x')};
        std::cout << std::fixed << std::setprecision(6)
                  << "tcp_nodelay=" << (tcp_no_delay ? "on" : "off") << " "
                  << "producers=1 consumers=1 partitions=1 batch=1 ack=fsync payload_bytes="
                  << payload_bytes << " warmup=" << warmup << " samples=" << samples << std::endl;
        measure("publish", [&](std::size_t offset) {
            const auto ack = producer.publish("baseline", 0, message);
            if (ack.status != mq::Status::Ok || ack.offset != offset)
                throw std::runtime_error("Unexpected publish acknowledgement");
        });

        mq::TcpClient reader(port);
        if (tcp_no_delay)
            reader.enableNoDelay();
        mq::Consumer consumer(reader, "bench", "baseline", 0);
        const auto claim = consumer.claim();
        if (claim.status != mq::Status::Ok || claim.next_offset != 0)
            throw std::runtime_error("Expected a fresh partition claim");
        measure("fetch", [&](std::size_t offset) {
            const auto batch = consumer.fetch();
            if (batch.status != mq::Status::Ok || batch.records.size() != 1 ||
                batch.records.front().offset != offset || batch.records.front().message.payload != message.payload)
                throw std::runtime_error("Unexpected fetch result");
        });
        const auto end = consumer.fetch();
        if (end.status != mq::Status::Ok || !end.records.empty())
            throw std::runtime_error("Expected end of partition");
    }
}

int main(int argc, char **argv)
{
    try
    {
        const bool compare = argc == 3 && std::string_view(argv[2]) == "--compare-publish";
        const bool tcp_no_delay = compare || (argc == 3 && std::string_view(argv[2]) == "--tcp-nodelay");
        if ((argc != 2 && !tcp_no_delay) || !std::filesystem::create_directory(argv[1]))
            throw std::invalid_argument("Usage: single_message_benchmark NEW_DATA_DIRECTORY "
                                        "[--tcp-nodelay | --compare-publish]");

        mq::BrokerServer server(argv[1], 0, 4, 64, tcp_no_delay);
        const auto port = server.port();
        bool drained = false;
        std::jthread reactor([&](std::stop_token stop) { drained = server.run(stop); });
        if (compare)
            comparePublish(port);
        else
            run(port, tcp_no_delay);
        reactor.request_stop();
        reactor.join();
        if (!drained)
            throw std::runtime_error("Broker drain timed out");
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
