#include "EndToEnd.hpp"
#include "clients/Consumer.hpp"
#include "clients/Producer.hpp"
#include "network/BrokerServer.hpp"

#include <array>
#include <chrono>
#include <future>
#include <thread>

namespace mq::bench
{
    namespace
    {
        using Clock = std::chrono::steady_clock;
        using Milliseconds = std::chrono::duration<double, std::milli>;

        struct Timing
        {
            Clock::time_point sent, acknowledged, received, committed;
        };
        using Timings = std::vector<Timing>;

        std::string payload(std::uint32_t partition, std::size_t offset)
        {
            auto value = std::to_string(partition) + "/" + std::to_string(offset);
            value.resize(payload_bytes, 'x');
            return value;
        }

        void publish(TcpClient &client, std::uint32_t partition, Timings &times)
        {
            Producer producer(client);
            for (std::size_t i = 0; i < times.size(); ++i)
            {
                const auto first = i * batch_size;
                std::vector<Message> messages;
                messages.reserve(batch_size);
                for (std::size_t j = 0; j < batch_size; ++j)
                    messages.push_back({"", payload(partition, first + j)});

                times[i].sent = Clock::now();
                const auto ack = producer.publishBatch("orders", partition, std::move(messages));
                times[i].acknowledged = Clock::now();
                if (ack.status != Status::Ok || ack.offsets->first != first ||
                    ack.offsets->last != first + batch_size - 1)
                    throw std::runtime_error("Unexpected publish acknowledgement");
            }
        }

        void consume(Consumer &consumer, std::uint32_t partition, Timings &times)
        {
            using namespace std::chrono_literals;
            for (std::size_t i = 0; i < times.size(); ++i)
            {
                const auto deadline = Clock::now() + 10s;
                auto batch = consumer.fetch({batch_size, 64 * 1024});
                while (batch.status == Status::Ok && batch.records.empty())
                {
                    if (Clock::now() >= deadline)
                        throw std::runtime_error("Timed out waiting for records");
                    std::this_thread::sleep_for(100us);
                    batch = consumer.fetch({batch_size, 64 * 1024});
                }
                times[i].received = Clock::now();
                if (batch.status != Status::Ok || batch.records.size() != batch_size)
                    throw std::runtime_error("Unexpected fetch batch");
                for (std::size_t j = 0; j < batch_size; ++j)
                {
                    const auto offset = i * batch_size + j;
                    const auto &record = batch.records[j];
                    if (record.offset != offset || record.message.payload != payload(partition, offset))
                        throw std::runtime_error("Unexpected record offset or payload");
                }
                const auto saved = consumer.commit();
                times[i].committed = Clock::now();
                if (saved.status != Status::Ok || saved.next_offset != (i + 1) * batch_size)
                    throw std::runtime_error("Unexpected commit acknowledgement");
            }
        }

        RunResult report(const std::array<Timings, partitions> &times, Clock::time_point start)
        {
            auto last_ack = start;
            auto last_commit = start;
            for (const auto &partition : times)
            {
                last_ack = std::max(last_ack, partition.back().acknowledged);
                last_commit = std::max(last_commit, partition.back().committed);
            }

            std::vector<double> delivery, commit;
            std::size_t lag = 0;
            for (const auto &partition : times)
            {
                for (const auto &batch : partition)
                {
                    delivery.push_back(Milliseconds(batch.received - batch.sent).count());
                    commit.push_back(Milliseconds(batch.committed - batch.sent).count());
                    if (batch.committed > last_ack)
                        lag += batch_size;
                }
            }
            const auto finish = std::max(last_ack, last_commit);
            const double seconds = std::chrono::duration<double>(finish - start).count();
            return {seconds, summarize(std::move(delivery), seconds, payload_bytes, batch_size),
                    summarize(std::move(commit), seconds, payload_bytes, batch_size),
                    lag, Milliseconds(finish - last_ack).count()};
        }
    }

    RunResult runEndToEnd(const std::filesystem::path &data, std::size_t batches_per_partition)
    {
        if (!batches_per_partition || !std::filesystem::create_directory(data))
            throw std::invalid_argument("Expected a new directory and a positive batch count");
        BrokerServer server(data, 0, 4, 64, true);
        const auto port = server.port();
        bool drained = false;
        std::jthread reactor([&](std::stop_token stop) { drained = server.run(stop); });

        TcpClient admin(port);
        const auto request = encodeRequest({Operation::CreateTopic, 1, "orders", partitions});
        const auto created = decodeResponse(admin.request(request));
        if (created.status != Status::Ok)
            throw std::runtime_error("Topic creation failed");

        std::array<Timings, partitions> times;
        std::vector<TcpClient> writers, readers;
        std::vector<Consumer> consumers;
        readers.reserve(partitions); // Consumers borrow these connections.
        for (std::uint32_t p = 0; p < partitions; ++p)
        {
            times[p].resize(batches_per_partition);
            writers.emplace_back(port).enableNoDelay();
            readers.emplace_back(port).enableNoDelay();
            auto &consumer = consumers.emplace_back(readers.back(), "analytics", "orders", p);
            const auto claim = consumer.claim();
            if (claim.status != Status::Ok || claim.next_offset != 0)
                throw std::runtime_error("Expected a fresh partition claim");
        }

        // Each pair writes separate fields in preallocated slots. Read them only after joining.
        std::vector<std::future<void>> tasks;
        const auto start = Clock::now();
        for (std::uint32_t p = 0; p < partitions; ++p)
            tasks.push_back(std::async(std::launch::async, [&, p] { consume(consumers[p], p, times[p]); }));
        for (std::uint32_t p = 0; p < partitions; ++p)
            tasks.push_back(std::async(std::launch::async, [&, p] { publish(writers[p], p, times[p]); }));
        for (auto &task : tasks)
            task.get();

        reactor.request_stop();
        reactor.join();
        if (!drained)
            throw std::runtime_error("Broker drain timed out");
        return report(times, start);
    }
}
