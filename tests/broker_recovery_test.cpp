#include "TestSupport.hpp"
#include "broker/Broker.hpp"
#include "storage/RecordCodec.hpp"

#include <fstream>
#include <thread>

int main()
{
    using namespace std::string_literals;
    TestDirectory temp;
    const auto data = temp.path / "data";
    const auto metadata = data / "topic-metadata.dat";
    {
        mq::Broker broker(data, 32);
        expectError<std::invalid_argument>([&] { broker.createTopic("failed", 0); });
        std::thread creator([&] { broker.createTopic("orders", 2); });
        broker.createTopic("payments", 1);
        creator.join();
        broker.createTopic("empty", 3);
        broker.publish("orders", 0, {"", "a"});
        broker.publish("orders", 1, {"k", "b\0c"s});
        broker.publish("payments", 0, {"", "paid"});
    }

    const auto valid_size = fs::file_size(metadata);
    {
        mq::Broker broker(data, 32);
        assert(broker.partitionCount("orders") == 2);
        assert(broker.partitionCount("payments") == 1);
        assert(broker.partitionCount("empty") == 3);
        expectError<std::out_of_range>([&] { broker.partitionCount("failed"); });
        expectError<std::invalid_argument>([&] { broker.createTopic("orders", 1); });
        const auto first = broker.fetch("orders", 0, 0);
        const auto binary = broker.fetch("orders", 1, 0);
        const auto paid = broker.fetch("payments", 0, 0);
        const auto empty = broker.fetch("empty", 2, 0);
        assert(first && first->message.payload == "a");
        assert(binary && binary->message.key == "k" && binary->message.payload == "b\0c"s);
        assert(paid && paid->message.payload == "paid");
        assert(!empty);
        const auto next = broker.publish("orders", 1, {"", "next"});
        assert(next == 1);
    }
    assert(fs::file_size(metadata) == valid_size);

    // Interrupt a fourth registration before the last byte reaches disk.
    const auto entry = mq::encodeRecord({3, 0, {"new", "1"}}, 293);
    {
        std::ofstream output(metadata, std::ios::binary | std::ios::app);
        output << entry.substr(0, entry.size() - 1);
        output.close();
        assert(output.good());
    }
    {
        mq::Broker broker(data, 32);
        assert(fs::file_size(metadata) == valid_size);
        expectError<std::out_of_range>([&] { broker.partitionCount("new"); });
        broker.createTopic("new", 1);
    }
    {
        mq::Broker broker(data, 32);
        assert(broker.partitionCount("new") == 1);
        const auto resumed = broker.fetch("orders", 1, 1);
        assert(resumed && resumed->message.payload == "next");
    }

    const auto log = data / "topics/orders/partition-1/00000000000000000000.log";
    fs::rename(log, data / "saved.log");
    expectError<std::runtime_error>([&] { mq::Broker broker(data, 32); });
    assert(!fs::exists(log));

    for (const auto &count : {"0", "1x", "4294967296"})
    {
        TestDirectory bad;
        {
            mq::AppendLog file(bad.path / "topic-metadata.dat", 293);
            file.append({0, 0, {"bad", count}});
        }
        expectError<std::runtime_error>([&] { mq::Broker broker(bad.path, 32); });
        assert(!fs::exists(bad.path / "topics"));
    }
}
