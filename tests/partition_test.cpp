#include "TestSupport.hpp"
#include "broker/Partition.hpp"

#include <chrono>
#include <thread>

std::uint64_t nowMs()
{
    using namespace std::chrono;
    return duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count();
}

int main()
{
    using namespace std::string_literals;
    TestDirectory temp;
    const auto path = temp.path / "orders-0.log";
    const mq::Message message{"a", "b\0c"s};
    std::uint64_t timestamp{};
    {
        mq::Partition orders(path, 32);
        const auto empty = orders.fetch(0);
        assert(!empty);
        expectError<std::out_of_range>([&] { orders.fetch(1); });

        const auto before = nowMs();
        const auto first = orders.publish(message);
        const auto after = nowMs();
        assert(first == 0);
        const auto record = orders.fetch(first);
        assert(record && record->offset == first);
        assert(record->message.key == message.key && record->message.payload == message.payload);
        timestamp = record->timestamp_ms;
        assert(before <= timestamp && timestamp <= after);

        expectError<std::length_error>([&] { orders.publish({"", "12345"}); });
        const auto end = orders.fetch(1);
        assert(!end);
        const auto second = orders.publish({});
        assert(second == 1);

        mq::Partition other(temp.path / "orders-1.log", 32);
        const auto independent = other.publish({"", "new"});
        assert(independent == 0);
        const auto own = other.fetch(0);
        const auto replay = orders.fetch(0);
        assert(own && own->message.payload == "new");
        assert(replay && replay->message.payload == message.payload);
    }

    mq::Partition reopened(path, 32);
    const auto restored = reopened.fetch(0);
    assert(restored && restored->timestamp_ms == timestamp);
    assert(restored->message.payload == message.payload);

    // Either writer may acquire the partition lock first.
    std::uint64_t a{}, b{};
    std::thread writer([&] { a = reopened.publish({"", "a"}); });
    b = reopened.publish({"", "b"});
    writer.join();
    assert((a == 2 && b == 3) || (a == 3 && b == 2));
    const auto left = reopened.fetch(a);
    const auto right = reopened.fetch(b);
    assert(left && left->message.payload == "a");
    assert(right && right->message.payload == "b");
    const auto end = reopened.fetch(4);
    assert(!end);
    expectError<std::out_of_range>([&] { reopened.fetch(5); });

    mq::OffsetRange x{}, y{};
    std::thread batch_writer([&] { x = reopened.publishBatch({{"", "x1"}, {"", "x2"}}); });
    y = reopened.publishBatch({{"", "y1"}, {"", "y2"}});
    batch_writer.join();
    assert((x.first == 4 && y.first == 6) || (x.first == 6 && y.first == 4));
    assert(x.last == x.first + 1 && y.last == y.first + 1);
    const auto x2 = reopened.fetch(x.last);
    const auto y2 = reopened.fetch(y.last);
    assert(x2 && x2->message.payload == "x2" && y2 && y2->message.payload == "y2");
}
