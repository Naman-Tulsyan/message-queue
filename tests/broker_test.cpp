#include "TestSupport.hpp"
#include "broker/Broker.hpp"

#include <thread>

int main()
{
    TestDirectory temp;
    mq::Broker broker(temp.path, 32);
    expectError<std::out_of_range>([&] { broker.publish("orders", 0, {}); });
    expectError<std::out_of_range>([&] { broker.fetch("orders", 0, 0); });

    // A failed creation must release its reservation.
    expectError<std::invalid_argument>([&] { broker.createTopic("orders", 0); });
    expectError<std::out_of_range>([&] { broker.partitionCount("orders"); });
    broker.createTopic("orders", 2);
    broker.createTopic("payments", 1);
    expectError<std::invalid_argument>([&] { broker.createTopic("orders", 3); });
    assert(broker.partitionCount("orders") == 2);
    assert(broker.partitionCount("payments") == 1);

    expectError<std::out_of_range>([&] { broker.publish("orders", 2, {}); });
    expectError<std::out_of_range>([&] { broker.fetch("payments", 1, 0); });
    expectError<std::length_error>([&] { broker.publish("orders", 0, {"", "12345"}); });

    const auto a = broker.publish("orders", 0, {"", "a"});
    const auto b = broker.publish("orders", 1, {"", "b"});
    const auto c = broker.publish("payments", 0, {"", "c"});
    const auto d = broker.publish("orders", 0, {"", "d"});
    assert(a == 0 && b == 0 && c == 0 && d == 1);

    const auto first = broker.fetch("orders", 0, 0);
    const auto other = broker.fetch("orders", 1, 0);
    const auto payment = broker.fetch("payments", 0, 0);
    const auto second = broker.fetch("orders", 0, 1);
    const auto end = broker.fetch("orders", 1, 1);
    assert(first && first->message.payload == "a");
    assert(other && other->message.payload == "b");
    assert(payment && payment->message.payload == "c");
    assert(second && second->message.payload == "d");
    assert(!end);

    auto tryCreate = [&] {
        try
        {
            broker.createTopic("events", 1);
            return true;
        }
        catch (const std::invalid_argument &)
        {
            return false;
        }
    };
    bool created = false;
    std::thread creator([&] { created = tryCreate(); });
    const bool competing = tryCreate();
    creator.join();
    assert(created != competing);
    assert(broker.partitionCount("events") == 1);
}
