#include "TestSupport.hpp"
#include "broker/Topic.hpp"

int main()
{
    using namespace std::string_literals;
    TestDirectory temp;
    const auto data = temp.path / "data";

    expectError<std::invalid_argument>([&] { mq::Topic invalid(data, "orders", 0, 64); });
    for (const auto &name : {""s, "."s, ".."s, "../escape"s, "a/b"s, "a\0b"s})
        expectError<std::invalid_argument>([&] { mq::Topic invalid(data, name, 1, 64); });
    assert(!fs::exists(data));

    {
        mq::Topic orders(data, "orders", 2, 64);
        mq::Topic payments(data, "payments", 1, 64);
        assert(orders.name() == "orders" && orders.partitionCount() == 2);

        expectError<std::out_of_range>([&] { orders.publish(2, {}); });
        expectError<std::out_of_range>([&] { orders.fetch(UINT32_MAX, 0); });

        const auto a = orders.publish(1, {"same", "a\0b"s});
        const auto b = orders.publish(0, {"same", "other"});
        const auto c = payments.publish(0, {"same", "paid"});
        const auto d = orders.publish(1, {"same", "later"});
        assert(a == 0 && b == 0 && c == 0 && d == 1);

        const auto payment = payments.fetch(0, 0);
        const auto end = orders.fetch(0, 1);
        assert(payment && payment->message.payload == "paid");
        assert(!end);
    }

    mq::Topic reopened(data, "orders", 2, 64);
    const auto first = reopened.fetch(1, 0);
    const auto second = reopened.fetch(1, 1);
    const auto other = reopened.fetch(0, 0);
    assert(first && first->message.payload == "a\0b"s);
    assert(second && second->message.payload == "later");
    assert(other && other->message.payload == "other");
    const auto next = reopened.publish(1, {});
    assert(next == 2);

    fs::create_directory_symlink(temp.path, data / "topics" / "link");
    expectError<std::invalid_argument>([&] { mq::Topic invalid(data, "link", 1, 64); });
    assert(!fs::exists(temp.path / "partition-0"));
}
