#include "TestSupport.hpp"
#include "storage/OffsetStore.hpp"

#include <thread>

using namespace std::string_literals;

namespace
{
    void testProgress()
    {
        TestDirectory temp;
        const auto data = temp.path / "data";
        const auto file = data / "consumer-offsets.dat";
        const std::string longest(255, 'x');
        {
            mq::OffsetStore store(data);
            assert(store.nextOffset("analytics", "orders", 0) == 0);
            store.commit("analytics", "orders", 0, 0);
            const auto initial_size = fs::file_size(file);
            assert(initial_size == 0);
            store.commit("analytics", "orders", 0, 4);
            store.commit("analytics", "orders", 0, 7);
            const auto size = fs::file_size(file);
            store.commit("analytics", "orders", 0, 7);
            expectError<std::invalid_argument>([&] { store.commit("analytics", "orders", 0, 6); });
            const auto unchanged = fs::file_size(file);
            assert(size == unchanged && store.nextOffset("analytics", "orders", 0) == 7);

            std::thread other([&] { store.commit("email", "orders", 0, 2); });
            store.commit("analytics", "orders", 1, 3);
            other.join();
            store.commit("analytics", "payments", 0, 5);
            store.commit(longest, longest, UINT32_MAX, UINT64_MAX);
            expectError<std::invalid_argument>([&] { store.commit("", "orders", 0, 1); });
            expectError<std::invalid_argument>([&] { store.commit("a\0b"s, "orders", 0, 1); });
            expectError<std::invalid_argument>([&] { store.commit("g", "../orders", 0, 1); });
            expectError<std::invalid_argument>([&] { store.commit("g", longest + "x", 0, 1); });
        }
        {
            mq::OffsetStore store(data);
            assert(store.nextOffset("analytics", "orders", 0) == 7);
            assert(store.nextOffset("analytics", "orders", 1) == 3);
            assert(store.nextOffset("analytics", "payments", 0) == 5);
            assert(store.nextOffset("email", "orders", 0) == 2);
            assert(store.nextOffset("email", "orders", 1) == 0);
            assert(store.nextOffset(longest, longest, UINT32_MAX) == UINT64_MAX);
        }
    }

    void testIncompleteTail()
    {
        TestDirectory temp;
        const auto file = temp.path / "consumer-offsets.dat";
        {
            mq::OffsetStore store(temp.path);
            store.commit("g", "orders", 0, 4);
            store.commit("g", "orders", 0, 12);
        }
        fs::resize_file(file, fs::file_size(file) - 1);
        {
            mq::OffsetStore store(temp.path);
            assert(store.nextOffset("g", "orders", 0) == 4);
            store.commit("g", "orders", 0, 8);
        }
        mq::OffsetStore reopened(temp.path);
        assert(reopened.nextOffset("g", "orders", 0) == 8);
    }

    void testInvalidEntry(const mq::Message &entry)
    {
        TestDirectory temp;
        {
            mq::AppendLog log(temp.path / "consumer-offsets.dat", 570);
            log.append({0, 0, {"g\0orders\0" "0"s, "3"}});
            log.append({1, 0, entry});
        }
        expectError<std::runtime_error>([&] { mq::OffsetStore store(temp.path); });
    }
}

int main()
{
    testProgress();
    testIncompleteTail();
    testInvalidEntry({"missing separators", "4"});
    testInvalidEntry({"g\0orders\0" "4294967296"s, "4"});
    testInvalidEntry({"g\0orders\0" "0"s, "2"});
    testInvalidEntry({"g\0orders\0" "0"s, "4x"});
    testInvalidEntry({"g\0orders\0" "0"s, "18446744073709551616"});
}
