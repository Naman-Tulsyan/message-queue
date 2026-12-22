#include "storage/AppendLog.hpp"
#include "storage/RecordCodec.hpp"

#include <cassert>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>
#include <unistd.h>
#ifdef __linux__
#include <csignal>
#include <sys/resource.h>
#endif

namespace fs = std::filesystem;

struct TestDirectory
{
    fs::path path;

    TestDirectory()
    {
        auto pattern = (fs::temp_directory_path() / "mq-XXXXXX").string();
        if (!::mkdtemp(pattern.data()))
            throw std::runtime_error("Cannot create test directory");
        path = pattern;
    }

    ~TestDirectory()
    {
        std::error_code ignored;
        fs::remove_all(path, ignored);
    }
};

template <typename Error, typename Fn>
void expectError(Fn &&operation)
{
    try
    {
        operation();
    }
    catch (const Error &)
    {
        return;
    }
    assert(false && "Expected log operation to fail");
}

void assertRecord(const mq::AppendLog &log, const mq::Record &expected)
{
    const auto actual = log.read(expected.offset);
    assert(actual.offset == expected.offset);
    assert(actual.timestamp_ms == expected.timestamp_ms);
    assert(actual.message.key == expected.message.key);
    assert(actual.message.payload == expected.message.payload);
}

int main()
{
    using namespace std::string_literals;
    TestDirectory temp;
    const auto path = temp.path / "records.log";
    const mq::Record first{0, 42, {"a", "b\0c"s}};
    const mq::Record second{1, 43, {}};
    const mq::Record third{2, 44, {"\0k"s, "z"}};
    {
        mq::AppendLog log(path, 32);
        expectError<std::out_of_range>([&] { log.read(0); });
        expectError<std::invalid_argument>([&] { log.append(second); });
        expectError<std::length_error>([&] { log.append({0, 42, {"", "12345"}}); });
        assert(log.nextOffset() == 0 && fs::file_size(path) == 0);

        log.append(first);
        expectError<std::invalid_argument>([&] { log.append(first); });
        log.append(second);
        assert(log.nextOffset() == 2);
        assertRecord(log, second);
        assertRecord(log, first);
        expectError<std::out_of_range>([&] { log.read(2); });
        expectError<std::out_of_range>([&] { log.read(UINT64_MAX); });
        log.append(third);
        assertRecord(log, third);
        assertRecord(log, first);
        assertRecord(log, second);
        assert(log.nextOffset() == 3);
    }

    expectError<std::system_error>([&] { mq::AppendLog existing(path, 32); });
    std::ifstream file(path, std::ios::binary);
    const std::string bytes{std::istreambuf_iterator<char>(file), {}};
    assert(bytes == mq::encodeRecord(first, 32) + mq::encodeRecord(second, 32) + mq::encodeRecord(third, 32));

    {
        const auto damaged = temp.path / "damaged.log";
        mq::AppendLog log(damaged, 32);
        log.append(first);
        log.append(second);
        std::fstream output(damaged, std::ios::binary | std::ios::in | std::ios::out);
        output.seekp(11); // Last byte of the first record's logical offset.
        output.put(1);
        output.close();
        assert(output.good());
        expectError<std::runtime_error>([&] { log.read(0); });
        fs::resize_file(damaged, 40);
        expectError<std::runtime_error>([&] { log.read(1); });
    }

#ifdef __linux__
    // Limit this test process to a partial first write. The retry fails with EFBIG.
    const auto partial = temp.path / "partial.log";
    mq::AppendLog log(partial, 32);
    struct rlimit limit{};
    const auto get_result = ::getrlimit(RLIMIT_FSIZE, &limit);
    assert(get_result == 0);
    limit.rlim_cur = 10;
    const auto handler = std::signal(SIGXFSZ, SIG_IGN);
    assert(handler != SIG_ERR);
    const auto set_result = ::setrlimit(RLIMIT_FSIZE, &limit);
    assert(set_result == 0);
    expectError<std::system_error>([&] { log.append(first); });
    assert(fs::file_size(partial) == 10 && log.nextOffset() == 0);
    expectError<std::out_of_range>([&] { log.read(0); });
    expectError<std::logic_error>([&] { log.append(first); });
#endif
}
