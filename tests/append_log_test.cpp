#include "storage/AppendLog.hpp"
#include "storage/RecordCodec.hpp"

#include <cassert>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <stdexcept>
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

int main()
{
    using namespace std::string_literals;
    TestDirectory temp;
    const auto path = temp.path / "records.log";
    const mq::Record first{0, 42, {"a", "b\0c"s}};
    const mq::Record second{1, 43, {}};
    {
        mq::AppendLog log(path, 32);
        expectError<std::invalid_argument>([&] { log.append(second); });
        expectError<std::length_error>([&] { log.append({0, 42, {"", "12345"}}); });
        assert(log.nextOffset() == 0 && fs::file_size(path) == 0);

        log.append(first);
        expectError<std::invalid_argument>([&] { log.append(first); });
        log.append(second);
        assert(log.nextOffset() == 2);
    }

    expectError<std::system_error>([&] { mq::AppendLog existing(path, 32); });
    std::ifstream file(path, std::ios::binary);
    const std::string bytes{std::istreambuf_iterator<char>(file), {}};
    assert(bytes == mq::encodeRecord(first, 32) + mq::encodeRecord(second, 32));

#ifdef __linux__
    // Limit this test process to a partial first write. The retry fails with EFBIG.
    const auto partial = temp.path / "partial.log";
    mq::AppendLog log(partial, 32);
    struct rlimit limit{};
    assert(::getrlimit(RLIMIT_FSIZE, &limit) == 0);
    limit.rlim_cur = 10;
    assert(std::signal(SIGXFSZ, SIG_IGN) != SIG_ERR);
    assert(::setrlimit(RLIMIT_FSIZE, &limit) == 0);
    expectError<std::system_error>([&] { log.append(first); });
    assert(fs::file_size(partial) == 10 && log.nextOffset() == 0);
    expectError<std::logic_error>([&] { log.append(first); });
#endif
}
