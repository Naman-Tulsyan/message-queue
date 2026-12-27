#include "TestSupport.hpp"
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
#include <sys/wait.h>

// Count actual flushes without changing the production storage API.
static int flushes = 0;
extern "C" int __real_fsync(int);
extern "C" int __wrap_fsync(int fd)
{
    ++flushes;
    return __real_fsync(fd);
}
#endif

void assertRecord(const mq::AppendLog &log, const mq::Record &expected)
{
    const auto actual = log.read(expected.offset);
    assert(actual.offset == expected.offset);
    assert(actual.timestamp_ms == expected.timestamp_ms);
    assert(actual.message.key == expected.message.key);
    assert(actual.message.payload == expected.message.payload);
}

void writeFixture(const fs::path &path, const std::string &bytes)
{
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output << bytes;
    output.close();
    assert(output.good());
}

template <typename Error>
void assertRejected(const fs::path &path, const std::string &bytes)
{
    writeFixture(path, bytes);
    expectError<Error>([&] { mq::AppendLog log(path, 32); });
    std::ifstream file(path, std::ios::binary);
    const std::string after{std::istreambuf_iterator<char>(file), {}};
    assert(after == bytes);
}

void testRecovery(const fs::path &path)
{
    using namespace std::string_literals;
    const mq::Record first{0, 1, {}};
    const mq::Record second{1, 2, {"a", "b\0c"s}};
    const auto prefix = mq::encodeRecord(first, 32);
    const auto last = mq::encodeRecord(second, 32);

    writeFixture(path, "");
    {
        mq::AppendLog log(path, 32);
        assert(log.nextOffset() == 0);
        expectError<std::system_error>([&] { mq::AppendLog busy(path, 32); });
    }

    for (std::size_t cut = 1; cut < last.size(); ++cut)
    {
        writeFixture(path, prefix + last.substr(0, cut));
        {
            mq::AppendLog log(path, 32);
            assert(log.nextOffset() == 1);
            assert(fs::file_size(path) == prefix.size());
            assertRecord(log, first);
            log.append(second);
        }
        mq::AppendLog reopened(path, 32);
        assert(reopened.nextOffset() == 2);
        assertRecord(reopened, first);
        assertRecord(reopened, second);
    }

    assertRejected<std::length_error>(path, prefix + "\xff"s);
    assertRejected<std::length_error>(path, prefix + "\xff\xff\xff\xff"s);
    assertRejected<std::invalid_argument>(path, prefix + "\0\0\0\x17"s);
    assertRejected<std::runtime_error>(path, prefix + prefix + last);
    assertRejected<std::invalid_argument>(path, prefix + prefix.substr(0, 12));

    auto bad = prefix;
    bad[23] = 1; // No space for a key in this empty record.
    assertRejected<std::invalid_argument>(path, bad + last);
    auto bad_tail = last;
    bad_tail[28] = 4; // Payload length contradicts the outer length.
    assertRejected<std::invalid_argument>(path, prefix + bad_tail.substr(0, 29));
    assertRejected<std::invalid_argument>(path, prefix + bad_tail);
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

    {
        mq::AppendLog existing(path, 32);
        assert(existing.nextOffset() == 3);
        assertRecord(existing, third);
        assertRecord(existing, first);
        assertRecord(existing, second);
    }
    const auto batch_path = temp.path / "batch.log";
    const std::vector<mq::Record> batch{first, second, third};
    {
        mq::AppendLog log(batch_path, 32);
        expectError<std::invalid_argument>([&] { log.appendBatch({}); });
        auto invalid = batch;
        invalid.back().offset = 9;
        expectError<std::invalid_argument>([&] { log.appendBatch(invalid); });
        invalid.back() = {2, 44, {"", "12345"}};
        expectError<std::length_error>([&] { log.appendBatch(invalid); });
        assert(log.nextOffset() == 0 && fs::file_size(batch_path) == 0);
#ifdef __linux__
        const auto before = flushes;
#endif
        log.appendBatch(batch);
#ifdef __linux__
        assert(flushes == before + 1);
#endif
    }
    {
        mq::AppendLog reopened(batch_path, 32);
        assert(reopened.nextOffset() == batch.size());
        for (const auto &record : batch)
            assertRecord(reopened, record);
        expectError<std::invalid_argument>([&] { (void)reopened.readBatch(0, {0, 128}); });
        expectError<std::invalid_argument>([&] { (void)reopened.readBatch(0, {1, 0}); });
        expectError<std::out_of_range>([&] { (void)reopened.readBatch(UINT64_MAX, {2, 128}); });
        const auto exact = reopened.readBatch(0, {3, 52});
        assert(exact.size() == 2 && exact[0].message.payload == first.message.payload);
        assert(exact[1].offset == 1 && exact[1].message.payload.empty());
        const auto rest = reopened.readBatch(2, {3, 128});
        assert(rest.size() == 1 && rest.front().message.key == third.message.key);
    }
    testRecovery(temp.path / "recovery.log");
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
    const auto restart = temp.path / "restart.log";
    const auto child = ::fork();
    assert(child >= 0);
    if (child == 0)
    {
        mq::AppendLog writer(restart, 32);
        writer.append(first);
        ::_exit(0); // Skip destructors to exercise process-exit recovery.
    }
    int status = 0;
    const auto waited = ::waitpid(child, &status, 0);
    assert(waited == child && WIFEXITED(status) && WEXITSTATUS(status) == 0);
    {
        mq::AppendLog recovered(restart, 32);
        assertRecord(recovered, first);
        recovered.append(second);
        assertRecord(recovered, second);
    }

    // Limit this test process to a partial first write. The retry fails with EFBIG.
    const auto partial = temp.path / "partial.log";
    mq::AppendLog log(partial, 32);
    struct rlimit limit{};
    const auto get_result = ::getrlimit(RLIMIT_FSIZE, &limit);
    assert(get_result == 0);
    const auto torn = temp.path / "torn-batch.log";
    limit.rlim_cur = 42; // First record (32 bytes) and ten bytes of the second.
    const auto handler = std::signal(SIGXFSZ, SIG_IGN);
    assert(handler != SIG_ERR);
    const auto set_result = ::setrlimit(RLIMIT_FSIZE, &limit);
    assert(set_result == 0);
    {
        mq::AppendLog writer(torn, 32);
        expectError<std::system_error>([&] { writer.appendBatch(batch); });
        assert(writer.nextOffset() == 0 && fs::file_size(torn) == 42);
        expectError<std::logic_error>([&] { writer.append(first); });
    }
    {
        mq::AppendLog recovered(torn, 32);
        assert(recovered.nextOffset() == 1 && fs::file_size(torn) == 32);
        assertRecord(recovered, first);
    }
    limit.rlim_cur = 10;
    const auto lowered = ::setrlimit(RLIMIT_FSIZE, &limit);
    assert(lowered == 0);
    expectError<std::system_error>([&] { log.append(first); });
    assert(fs::file_size(partial) == 10 && log.nextOffset() == 0);
    expectError<std::out_of_range>([&] { log.read(0); });
    expectError<std::logic_error>([&] { log.append(first); });
#endif
}
