#include "storage/AppendLog.hpp"
#include "storage/RecordCodec.hpp"

#include <algorithm>
#include <cerrno>
#include <fcntl.h>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>
#include <utility>

namespace mq
{
    namespace
    {
        void syncFile(int fd)
        {
            // fsync() ensures that all modified data in file is immediately saved to disc
            while (::fsync(fd) == -1)
            {
                if (errno != EINTR)
                    throw std::system_error(errno, std::generic_category(), "fsync");
            }
        }

        void writeAll(int fd, std::string_view bytes)
        {
            while (!bytes.empty())
            {
                const auto written = ::write(fd, bytes.data(), bytes.size());
                if (written == -1 && errno == EINTR)
                    continue;
                if (written <= 0)
                    throw std::system_error(written == 0 ? EIO : errno, std::generic_category(), "write");
                bytes.remove_prefix(written);
            }
        }

        std::string readAt(int fd, off_t start, off_t length)
        {
            std::string bytes(static_cast<std::size_t>(length), '\0');
            std::size_t done = 0;
            while (done < bytes.size())
            {
                const auto count = ::pread(fd, bytes.data() + done, bytes.size() - done,
                                           start + static_cast<off_t>(done));
                if (count == -1 && errno == EINTR)
                    continue;
                if (count == -1)
                    throw std::system_error(errno, std::generic_category(), "pread");
                if (count == 0)
                    throw std::runtime_error("Unexpected end of indexed record");
                done += count;
            }
            return bytes;
        }
    }

    AppendLog::AppendLog(const std::filesystem::path &path, std::uint32_t max_record_bytes)
        : max_record_bytes_(max_record_bytes)
    {
        const auto parent = path.has_parent_path() ? path.parent_path() : "."; // . is the current working directory
        const auto name = path.filename();
        const int directory = ::open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (directory == -1)
            throw std::system_error(errno, std::generic_category(), "Open log directory");

        fd_ = ::openat(directory, name.c_str(), O_RDWR | O_CREAT | O_NOFOLLOW | O_APPEND | O_CLOEXEC, 0600);
        try
        {
            if (fd_ == -1)
                throw std::system_error(errno, std::generic_category(), "Open log");
            if (::flock(fd_, LOCK_EX | LOCK_NB) == -1)
                throw std::system_error(errno, std::generic_category(), "Lock log");

            recover();

            // The file and its directory entry need separate flushes.
            syncFile(fd_);
            syncFile(directory);
        }
        catch (...)
        {
            if (fd_ != -1)
                ::close(fd_);
            ::close(directory);
            throw;
        }
        ::close(directory);
    }

    AppendLog::~AppendLog()
    {
        ::close(fd_);
    }

    void AppendLog::recover()
    {
        struct stat info{};
        if (::fstat(fd_, &info) == -1)
            throw std::system_error(errno, std::generic_category(), "Inspect log");
        if (!S_ISREG(info.st_mode))
            throw std::invalid_argument("Expected a regular log file");

        while (boundaries_.back() < info.st_size)
        {
            const auto start = boundaries_.back();
            const auto remaining = info.st_size - start;
            auto bytes = readAt(fd_, start, std::min<off_t>(4, remaining));
            const auto size = recordSize(bytes, max_record_bytes_);
            if (size == 0 || size > remaining)
            {
                const auto tail = readAt(fd_, start, remaining);
                validateIncompleteRecord(tail, nextOffset(), max_record_bytes_);
                if (::ftruncate(fd_, start) == -1)
                    throw std::system_error(errno, std::generic_category(), "Truncate incomplete record");
                break;
            }

            bytes += readAt(fd_, start + 4, size - 4);
            const auto record = decodeRecord(bytes, max_record_bytes_);
            if (record.offset != nextOffset())
                throw std::runtime_error("Noncontiguous record offset during recovery");
            boundaries_.push_back(start + size);
        }
    }

    void AppendLog::append(const Record &record)
    {
        appendBatch({&record, 1});
    }

    void AppendLog::appendBatch(std::span<const Record> records)
    {
        if (failed_)
            throw std::logic_error("Log requires recovery after an I/O failure");
        if (records.empty())
            throw std::invalid_argument("Empty record batch");

        // Finish validation and allocation before writing any part of the batch.
        std::string bytes;
        std::vector<off_t> ends;
        ends.reserve(records.size());
        const auto start = boundaries_.back();
        for (const auto &record : records)
        {
            if (record.offset != nextOffset() + ends.size())
                throw std::invalid_argument("Unexpected record offset");
            bytes += encodeRecord(record, max_record_bytes_);
            if (bytes.size() > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max() - start))
                throw std::length_error("Log exceeds file offset range");
            ends.push_back(start + static_cast<off_t>(bytes.size()));
        }

        const auto previous_size = boundaries_.size();
        boundaries_.insert(boundaries_.end(), ends.begin(), ends.end());
        try
        {
            writeAll(fd_, bytes);
            syncFile(fd_);
        }
        catch (...)
        {
            // Some bytes may already be on disk. Never append behind an uncertain tail.
            boundaries_.resize(previous_size);
            failed_ = true;
            throw;
        }
    }

    std::vector<Record> AppendLog::readBatch(std::uint64_t offset, FetchLimits limits) const
    {
        if (limits.max_records == 0 || limits.max_bytes == 0)
            throw std::invalid_argument("Invalid fetch limits");
        if (offset > nextOffset())
            throw std::out_of_range("Record offset outside log");
        if (offset == nextOffset())
            return {};

        // Each on-disk record has a four-byte size prefix omitted from FETCH.
        const auto count = std::min(limits.max_records, max_fetch_records);
        auto end = offset;
        std::uint64_t remaining = limits.max_bytes;
        while (end < nextOffset() && end - offset < count)
        {
            const auto size = static_cast<std::uint64_t>(boundaries_[end + 1] - boundaries_[end]) - 4;
            if (size > remaining)
                break;
            remaining -= size;
            ++end;
        }
        if (end == offset)
            throw std::length_error("First record exceeds fetch byte budget");

        const auto start = boundaries_[offset];
        const auto bytes = readAt(fd_, start, boundaries_[end] - start);
        std::vector<Record> records;
        records.reserve(end - offset);
        for (auto i = offset; i < end; ++i)
        {
            const auto length = boundaries_[i + 1] - boundaries_[i];
            const auto slice = std::string_view(bytes).substr(boundaries_[i] - start, length);
            auto record = decodeRecord(slice, max_record_bytes_);
            if (record.offset != i)
                throw std::runtime_error("Stored offset does not match index");
            records.push_back(std::move(record));
        }
        return records;
    }

    Record AppendLog::read(std::uint64_t offset) const
    {
        if (offset >= nextOffset())
            throw std::out_of_range("Record offset outside log");

        const auto start = boundaries_[offset];
        const auto length = boundaries_[offset + 1] - start;
        const auto bytes = readAt(fd_, start, length);
        auto record = decodeRecord(bytes, max_record_bytes_);
        if (record.offset != offset)
            throw std::runtime_error("Stored offset does not match index");
        return record;
    }
}
