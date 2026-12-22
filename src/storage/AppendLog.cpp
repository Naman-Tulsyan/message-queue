#include "storage/AppendLog.hpp"
#include "storage/RecordCodec.hpp"

#include <cerrno>
#include <fcntl.h>
#include <stdexcept>
#include <system_error>
#include <unistd.h>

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
    }

    AppendLog::AppendLog(const std::filesystem::path &path, std::uint32_t max_record_bytes)
        : max_record_bytes_(max_record_bytes)
    {
        const auto parent = path.has_parent_path() ? path.parent_path() : "."; // . is the current working directory
        const auto name = path.filename();
        const int directory = ::open(parent.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
        if (directory == -1)
            throw std::system_error(errno, std::generic_category(), "Open log directory");

        fd_ = ::openat(directory, name.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_APPEND | O_CLOEXEC, 0600);
        try
        {
            if (fd_ == -1)
                throw std::system_error(errno, std::generic_category(), "Create log");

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

    void AppendLog::append(const Record &record)
    {
        if (failed_)
            throw std::logic_error("Log requires recovery after an I/O failure");
        if (record.offset != next_offset_)
            throw std::invalid_argument("Unexpected record offset");

        const auto bytes = encodeRecord(record, max_record_bytes_);
        try
        {
            writeAll(fd_, bytes);
            syncFile(fd_);
        }
        catch (...)
        {
            // Some bytes may already be on disk. Never append behind an uncertain tail.
            failed_ = true;
            throw;
        }
        ++next_offset_;
    }
}
