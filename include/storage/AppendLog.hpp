#pragma once

#include "protocol/Record.hpp"

#include <filesystem>

namespace mq
{
    // Single writer. Only new files are supported until recovery is implemented.
    class AppendLog
    {
    public:
        AppendLog(const std::filesystem::path &path, std::uint32_t max_record_bytes);
        ~AppendLog();

        AppendLog(const AppendLog &) = delete;
        AppendLog &operator=(const AppendLog &) = delete;

        void append(const Record &record);
        std::uint64_t nextOffset() const noexcept { return next_offset_; }

    private:
        int fd_;
        std::uint32_t max_record_bytes_;
        std::uint64_t next_offset_{};
        bool failed_{};
    };
}
