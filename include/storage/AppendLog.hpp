#pragma once

#include "protocol/Record.hpp"

#include <filesystem>
#include <span>
#include <sys/types.h>
#include <vector>

namespace mq
{
    // Single writer. Opening an existing file rebuilds its index and repairs incomplete tails.
    class AppendLog
    {
    public:
        AppendLog(const std::filesystem::path &path, std::uint32_t max_record_bytes);
        ~AppendLog();

        AppendLog(const AppendLog &) = delete;
        AppendLog &operator=(const AppendLog &) = delete;

        void append(const Record &record);
        void appendBatch(std::span<const Record> records);
        Record read(std::uint64_t offset) const;
        std::vector<Record> readBatch(std::uint64_t offset, FetchLimits limits) const;
        std::uint64_t nextOffset() const noexcept { return boundaries_.size() - 1; }

    private:
        void recover();

        int fd_;
        std::uint32_t max_record_bytes_;
        // Record i spans [boundaries_[i], boundaries_[i + 1]).
        std::vector<off_t> boundaries_{0};
        bool failed_{};
    };
}
