#pragma once

#include "storage/AppendLog.hpp"

#include <mutex>
#include <string_view>
#include <unordered_map>

namespace mq
{
    // Tracks the next record to process. Ownership and log bounds belong to the broker.
    class OffsetStore
    {
    public:
        explicit OffsetStore(const std::filesystem::path &data_dir);

        std::uint64_t nextOffset(std::string_view group, std::string_view topic,
                                 std::uint32_t partition) const;
        void commit(std::string_view group, std::string_view topic, std::uint32_t partition,
                    std::uint64_t next_offset);

    private:
        AppendLog log_;
        mutable std::mutex mutex_;
        std::unordered_map<std::string, std::uint64_t> offsets_;
    };
}
