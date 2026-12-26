#pragma once

#include <compare>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>

namespace mq
{
    struct ConsumerPartition
    {
        std::string group;
        std::string topic;
        std::uint32_t partition;

        auto operator<=>(const ConsumerPartition &) const = default;
    };

    // In-memory claims use stable connection IDs. The broker checks partition existence.
    class ConsumerAssignments
    {
    public:
        // A repeated claim by the current owner succeeds.
        [[nodiscard]] bool claim(const ConsumerPartition &key, std::uint64_t connection_id);
        // A snapshot only. Ownership may change after this call returns.
        [[nodiscard]] bool owns(const ConsumerPartition &key, std::uint64_t connection_id) const;
        [[nodiscard]] bool release(const ConsumerPartition &key, std::uint64_t connection_id);

        void releaseAll(std::uint64_t connection_id);

    private:
        mutable std::mutex mutex_;
        std::map<ConsumerPartition, std::uint64_t> owners_;
    };
}
