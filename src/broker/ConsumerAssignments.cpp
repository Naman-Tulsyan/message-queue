#include "broker/ConsumerAssignments.hpp"
#include "protocol/ConsumerNames.hpp"

namespace mq
{
    bool ConsumerAssignments::claim(const ConsumerPartition &key, std::uint64_t connection_id)
    {
        validateConsumerNames(key.group, key.topic);
        std::lock_guard lock(mutex_);
        const auto [it, inserted] = owners_.try_emplace(key, connection_id);
        return inserted || it->second == connection_id;
    }

    bool ConsumerAssignments::owns(const ConsumerPartition &key, std::uint64_t connection_id) const
    {
        validateConsumerNames(key.group, key.topic);
        std::lock_guard lock(mutex_);
        const auto it = owners_.find(key);
        return it != owners_.end() && it->second == connection_id;
    }

    void ConsumerAssignments::releaseAll(std::uint64_t connection_id)
    {
        std::lock_guard lock(mutex_);
        std::erase_if(owners_, [connection_id](const auto &entry) {
            return entry.second == connection_id;
        });
    }

    bool ConsumerAssignments::release(const ConsumerPartition &key, std::uint64_t connection_id)
    {
        validateConsumerNames(key.group, key.topic);
        std::lock_guard lock(mutex_);
        const auto it = owners_.find(key);
        if (it == owners_.end() || it->second != connection_id)
            return false;
        owners_.erase(it);
        return true;
    }
}
