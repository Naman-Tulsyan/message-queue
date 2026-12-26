#include "broker/Partition.hpp"

#include <chrono>
#include <utility>

namespace mq
{
    Partition::Partition(const std::filesystem::path &path, std::uint32_t max_record_bytes)
        : log_(path, max_record_bytes)
    {
    }

    std::uint64_t Partition::publish(Message message)
    {
        using namespace std::chrono;

        // RAII (resource acquisition is initialization) lock to ensure thread safety when accessing the log
        std::lock_guard lock(mutex_);
        const auto offset = log_.nextOffset();
        const auto now = system_clock::now().time_since_epoch();
        const auto timestamp = duration_cast<milliseconds>(now).count();
        log_.append({offset, static_cast<std::uint64_t>(timestamp), std::move(message)});
        return offset;
    }

    std::uint64_t Partition::nextOffset() const
    {
        std::lock_guard lock(mutex_);
        return log_.nextOffset();
    }

    std::optional<Record> Partition::fetch(std::uint64_t offset) const
    {
        std::lock_guard lock(mutex_);
        if (offset == log_.nextOffset())
            return std::nullopt;
        return log_.read(offset);
    }
}
