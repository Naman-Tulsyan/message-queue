#pragma once

#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <optional>
#include <queue>
#include <stdexcept>
#include <type_traits>
#include <utility>

namespace mq
{
    enum class PushResult
    {
        Accepted,
        Full,
        Closed
    };

    // Shutdown wakes waiters. The owner must join all users before destruction.
    template <typename T>
    class BlockingQueue
    {
        static_assert(std::is_nothrow_move_constructible_v<T>,
                      "Queue items must move safely during pop");

    public:
        explicit BlockingQueue(std::size_t capacity) : capacity_(capacity)
        {
            if (capacity == 0)
                throw std::invalid_argument("Queue capacity must be positive");
        }

        // Forward only after admission, so a rejected item can be retried.
        template <typename U>
        PushResult tryPush(U &&item)
        {
            std::unique_lock lock(mutex_);
            if (closed_)
                return PushResult::Closed;
            if (items_.size() == capacity_)
                return PushResult::Full;
            return insert(lock, std::forward<U>(item));
        }

        template <typename U>
        PushResult push(U &&item)
        {
            std::unique_lock lock(mutex_);
            not_full_.wait(lock, [this] { return closed_ || items_.size() < capacity_; }); // if inside is true, go ahead, and if false, release the lock and go to sleep.
            if (closed_)
                return PushResult::Closed;

            return insert(lock, std::forward<U>(item));
        }

        std::optional<T> tryPop()
        {
            std::unique_lock lock(mutex_);
            return removeFront(lock);
        }

        // An empty result from a blocking pop means closed and drained.
        std::optional<T> pop()
        {
            std::unique_lock lock(mutex_);
            not_empty_.wait(lock, [this] { return closed_ || !items_.empty(); });
            return removeFront(lock);
        }

        void shutdown()
        {
            {
                std::lock_guard lock(mutex_);
                closed_ = true;
            }
            not_empty_.notify_all();
            not_full_.notify_all();
        }

    private:
        template <typename U>
        PushResult insert(std::unique_lock<std::mutex> &lock, U &&item)
        {
            try
            {
                items_.emplace(std::forward<U>(item));
            }
            catch (...)
            {
                // This writer did not use the free slot. Wake another writer.
                lock.unlock();
                not_full_.notify_one();
                throw;
            }
            lock.unlock();
            not_empty_.notify_one();
            return PushResult::Accepted;
        }

        std::optional<T> removeFront(std::unique_lock<std::mutex> &lock)
        {
            if (items_.empty())
                return std::nullopt;
            T item = std::move(items_.front());
            items_.pop();
            lock.unlock();
            not_full_.notify_one();
            return item;
        }

        const std::size_t capacity_;
        std::queue<T> items_;
        bool closed_ = false;
        std::mutex mutex_;
        std::condition_variable not_empty_;
        std::condition_variable not_full_;
    };
}
