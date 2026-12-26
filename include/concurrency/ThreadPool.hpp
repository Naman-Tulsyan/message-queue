#pragma once

#include "concurrency/BlockingQueue.hpp"

#include <future>
#include <mutex>
#include <thread>
#include <vector>

namespace mq
{
    class ThreadPool
    {
    public:
        using Task = std::packaged_task<void()>;

        ThreadPool(std::size_t worker_count, std::size_t queue_capacity);
        ~ThreadPool();

        ThreadPool(const ThreadPool &) = delete;
        ThreadPool &operator=(const ThreadPool &) = delete;

        // Submit a fresh task. Full and Closed leave ownership with the caller.
        [[nodiscard]] PushResult trySubmit(Task &&task);

        // Call from outside the pool. Waits for accepted tasks to finish.
        void shutdown();

    private:
        void run();

        BlockingQueue<Task> tasks_;
        std::vector<std::thread> workers_; // vector holding threads, which are joinable and will be joined in the destructor
        std::once_flag stop_once_;
    };
}
