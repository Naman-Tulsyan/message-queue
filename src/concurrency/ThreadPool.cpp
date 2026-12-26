#include "concurrency/ThreadPool.hpp"

#include <stdexcept>
#include <utility>

namespace mq
{
    namespace
    {
        // thread_local variable means each thread has its own instance of the variable. This is used to prevent a worker thread from shutting down its own pool.
        thread_local const ThreadPool *current_pool = nullptr;
    }

    ThreadPool::ThreadPool(std::size_t worker_count, std::size_t queue_capacity)
        : tasks_(queue_capacity)
    {
        if (worker_count == 0)
            throw std::invalid_argument("Worker count must be positive");

        workers_.reserve(worker_count);
        try
        {
            for (std::size_t i = 0; i < worker_count; ++i)
                workers_.emplace_back(&ThreadPool::run, this); // emplace_back constructs a new thread in place, calling the run method of this ThreadPool instance.
                // The run method will be executed in the new thread.
                // if worker count is 4, then 4 threads will be created and each will execute the run method concurrently with current object of ThreadPool.
        }
        catch (...)
        {
            // A failed constructor never runs the pool destructor.
            shutdown();
            throw;
        }
    }

    ThreadPool::~ThreadPool()
    {
        shutdown();
    }

    PushResult ThreadPool::trySubmit(Task &&task)
    {
        if (!task.valid())
            throw std::invalid_argument("Cannot submit an empty task");
        return tasks_.tryPush(std::move(task));
    }

    void ThreadPool::run()
    {
        current_pool = this;
        // pop releases the queue lock before the task executes.
        // if tasks_ queue has task, worker will execute it, else worker will sleep
        while (auto task = tasks_.pop())
            (*task)();
    }

    void ThreadPool::shutdown()
    {
        // Check before call_once: another thread may already be joining us.
        if (current_pool == this)
            throw std::logic_error("A worker cannot shut down its own pool");

        std::call_once(stop_once_, [this] {
            tasks_.shutdown();
            for (auto &worker : workers_)
                worker.join();
        });
    }
}
