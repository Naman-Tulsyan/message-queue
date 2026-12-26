#include "concurrency/ResponseQueue.hpp"

#include <cerrno>
#include <stdexcept>
#include <sys/eventfd.h>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace mq
{
    ResponseQueue::ResponseQueue(std::size_t capacity, std::uint32_t max_body_bytes)
        : responses_(capacity), capacity_(capacity), max_body_bytes_(max_body_bytes)
    {
        if (max_body_bytes == 0)
            throw std::invalid_argument("Response body limit must be positive");
        fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC); // register the response queue with epoll with initial counter 0, nonblocking, and close-on-exec.
        if (fd_ == -1)
            throw std::system_error(errno, std::generic_category(), "eventfd");
    }

    ResponseQueue::~ResponseQueue()
    {
        ::close(fd_);
    }

    void ResponseQueue::notify()
    {
        while (::eventfd_write(fd_, 1) == -1)
        {
            if (errno == EAGAIN)
                return; // A saturated counter is already readable.
            if (errno != EINTR)
                throw std::system_error(errno, std::generic_category(), "eventfd_write");
        }
    }

    PushResult ResponseQueue::push(ResponseEnvelope response)
    {
        if (response.body.empty())
            throw std::invalid_argument("Empty response body");
        if (response.body.size() > max_body_bytes_)
            throw std::length_error("Response exceeds body limit");

        const auto result = responses_.push(std::move(response));
        if (result == PushResult::Accepted)
            notify();
        return result;
    }

    std::vector<ResponseEnvelope> ResponseQueue::drain()
    {
        // Clear the wakeup first so a concurrent push can signal the next batch.
        // Several writes can merge, and shutdown also signals an empty queue.
        eventfd_t count;
        while (::eventfd_read(fd_, &count) == -1)
        {
            if (errno == EAGAIN)
                return {};
            if (errno != EINTR)
                throw std::system_error(errno, std::generic_category(), "eventfd_read");
        }

        std::vector<ResponseEnvelope> batch;
        while (batch.size() < capacity_)
        {
            auto response = responses_.tryPop();
            if (!response)
                break;
            batch.push_back(std::move(*response));
        }
        return batch;
    }

    void ResponseQueue::shutdown()
    {
        responses_.shutdown();
        notify();
    }
}
