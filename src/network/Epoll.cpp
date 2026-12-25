#include "network/Epoll.hpp"

#include <cerrno>
#include <chrono>
#include <stdexcept>
#include <system_error>
#include <unistd.h>

namespace mq
{
    Epoll::Epoll() : fd_(::epoll_create1(EPOLL_CLOEXEC))
    {
        if (fd_ == -1)
            throw std::system_error(errno, std::generic_category(), "epoll_create1");
    }

    Epoll::~Epoll()
    {
        ::close(fd_);
    }

    void Epoll::update(int operation, int fd, std::uint64_t id, std::uint32_t events)
    {
        epoll_event event{};
        event.events = events;
        event.data.u64 = id;
        if (::epoll_ctl(fd_, operation, fd, &event) == -1)
            throw std::system_error(errno, std::generic_category(), "epoll_ctl");
    }

    void Epoll::add(int fd, std::uint64_t id, std::uint32_t events)
    {
        update(EPOLL_CTL_ADD, fd, id, events);
    }

    void Epoll::modify(int fd, std::uint64_t id, std::uint32_t events)
    {
        update(EPOLL_CTL_MOD, fd, id, events);
    }

    void Epoll::remove(int fd)
    {
        update(EPOLL_CTL_DEL, fd, 0, 0);
    }

    std::span<const epoll_event> Epoll::wait(int timeout_ms)
    {
        using namespace std::chrono;
        if (timeout_ms < -1)
            throw std::invalid_argument("Invalid epoll timeout");

        const auto deadline = steady_clock::now() + milliseconds(timeout_ms);
        while (true)
        {
            const int count = ::epoll_wait(fd_, ready_.data(), ready_.size(), timeout_ms);
            if (count >= 0)
                return {ready_.data(), static_cast<std::size_t>(count)};
            if (errno != EINTR)
                throw std::system_error(errno, std::generic_category(), "epoll_wait");

            // A signal must not restart the entire timeout.
            if (timeout_ms >= 0)
            {
                const auto remaining = ceil<milliseconds>(deadline - steady_clock::now());
                if (remaining.count() <= 0)
                    return {};
                timeout_ms = static_cast<int>(remaining.count());
            }
        }
    }
}
