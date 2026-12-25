#pragma once

#include <array>
#include <cstdint>
#include <span>
#include <sys/epoll.h>

namespace mq
{
    // Linux readiness notifications. The caller retains ownership of watched fds.
    class Epoll
    {
    public:
        Epoll();
        ~Epoll();
        Epoll(const Epoll &) = delete;
        Epoll &operator=(const Epoll &) = delete;

        void add(int fd, std::uint64_t id, std::uint32_t events);
        void modify(int fd, std::uint64_t id, std::uint32_t events);
        void remove(int fd);

        // -1 waits indefinitely, 0 polls once. The next wait reuses the storage.
        std::span<const epoll_event> wait(int timeout_ms = -1);

    private:
        void update(int operation, int fd, std::uint64_t id, std::uint32_t events);

        int fd_;
        std::array<epoll_event, 64> ready_{};
    };
}
