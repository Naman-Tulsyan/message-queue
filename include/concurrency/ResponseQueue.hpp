#pragma once

#include "concurrency/BlockingQueue.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace mq
{
    struct ResponseEnvelope
    {
        std::uint64_t connection_id;
        std::uint32_t request_id;
        std::string body; // Encoded response without the frame length.
    };

    // Multiple worker producers, one Reactor consumer. Linux only.
    class ResponseQueue
    {
    public:
        ResponseQueue(std::size_t capacity, std::uint32_t max_body_bytes);
        ~ResponseQueue();
        ResponseQueue(const ResponseQueue &) = delete;
        ResponseQueue &operator=(const ResponseQueue &) = delete;

        // May wait for space. Release broker locks before calling.
        [[nodiscard]] PushResult push(ResponseEnvelope response);

        // Borrow for EPOLLIN. Only drain() reads the descriptor.
        int nativeHandle() const noexcept { return fd_; }
        [[nodiscard]] std::vector<ResponseEnvelope> drain();
        // Wake the Reactor without closing the queue or adding a reply.
        void notify();

        // Wake producers and the Reactor. Join all users before destruction.
        void shutdown();

    private:
        BlockingQueue<ResponseEnvelope> responses_;
        const std::size_t capacity_;
        const std::uint32_t max_body_bytes_;
        int fd_;
    };
}
