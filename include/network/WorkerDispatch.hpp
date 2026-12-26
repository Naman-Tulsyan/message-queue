#pragma once

#include "concurrency/ThreadPool.hpp"
#include "network/EventLoop.hpp"

#include <functional>
#include <string_view>

namespace mq
{
    // The Reactor supplies the connection ID separately from the client's bytes.
    using RequestHandler = std::function<std::string(std::uint64_t, std::string_view)>;

    // Reactor thread only. Captured resources must outlive all accepted tasks.
    void dispatchOnce(EventLoop &loop, ThreadPool &pool, const RequestHandler &handler, int timeout_ms = -1);
}
