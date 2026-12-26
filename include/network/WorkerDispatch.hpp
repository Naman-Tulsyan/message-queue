#pragma once

#include "concurrency/ThreadPool.hpp"
#include "network/EventLoop.hpp"

#include <functional>
#include <string_view>

namespace mq
{
    // A worker receives one request body and returns the encoded response body.
    using RequestHandler = std::function<std::string(std::string_view)>;

    // Reactor thread only. Captured resources must outlive all accepted tasks.
    void dispatchOnce(EventLoop &loop, ThreadPool &pool, const RequestHandler &handler, int timeout_ms = -1);
}
