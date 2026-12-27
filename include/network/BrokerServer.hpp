#pragma once

#include "broker/RequestDispatcher.hpp"
#include "network/WorkerDispatch.hpp"

#include <stop_token>

namespace mq
{
    // Linux only. The caller runs the Reactor and stops it before destruction.
    class BrokerServer
    {
    public:
        BrokerServer(const std::filesystem::path &data_dir, std::uint16_t port,
                     std::size_t worker_count, std::size_t queue_capacity, bool tcp_no_delay = false);
        ~BrokerServer();

        std::uint16_t port() const noexcept { return loop_.port(); }
        void runOnce(int timeout_ms = -1);
        // One Reactor thread. The deadline covers reply draining, not worker execution.
        [[nodiscard]] bool run(std::stop_token stop, int drain_timeout_ms = 5000);

    private:
        const DispatchLimits limits_{};
        Broker broker_;
        EventLoop loop_;
        ThreadPool pool_;
    };
}
