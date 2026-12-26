#pragma once

#include "broker/RequestDispatcher.hpp"
#include "network/WorkerDispatch.hpp"

namespace mq
{
    // Linux only. The caller runs the Reactor and stops it before destruction.
    class BrokerServer
    {
    public:
        BrokerServer(const std::filesystem::path &data_dir, std::uint16_t port,
                     std::size_t worker_count, std::size_t queue_capacity);
        ~BrokerServer();

        std::uint16_t port() const noexcept { return loop_.port(); }
        void runOnce(int timeout_ms = -1);

    private:
        const DispatchLimits limits_{};
        Broker broker_;
        EventLoop loop_;
        ThreadPool pool_;
    };
}
