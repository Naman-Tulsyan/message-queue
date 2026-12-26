#include "network/BrokerServer.hpp"

#include <stdexcept>

namespace mq
{
    BrokerServer::BrokerServer(const std::filesystem::path &data_dir, std::uint16_t port,
                               std::size_t worker_count, std::size_t queue_capacity)
        : broker_(data_dir, limits_.max_record_bytes),
          loop_(port, limits_.max_body_bytes, queue_capacity),
          pool_(worker_count, queue_capacity)
    {
    }

    BrokerServer::~BrokerServer()
    {
        // Once the Reactor stops draining replies, workers may be waiting for space.
        loop_.responses().shutdown();
        pool_.shutdown();
    }

    void BrokerServer::runOnce(int timeout_ms)
    {
        dispatchOnce(loop_, pool_, [&broker = broker_, limits = limits_](std::string_view body) {
            return dispatch(broker, body, limits);
        }, timeout_ms);
    }

    bool BrokerServer::run(std::stop_token stop, int drain_timeout_ms)
    {
        if (drain_timeout_ms < 0)
            throw std::invalid_argument("Negative drain timeout");

        // The requesting thread only signals eventfd. Socket ownership stays here.
        std::stop_callback wake(stop, [this] { loop_.responses().notify(); });
        while (!stop.stop_requested())
            runOnce();

        const bool drained = loop_.drainAndClose(drain_timeout_ms);
        loop_.responses().shutdown();
        pool_.shutdown();
        return drained;
    }
}
