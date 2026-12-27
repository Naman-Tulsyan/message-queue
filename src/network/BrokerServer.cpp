#include "network/BrokerServer.hpp"

#include <stdexcept>

namespace mq
{
    BrokerServer::BrokerServer(const std::filesystem::path &data_dir, std::uint16_t port,
                               std::size_t worker_count, std::size_t queue_capacity, bool tcp_no_delay)
        : broker_(data_dir, limits_.max_record_bytes),
          loop_(port, limits_.max_body_bytes, queue_capacity,
                [this](std::uint64_t id) { broker_.releaseAll(id); }, tcp_no_delay),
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
        auto handler = [&broker = broker_, limits = limits_](std::uint64_t connection_id, std::string_view body) {
            return dispatch(broker, connection_id, body, limits);
        };
        dispatchOnce(loop_, pool_, handler, timeout_ms);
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
