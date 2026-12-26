#include "broker/RequestDispatcher.hpp"
#include "network/FrameIO.hpp"

#include <iostream>

#ifdef __linux__
#include "network/BrokerServer.hpp"

#include <pthread.h>
#include <signal.h>
#include <system_error>
#include <thread>

namespace
{
    int serveConcurrent(const char *data_dir)
    {
        // Workers inherit the mask. Only the sigwait thread consumes stop signals.
        sigset_t signals;
        sigemptyset(&signals);
        sigaddset(&signals, SIGINT);
        sigaddset(&signals, SIGTERM);
        const int error = pthread_sigmask(SIG_BLOCK, &signals, nullptr);
        if (error != 0)
            throw std::system_error(error, std::generic_category(), "pthread_sigmask");

        constexpr std::size_t workers = 4;
        constexpr std::size_t queue_capacity = 64;
        mq::BrokerServer server(data_dir, 0, workers, queue_capacity);
        std::stop_source stop;
        int wait_error = 0;
        std::jthread waiter([&] {
            int signal_number;
            wait_error = sigwait(&signals, &signal_number);
            stop.request_stop();
        });

        bool drained;
        try
        {
            std::cout << "Listening on 127.0.0.1:" << server.port() << std::endl;
            drained = server.run(stop.get_token());
        }
        catch (...)
        {
            // A Reactor failure must also release the thread blocked in sigwait.
            pthread_kill(waiter.native_handle(), SIGTERM);
            throw;
        }
        waiter.join();
        if (wait_error != 0)
            throw std::system_error(wait_error, std::generic_category(), "sigwait");
        if (!drained)
        {
            std::cerr << "Shutdown timed out while draining replies\n";
            return 1;
        }
        return 0;
    }
}
#endif

int main(int argc, char **argv)
{
    if (argc == 1)
    {
        std::cout << "Message broker development build\n";
        return 0;
    }
    const bool echo = argc == 2 && std::string_view(argv[1]) == "--echo-once";
    const bool serve = argc == 3 && std::string_view(argv[1]) == "--serve-once";
    try
    {
#ifdef __linux__
        if (argc == 3 && std::string_view(argv[1]) == "--serve")
            return serveConcurrent(argv[2]);
#endif
        if (!echo && !serve)
        {
            std::cerr << "Usage: broker [--echo-once | --serve-once DATA_DIR"
#ifdef __linux__
                      << " | --serve DATA_DIR"
#endif
                      << "]\n";
            return 1;
        }

        const mq::DispatchLimits limits;
        std::optional<mq::Broker> broker;
        if (serve)
            broker.emplace(argv[2], limits.max_record_bytes);

        mq::TcpServer server;
        std::cout << "Listening on 127.0.0.1:" << server.port() << std::endl;
        auto client = server.accept();
        if (echo)
        {
            char buffer[4096];
            while (const auto count = client.receive(buffer))
                client.sendAll({buffer, count});
        }
        else
        {
            // This broker instance serves exactly one connection before exiting.
            constexpr std::uint64_t connection_id = 1;
            while (auto body = mq::receiveFrame(client, limits.max_body_bytes))
            {
                const auto response = mq::dispatch(*broker, connection_id, *body, limits);
                mq::sendFrame(client, response, limits.max_body_bytes);
            }
        }
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
