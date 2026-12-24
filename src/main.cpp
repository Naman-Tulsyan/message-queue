#include "broker/RequestDispatcher.hpp"
#include "network/FrameIO.hpp"

#include <iostream>

int main(int argc, char **argv)
{
    if (argc == 1)
    {
        std::cout << "Message broker development build\n";
        return 0;
    }
    const bool echo = argc == 2 && std::string_view(argv[1]) == "--echo-once";
    const bool serve = argc == 3 && std::string_view(argv[1]) == "--serve-once";
    if (!echo && !serve)
    {
        std::cerr << "Usage: broker [--echo-once | --serve-once DATA_DIR]\n";
        return 1;
    }

    try
    {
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
            while (auto body = mq::receiveFrame(client, limits.max_body_bytes))
            {
                const auto response = mq::dispatch(*broker, *body, limits);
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
