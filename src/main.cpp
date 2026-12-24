#include "network/TcpServer.hpp"

#include <iostream>

int main(int argc, char **argv)
{
    if (argc == 1)
    {
        std::cout << "Message broker development build\n";
        return 0;
    }
    if (argc != 2 || std::string_view(argv[1]) != "--echo-once")
    {
        std::cerr << "Usage: broker [--echo-once]\n";
        return 1;
    }

    try
    {
        mq::TcpServer server;
        std::cout << "Listening on 127.0.0.1:" << server.port() << std::endl;
        auto client = server.accept();
        char buffer[4096];
        while (const auto count = client.receive(buffer))
            client.sendAll({buffer, count});
    }
    catch (const std::exception &error)
    {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
