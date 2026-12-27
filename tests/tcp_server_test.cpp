#include "TestSupport.hpp"
#include "network/TcpServer.hpp"

#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <system_error>

int main()
{
    using namespace std::string_literals;
    mq::TcpServer server;
    assert(server.port() != 0);
    expectError<std::system_error>([&] { mq::TcpServer duplicate(server.port()); });

    // connect can finish before accept because the listener queues connections.
    for (const auto &payload : {""s, "a\0b\xff"s, "second connection"s})
    {
        const int client = ::socket(AF_INET, SOCK_STREAM, 0);
        assert(client >= 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(server.port());
        const auto result = ::connect(client, reinterpret_cast<sockaddr *>(&address), sizeof(address));
        assert(result == 0);

        {
            auto peer = server.accept();
            auto noDelay = [&] {
                int value = 0;
                socklen_t length = sizeof(value);
                const auto status = ::getsockopt(peer.nativeHandle(), IPPROTO_TCP, TCP_NODELAY, &value, &length);
                assert(status == 0);
                return value;
            };
            const auto initial = noDelay();
            assert(initial == 0);
            peer.enableNoDelay();
            const auto enabled = noDelay();
            assert(enabled != 0); // A platform may return a flag bit instead of 1.
            expectError<std::invalid_argument>([&] { peer.receive({}); });
            for (const char byte : payload)
            {
                const auto sent = ::send(client, &byte, 1, 0);
                assert(sent == 1);
            }
            const auto finished = ::shutdown(client, SHUT_WR);
            assert(finished == 0);

            char buffer[2];
            while (const auto count = peer.receive(buffer))
                peer.sendAll({buffer, count});
        }

        std::string reply;
        char buffer[3];
        while (true)
        {
            const auto count = ::recv(client, buffer, sizeof(buffer), 0);
            assert(count >= 0);
            if (count == 0)
                break;
            reply.append(buffer, count);
        }
        ::close(client);
        assert(reply == payload);
    }
}
