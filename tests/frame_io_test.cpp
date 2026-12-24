#include "TestSupport.hpp"
#include "network/FrameIO.hpp"

#include <netinet/in.h>
#include <sys/socket.h>
#include <thread>

namespace
{
    // Send raw wire bytes so encoder and decoder mistakes cannot cancel out.
    void exchange(mq::TcpServer &server, std::string_view bytes, auto check, bool fragmented = false)
    {
        const int client = ::socket(AF_INET, SOCK_STREAM, 0);
        assert(client >= 0);
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        address.sin_port = htons(server.port());
        const auto result = ::connect(client, reinterpret_cast<sockaddr *>(&address), sizeof(address));
        assert(result == 0);
        auto peer = server.accept();
        std::thread writer([&] {
            while (!bytes.empty())
            {
                const auto sent = ::send(client, bytes.data(), fragmented ? 1 : bytes.size(), 0);
                assert(sent > 0);
                bytes.remove_prefix(sent);
            }
            const auto finished = ::shutdown(client, SHUT_WR);
            assert(finished == 0);
        });
        check(peer, client);
        writer.join();
        ::close(client);
    }
}

int main()
{
    using namespace std::string_literals;
    mq::TcpServer server;
    const auto body = "A\0\xff"s;
    const auto frame = "\0\0\0\3"s + body;
    const auto pair = frame + "\0\0\0\1Z"s;
    exchange(server, frame, [&](mq::TcpConnection &peer, int) {
        const auto received = mq::receiveFrame(peer, 3);
        assert(received == body);
    }, true);
    exchange(server, pair, [&](mq::TcpConnection &peer, int client) {
        const auto first = mq::receiveFrame(peer, 3);
        const auto second = mq::receiveFrame(peer, 3);
        const auto end = mq::receiveFrame(peer, 3);
        assert(first == body && second == "Z" && !end);

        expectError<std::invalid_argument>([&] { mq::sendFrame(peer, "", 3); });
        expectError<std::length_error>([&] { mq::sendFrame(peer, body, 2); });
        mq::sendFrame(peer, body, 3);
        std::string reply(frame.size(), '\0');
        const auto count = ::recv(client, reply.data(), reply.size(), MSG_WAITALL);
        assert(count == static_cast<ssize_t>(frame.size()) && reply == frame);
    });

    for (std::size_t cut = 1; cut < frame.size(); ++cut)
    {
        exchange(server, frame.substr(0, cut), [](mq::TcpConnection &peer, int) {
            expectError<std::runtime_error>([&] { mq::receiveFrame(peer, 3); });
        });
    }
    exchange(server, "\0\0\0\0"s, [](mq::TcpConnection &peer, int) {
        expectError<std::invalid_argument>([&] { mq::receiveFrame(peer, 3); });
    });
    exchange(server, "\xff\xff\xff\xff"s, [](mq::TcpConnection &peer, int) {
        expectError<std::length_error>([&] { mq::receiveFrame(peer, 3); });
    });
}
