#include "TestSupport.hpp"
#include "clients/TcpClient.hpp"
#include "network/FrameIO.hpp"
#include "protocol/ProtocolCodec.hpp"

#include <thread>

namespace
{
    constexpr auto get = mq::Operation::GetMetadata;
    constexpr std::uint32_t limit = 64;

    template <typename Error>
    void expectFailure(const std::string &request, auto reply)
    {
        mq::TcpServer server;
        mq::TcpClient client(server.port(), limit);
        std::thread broker([&] {
            auto peer = server.accept();
            const auto received = mq::receiveFrame(peer, limit);
            assert(received == request);
            reply(peer);
        });
        expectError<Error>([&] { client.request(request); });
        expectError<std::logic_error>([&] { client.request(request); });
        broker.join();
    }
}

int main()
{
    const auto request = mq::encodeRequest({get, 42, "orders", {}});
    const auto valid = mq::encodeResponse({get, 42, mq::Status::Ok, 3});
    {
        mq::TcpServer server;
        mq::TcpClient client(server.port(), limit);
        // Local validation failures leave the stream untouched.
        expectError<std::length_error>([&] { client.request(std::string(limit + 1, 'x')); });
        expectError<std::invalid_argument>([&] { client.request("bad"); });
        std::thread broker([&] {
            auto peer = server.accept();
            const auto received = mq::receiveFrame(peer, limit);
            assert(received == request);
            mq::sendFrame(peer, valid, limit);
        });
        const auto response = client.request(request);
        assert(response == valid);
        broker.join();
    }

    const auto wrong_id = mq::encodeResponse({get, 43, mq::Status::Ok, 3});
    const auto wrong_op = mq::encodeResponse({mq::Operation::CreateTopic, 42, mq::Status::Ok, 3});
    auto bad_status = valid;
    bad_status[7] = '\x7f';
    auto bad_version = valid;
    bad_version[0] = 2;
    for (const auto &bad : {wrong_id, wrong_op, bad_status, bad_version, valid.substr(0, 7)})
    {
        expectFailure<std::invalid_argument>(request, [&](auto &peer) {
            mq::sendFrame(peer, bad, limit);
        });
    }

    expectFailure<std::runtime_error>(request, [](auto &) {});
    expectFailure<std::runtime_error>(request, [](auto &peer) {
        peer.sendAll(std::string_view("\0\0\0\x08x", 5));
    });
    expectFailure<std::length_error>(request, [](auto &peer) {
        peer.sendAll(std::string_view("\0\0\0\x41", 4));
    });
}
