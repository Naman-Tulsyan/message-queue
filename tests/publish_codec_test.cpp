#include "TestSupport.hpp"
#include "protocol/ProtocolCodec.hpp"

int main()
{
    using namespace std::string_literals;
    using mq::Status;
    constexpr mq::PublishLimits limits{39, 2, 4};
    const mq::PublishRequest request{42, "t", 258, {{"k\0"s, "\xffz"s}, {"", ""}}};
    const auto wire =
        "\1\3\0\0\0\x2a"          // Version, PUBLISH, request ID
        "\0\0\0\1t\0\0\1\2"      // Topic and partition
        "\0\0\0\2"                 // Message count
        "\0\0\0\2k\0\0\0\0\2\xffz"
        "\0\0\0\0\0\0\0\0"s;

    const auto encoded = mq::encodePublishRequest(request, limits);
    assert(encoded == wire);
    const auto decoded = mq::decodePublishRequest(wire, limits);
    assert(decoded.request_id == 42 && decoded.topic == "t" && decoded.partition_id == 258);
    assert(decoded.messages.size() == 2);
    assert(decoded.messages[0].key == "k\0"s && decoded.messages[0].payload == "\xffz"s);
    assert(decoded.messages[1].key.empty() && decoded.messages[1].payload.empty());

    for (std::size_t n = 0; n < wire.size(); ++n)
        expectError<std::invalid_argument>([&] { mq::decodePublishRequest(wire.substr(0, n), limits); });
    for (auto index : {0, 1, 6, 15, 19, 25})
    {
        auto bad = wire;
        bad[index] = '\xff';
        expectError<std::invalid_argument>([&] { mq::decodePublishRequest(bad, limits); });
    }
    for (mq::PublishLimits small : {mq::PublishLimits{38, 2, 4}, mq::PublishLimits{39, 2, 3}})
    {
        expectError<std::length_error>([&] { mq::encodePublishRequest(request, small); });
        expectError<std::length_error>([&] { mq::decodePublishRequest(wire, small); });
    }
    expectError<std::invalid_argument>([&] { mq::encodePublishRequest({1, "t", 0, {}}, limits); });
    expectError<std::invalid_argument>([&] { mq::encodePublishRequest(request, {39, 1, 4}); });
    expectError<std::invalid_argument>([&] { mq::decodePublishRequest(wire, {39, 1, 4}); });
    expectError<std::invalid_argument>([&] { mq::decodePublishRequest(wire + "x", {40, 2, 4}); });
    expectError<std::invalid_argument>([&] { mq::decodeRequest(wire); });

    constexpr mq::OffsetRange range{0x100000000ULL, 0x100000001ULL};
    const auto ack = "\1\3\0\0\0\x2a\0\0\0\0\0\1\0\0\0\0\0\0\0\1\0\0\0\1"s;
    const auto success = mq::encodePublishResponse({42, Status::Ok, range});
    assert(success == ack);
    const auto response = mq::decodePublishResponse(ack);
    assert(response.request_id == 42 && response.status == Status::Ok && response.offsets);
    assert(response.offsets->first == range.first && response.offsets->last == range.last);
    for (std::size_t n = 0; n < ack.size(); ++n)
        expectError<std::invalid_argument>([&] { mq::decodePublishResponse(ack.substr(0, n)); });

    const auto error = mq::encodePublishResponse({42, Status::UnknownPartition, {}});
    assert(error == "\1\3\0\0\0\x2a\0\5"s);
    const auto failure = mq::decodePublishResponse(error);
    assert(failure.status == Status::UnknownPartition && !failure.offsets);
    expectError<std::invalid_argument>([&] { mq::decodePublishResponse(error + "x"); });
    expectError<std::invalid_argument>([&] { mq::encodePublishResponse({42, Status::Ok, {}}); });
    expectError<std::invalid_argument>([&] { mq::encodePublishResponse({42, Status::IoError, range}); });
    auto reversed = ack;
    reversed[15] = 2;
    expectError<std::invalid_argument>([&] { mq::decodePublishResponse(reversed); });
}
