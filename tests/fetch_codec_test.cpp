#include "TestSupport.hpp"
#include "protocol/ProtocolCodec.hpp"

int main()
{
    using namespace std::string_literals;
    using mq::Status;
    constexpr mq::FetchLimits limits{2, 51};
    constexpr std::uint64_t start = 0x100000000ULL;
    const mq::FetchRequest request{42, "g", "t", 258, start, limits};
    const auto wire =
        "\1\4\0\0\0\x2a"
        "\0\0\0\1g\0\0\0\1t"
        "\0\0\1\2\0\0\0\1\0\0\0\0"
        "\0\0\0\2\0\0\0\x33"s;
    const auto encoded = mq::encodeFetchRequest(request, limits);
    assert(encoded == wire);
    const auto decoded = mq::decodeFetchRequest(wire, limits);
    assert(decoded.request_id == 42 && decoded.topic == "t" && decoded.group == "g");
    assert(decoded.start_offset == start && decoded.partition_id == 258);
    assert(decoded.limits.max_records == 2 && decoded.limits.max_bytes == 51);

    const mq::FetchResponse response{42, Status::Ok,
        {{start, 1, {"k", "\0\xff"s}}, {start + 1, start, {}}}, start + 2};
    const auto reply =
        "\1\4\0\0\0\x2a\0\0\0\0\0\2"
        "\0\0\0\1\0\0\0\0" "\0\0\0\0\0\0\0\1" "\0\0\0\1k\0\0\0\2\0\xff"
        "\0\0\0\1\0\0\0\1" "\0\0\0\1\0\0\0\0" "\0\0\0\0\0\0\0\0"
        "\0\0\0\1\0\0\0\2"s;
    const auto bytes = mq::encodeFetchResponse(response, limits);
    assert(bytes == reply);
    const auto batch = mq::decodeFetchResponse(reply, limits);
    assert(batch.request_id == 42 && batch.status == Status::Ok);
    assert(batch.next_offset == start + 2 && batch.records.size() == 2);
    assert(batch.records[0].offset == start && batch.records[0].message.key == "k");
    assert(batch.records[0].message.payload == "\0\xff"s);
    assert(batch.records[1].offset == start + 1 && batch.records[1].timestamp_ms == start);

    const auto empty = mq::encodeFetchResponse({42, Status::Ok, {}, start}, limits);
    const auto end = mq::decodeFetchResponse(empty, limits);
    assert(end.records.empty() && end.next_offset == start);
    const auto error = mq::encodeFetchResponse({42, Status::OffsetOutOfRange, {}, {}}, limits);
    assert(error == "\1\4\0\0\0\x2a\0\6"s);
    const auto failed = mq::decodeFetchResponse(error, limits);
    assert(failed.status == Status::OffsetOutOfRange && !failed.next_offset);

    for (std::size_t n = 0; n < wire.size(); ++n)
        expectError<std::invalid_argument>([&] { mq::decodeFetchRequest(wire.substr(0, n), limits); });
    for (std::size_t n = 0; n < reply.size(); ++n)
        expectError<std::invalid_argument>([&] { mq::decodeFetchResponse(reply.substr(0, n), limits); });
    for (auto index : {1, 6, 11, 28, 32})
    {
        auto bad = wire;
        bad[index] = '\xff';
        expectError<std::invalid_argument>([&] { mq::decodeFetchRequest(bad, limits); });
    }
    for (auto index : {1, 6, 8, 19, 28, 33, 70})
    {
        auto bad = reply;
        bad[index] = '\xff';
        expectError<std::invalid_argument>([&] { mq::decodeFetchResponse(bad, limits); });
    }
    expectError<std::invalid_argument>([&] { mq::encodeFetchRequest(request, {1, 51}); });
    expectError<std::invalid_argument>([&] { mq::encodeFetchRequest({0, "", "t", 0, 0, limits}, limits); });
    expectError<std::invalid_argument>([&] { mq::decodeFetchRequest(wire + "x", limits); });
    expectError<std::invalid_argument>([&] { mq::decodeFetchResponse(error + "x", limits); });
    expectError<std::invalid_argument>([&] { mq::decodeFetchResponse(reply, {1, 51}); });
    expectError<std::length_error>([&] { mq::decodeFetchResponse(reply, {2, 50}); });
    expectError<std::length_error>([&] { mq::encodeFetchResponse(response, {2, 50}); });
    expectError<std::invalid_argument>([&] { mq::encodeFetchResponse({42, Status::Ok, {}, {}}, limits); });
    expectError<std::invalid_argument>([&] { mq::encodeFetchResponse({42, Status::IoError, {}, 0}, limits); });
}
