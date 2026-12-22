#include "storage/RecordCodec.hpp"
#include <cassert>
#include <stdexcept>

template <typename Error, typename Fn>
void expectError(Fn &&operation)
{
    try
    {
        operation();
    }
    catch (const Error &)
    {
        return;
    }
    assert(false && "Expected exception was not thrown");
}

int main()
{
    using namespace std::string_literals;

    const mq::Record record{0x0102030405060708ULL, 0xffeeddccbbaa9988ULL, {"A\0"s, "\xff\0B"s}};
    const auto expected =
        "\x00\x00\x00\x1d"
        "\x01\x02\x03\x04\x05\x06\x07\x08"
        "\xff\xee\xdd\xcc\xbb\xaa\x99\x88"
        "\x00\x00\x00\x02"
        "A\0"
        "\x00\x00\x00\x03"
        "\xff\0B"s;

    assert(mq::encodeRecord(record, 33) == expected);

    const auto decoded = mq::decodeRecord(expected, 33);
    assert(decoded.offset == record.offset &&
           decoded.timestamp_ms == record.timestamp_ms &&
           decoded.message.key == record.message.key &&
           decoded.message.payload == record.message.payload);

    const auto empty = mq::decodeRecord(mq::encodeRecord({}, 28), 28);
    assert(empty.message.key.empty() && empty.message.payload.empty());

    expectError<std::length_error>([&]
                                   { mq::encodeRecord(record, 32); });
    expectError<std::length_error>([&]
                                   { mq::decodeRecord(expected, 32); });
    expectError<std::length_error>([]
                                   { mq::encodeRecord({}, 27); });

    for (std::size_t n = 0; n < expected.size(); ++n)
    {
        expectError<std::invalid_argument>([&]
                                           { mq::decodeRecord(expected.substr(0, n), 33); });
    }

    expectError<std::invalid_argument>([&]
                                       { mq::decodeRecord(expected + "x", 34); });

    for (auto index : {0, 20, 26})
    {
        auto malformed = expected;
        malformed[index] = '\xff';
        expectError<std::invalid_argument>([&]
                                           { mq::decodeRecord(malformed, 33); });
    }
}
