#include "protocol/Record.hpp"

#include <iostream>
#include <string>

int main()
{
    using namespace std::string_literals;

    const mq::Record empty{};
    if (!empty.message.key.empty() || !empty.message.payload.empty())
    {
        std::cerr << "Expected an empty key and payload\n";
        return 1;
    }

    mq::Message input{"a\0b"s, "\0\xff\0"s};
    const mq::Record record{
        .offset = 4'294'967'296ULL,
        .timestamp_ms = 1'700'000'000'123ULL,
        .message = input,
    };
    input.key[0] = 'z';
    input.payload[1] = 'x';

    if (record.message.key != "a\0b"s || record.message.payload != "\0\xff\0"s)
    {
        std::cerr << "Record did not retain its own copy of the binary data\n";
        return 1;
    }
    if (record.offset != 4'294'967'296ULL || record.timestamp_ms != 1'700'000'000'123ULL)
    {
        std::cerr << "Record metadata changed or was truncated\n";
        return 1;
    }
}
