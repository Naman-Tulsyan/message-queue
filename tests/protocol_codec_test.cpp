#include "TestSupport.hpp"
#include "protocol/ProtocolCodec.hpp"

int main()
{
    using namespace std::string_literals;
    using mq::Operation;
    using mq::Status;
    constexpr auto create = Operation::CreateTopic;
    constexpr auto get = Operation::GetMetadata;
    constexpr std::uint32_t id = 0x81abcdef;

    const auto request = "\x01\x01\x81\xab\xcd\xef\0\0\0\3" "abc" "\0\0\1\2"s;
    const auto encoded = mq::encodeRequest({create, id, "abc", 258});
    assert(encoded == request);
    const auto decoded = mq::decodeRequest(request);
    assert(decoded.operation == create && decoded.request_id == id);
    assert(decoded.topic == "abc" && decoded.partition_count == 258);

    const auto response = "\x01\x01\x81\xab\xcd\xef\0\0\0\0\1\2"s;
    const auto success = mq::encodeResponse({create, id, Status::Ok, 258});
    assert(success == response);
    const auto metadata = mq::decodeResponse(response);
    assert(metadata.operation == create && metadata.request_id == id);
    assert(metadata.status == Status::Ok && metadata.partition_count == 258);

    const auto lookup = mq::encodeRequest({get, 0, std::string(255, 'x'), {}});
    const auto query = mq::decodeRequest(lookup);
    assert(query.operation == get && query.topic.size() == 255 && !query.partition_count);
    const auto error = mq::encodeResponse({get, 0, Status::UnknownTopic, {}});
    assert(error == "\1\2\0\0\0\0\0\2"s);
    const auto missing = mq::decodeResponse(error);
    assert(missing.operation == get && missing.request_id == 0);
    assert(missing.status == Status::UnknownTopic && !missing.partition_count);

    for (const auto operation : {create, get, Operation::Publish, Operation::Fetch})
    {
        const auto busy = mq::errorResponse({operation, id}, Status::Overloaded);
        assert(busy.size() == 8 && busy[6] == 0 && busy[7] == 7);
        mq::validateResponseHeader(busy, {operation, id});
    }

    for (std::size_t n = 0; n < request.size(); ++n)
        expectError<std::invalid_argument>([&] { mq::decodeRequest(request.substr(0, n)); });
    for (std::size_t n = 0; n < response.size(); ++n)
        expectError<std::invalid_argument>([&] { mq::decodeResponse(response.substr(0, n)); });

    for (auto index : {0, 1, 6, 10})
    {
        auto bad = request;
        bad[index] = index == 10 ? '\0' : '\xff';
        expectError<std::invalid_argument>([&] { mq::decodeRequest(bad); });
    }
    auto bad_status = response;
    bad_status[6] = 1;
    expectError<std::invalid_argument>([&] { mq::decodeResponse(bad_status); });
    expectError<std::invalid_argument>([&] { mq::decodeRequest(lookup + "x"); });
    expectError<std::invalid_argument>([&] { mq::decodeResponse(error + "x"); });
    expectError<std::invalid_argument>([&] { mq::decodeRequest(request.substr(0, 13) + std::string(4, 0)); });
    expectError<std::invalid_argument>([&] { mq::encodeRequest({get, id, std::string(256, 'x'), {}}); });
    expectError<std::invalid_argument>([&] { mq::encodeRequest({get, id, "a", 1}); });
    expectError<std::invalid_argument>([&] { mq::encodeRequest({create, id, "a", {}}); });
    expectError<std::invalid_argument>([&] { mq::encodeResponse({get, id, Status::Ok, 0}); });
    expectError<std::invalid_argument>([&] { mq::encodeResponse({get, id, Status::IoError, 1}); });
}
