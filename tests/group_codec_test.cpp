#include "TestSupport.hpp"
#include "protocol/ProtocolCodec.hpp"

using namespace std::string_literals;
using mq::Operation;
using mq::Status;

namespace
{
    constexpr std::uint32_t id = 0x81abcdef;
    constexpr std::uint64_t offset = 0x0102030405060708ULL;

    void checkOperation(Operation op, const std::string &prefix)
    {
        const bool commit = op == Operation::CommitOffset;
        const bool release = op == Operation::Release;
        const auto key = "\0\0\0\1g\0\0\0\3abc\x01\x02\x03\x04"s;
        const auto bytes = "\1\2\3\4\5\6\7\x08"s;
        const auto request = prefix + key + (commit ? bytes : ""s);
        const auto response = prefix + "\0\0"s + (release ? ""s : bytes);

        const auto header = mq::decodeRequestHeader(request);
        assert(header.operation == op && header.request_id == id);
        const auto decoded = mq::decodeGroupRequest(request);
        assert(decoded.operation == op && decoded.request_id == id);
        assert(decoded.group == "g" && decoded.topic == "abc" && decoded.partition_id == 0x01020304);
        assert(commit ? decoded.next_offset == offset : !decoded.next_offset);
        const auto encoded = mq::encodeGroupRequest(decoded);
        assert(encoded == request);

        mq::validateResponseHeader(response, header);
        const auto result = mq::decodeGroupResponse(response);
        assert(result.operation == op && result.request_id == id && result.status == Status::Ok);
        assert(release ? !result.next_offset : result.next_offset == offset);
        const auto reply = mq::encodeGroupResponse(result);
        assert(reply == response);

        const auto status = op == Operation::Claim ? Status::ClaimConflict : Status::NotOwner;
        const auto error = mq::errorResponse(header, status);
        const auto expected = prefix + (op == Operation::Claim ? "\0\x08"s : "\0\x09"s);
        assert(error == expected);
        mq::validateResponseHeader(error, header);
        const auto failed = mq::decodeGroupResponse(error);
        assert(failed.status == status && !failed.next_offset);
        const auto busy = mq::errorResponse(header, Status::Overloaded);
        mq::validateResponseHeader(busy, header);

        for (std::size_t n = 0; n < request.size(); ++n)
            expectError<std::invalid_argument>([&] { mq::decodeGroupRequest(request.substr(0, n)); });
        for (std::size_t n = 0; n < response.size(); ++n)
            expectError<std::invalid_argument>([&] { mq::decodeGroupResponse(response.substr(0, n)); });
        expectError<std::invalid_argument>([&] { mq::decodeGroupRequest(request + "x"); });
        expectError<std::invalid_argument>([&] { mq::decodeGroupResponse(response + "x"); });
        expectError<std::invalid_argument>([&] { mq::decodeGroupResponse(error + bytes); });
        for (const auto index : {0, 1, 6, 10, 11, 15})
        {
            auto bad = request;
            bad[index] = (index == 10 || index == 15) ? '\0' : '\xff';
            expectError<std::invalid_argument>([&] { mq::decodeGroupRequest(bad); });
        }
    }
}

int main()
{
    checkOperation(Operation::Claim, "\1\5\x81\xab\xcd\xef"s);
    checkOperation(Operation::CommitOffset, "\1\6\x81\xab\xcd\xef"s);
    checkOperation(Operation::Release, "\1\7\x81\xab\xcd\xef"s);

    const std::string longest(255, 'a');
    for (const std::uint64_t next : {std::uint64_t{0}, UINT64_MAX})
    {
        const auto body = mq::encodeGroupRequest({Operation::CommitOffset, 0, longest, longest, UINT32_MAX, next});
        const auto decoded = mq::decodeGroupRequest(body);
        assert(body.size() == 536 && decoded.partition_id == UINT32_MAX && decoded.next_offset == next);
        const auto reply = mq::encodeGroupResponse({Operation::Claim, 0, Status::Ok, next});
        const auto result = mq::decodeGroupResponse(reply);
        assert(result.next_offset == next);
    }

    for (const mq::GroupRequest &bad : {
             mq::GroupRequest{Operation::CommitOffset, id, "g", "t", 0, {}},
             mq::GroupRequest{Operation::Release, id, "g", "t", 0, 0},
             mq::GroupRequest{Operation::Claim, id, "g", "t", 0, 4},
             mq::GroupRequest{Operation::Claim, id, longest + "x", "t", 0, {}},
             mq::GroupRequest{Operation::Claim, id, "g", "../t", 0, {}},
             mq::GroupRequest{Operation::Fetch, id, "g", "t", 0, {}}})
        expectError<std::invalid_argument>([&] { mq::encodeGroupRequest(bad); });

    for (const mq::GroupResponse &bad : {
             mq::GroupResponse{Operation::Claim, id, Status::Ok, {}},
             mq::GroupResponse{Operation::Release, id, Status::Ok, 0},
             mq::GroupResponse{Operation::CommitOffset, id, Status::NotOwner, 1},
             mq::GroupResponse{Operation::Claim, id, Status::NotOwner, {}},
             mq::GroupResponse{Operation::Release, id, Status::ClaimConflict, {}}})
        expectError<std::invalid_argument>([&] { mq::encodeGroupResponse(bad); });

    expectError<std::invalid_argument>([] { mq::decodeGroupResponse("\1\5\0\0\0\0\0\x09"s); });
    expectError<std::invalid_argument>([] { mq::decodeGroupResponse("\1\7\0\0\0\0\0\x08"s); });
    expectError<std::invalid_argument>([] { mq::decodeRequestHeader("\1\x08\0\0\0\0"s); });
}
