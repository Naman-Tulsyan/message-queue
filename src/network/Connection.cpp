#include "network/Connection.hpp"

#include <stdexcept>
#include <utility>

namespace mq
{
    Connection::Connection(std::uint64_t id, TcpConnection socket, std::uint32_t max_body_bytes)
        : id_(id), socket_(std::move(socket)), max_body_bytes_(max_body_bytes)
    {
        if (max_body_bytes == 0)
            throw std::invalid_argument("Frame limit must be positive");
    }

    std::optional<std::string> Connection::readRequest()
    {
        if (state_ != State::Reading)
            throw std::logic_error("Connection is not ready for another request");

        while (header_done_ < header_.size())
        {
            const auto count = socket_.tryReceive(std::span(header_).subspan(header_done_));
            if (!count)
                return std::nullopt;
            if (*count == 0)
            {
                if (header_done_ != 0)
                    throw std::runtime_error("Truncated frame header");
                state_ = State::PeerClosed;
                return std::nullopt;
            }
            header_done_ += *count;
        }

        if (body_.empty())
            body_.resize(decodeFrameHeader(header_, max_body_bytes_));

        while (body_done_ < body_.size())
        {
            const auto count = socket_.tryReceive(std::span(body_).subspan(body_done_));
            if (!count)
                return std::nullopt;
            if (*count == 0)
                throw std::runtime_error("Truncated frame body");
            body_done_ += *count;
        }

        state_ = State::AwaitingResponse;
        return std::move(body_);
    }

    void Connection::queueResponse(std::string body)
    {
        if (state_ != State::AwaitingResponse)
            throw std::logic_error("No request awaiting a response");

        header_ = encodeFrameHeader(body.size(), max_body_bytes_);
        body_ = std::move(body);
        header_done_ = body_done_ = 0;
        state_ = State::Writing;
    }

    void Connection::flushResponse()
    {
        if (state_ != State::Writing)
            throw std::logic_error("No pending response");

        auto sendRemaining = [this](std::string_view bytes, std::size_t &done) {
            while (done < bytes.size())
            {
                const auto count = socket_.trySend(bytes.substr(done));
                if (!count)
                    return false;
                done += *count;
            }
            return true;
        };

        if (!sendRemaining({header_.data(), header_.size()}, header_done_) ||
            !sendRemaining(body_, body_done_))
            return;

        body_.clear();
        header_done_ = body_done_ = 0;
        state_ = State::Reading;
    }
}
