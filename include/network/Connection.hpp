#pragma once

#include "network/FrameIO.hpp"

namespace mq
{
    // Owned by the event loop. Only one request may be in flight.
    class Connection
    {
    public:
        enum class State { Reading, AwaitingResponse, Writing, PeerClosed };

        Connection(std::uint64_t id, TcpConnection socket, std::uint32_t max_body_bytes);

        std::uint64_t id() const noexcept { return id_; }
        int nativeHandle() const noexcept { return socket_.nativeHandle(); } // returns fd_ of TcpConnection
        State state() const noexcept { return state_; }

        // An empty result means either more bytes are needed or the peer closed.
        [[nodiscard]] std::optional<std::string> readRequest();
        void queueResponse(std::string body);
        void flushResponse();

    private:
        std::uint64_t id_;
        TcpConnection socket_;
        std::uint32_t max_body_bytes_;
        State state_ = State::Reading;
        FrameHeader header_{};
        std::string body_;
        std::size_t header_done_ = 0;
        std::size_t body_done_ = 0;
    };
}
