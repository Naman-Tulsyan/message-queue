#include "network/WorkerDispatch.hpp"
#include "protocol/ProtocolCodec.hpp"

#include <stdexcept>
#include <utility>

namespace mq
{
    void dispatchOnce(EventLoop &loop, ThreadPool &pool, const RequestHandler &handler, int timeout_ms)
    {
        const auto limit = loop.maxBodyBytes();
        if (!handler || limit < 8)
            throw std::invalid_argument("Dispatch requires a handler and room for a response header");

        for (auto &frame : loop.runOnce(timeout_ms))
        {
            const auto id = frame.connection_id;
            RequestHeader header;
            try
            {
                header = decodeRequestHeader(frame.body);
            }
            catch (const std::invalid_argument &)
            {
                // Without a valid operation and ID we cannot correlate an error reply.
                loop.closeConnection(id);
                continue;
            }

            ThreadPool::Task task([id, header, limit, handler, body = std::move(frame.body),
                                   &responses = loop.responses()] {
                std::string reply;
                try
                {
                    reply = handler(id, body);
                    validateResponseHeader(reply, header);
                    if (reply.size() > limit)
                        throw std::length_error("Response exceeds frame limit");
                }
                catch (...)
                {
                    // A failed task must not leave this connection waiting forever.
                    reply = errorResponse(header, Status::IoError);
                }
                // Shutdown closes the queue and releases workers waiting for space.
                (void)responses.push({id, header.request_id, std::move(reply)});
            });

            // Rejected tasks never ran. The Reactor can answer without waiting for a worker.
            if (pool.trySubmit(std::move(task)) != PushResult::Accepted)
                loop.queueResponse(id, errorResponse(header, Status::Overloaded));
        }
    }
}
