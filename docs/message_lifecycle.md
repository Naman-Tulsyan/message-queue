# Message lifecycle

This walkthrough follows Linux `broker --serve`. The blocking `--serve-once`
mode calls the same dispatcher on its only thread. It skips epoll, the pool
and both queues.

## Publishing

Suppose `orders` partition 0 already contains offsets 0–3. The producer
submits two messages for the same order. The client waits for a reply
covering offsets 4 and 5. No consumer needs to be connected.

```mermaid
sequenceDiagram
    participant P as Producer
    participant R as Reactor
    participant Q as Task queue
    participant W as Worker
    participant L as Partition and log
    participant A as Response queue
    P->>R: TCP frame with two messages
    R->>R: Assemble frame and check common header
    R->>Q: Submit task with connection ID and owned body
    Q->>W: Pop task
    W->>W: Decode PUBLISH and validate limits
    W->>L: Select orders partition 0 and publish batch
    L->>L: Lock, assign 4 and 5, append, fsync, unlock
    L-->>W: Inclusive range 4 to 5
    W->>A: Push IDs and encoded reply
    W-->>R: Signal eventfd
    R->>A: Drain queued replies
    A-->>R: Response envelopes
    R-->>P: Framed ACK on original connection
```

### Follow the bytes in the code

1. [Producer::publishBatch](../clients/Producer.cpp) calls
   [encodePublishRequest](../src/protocol/ProtocolCodec.cpp).
   [TcpClient::request](../clients/TcpClient.cpp) uses
   [sendFrame](../src/network/FrameIO.cpp) to write a four-byte length and
   the body. A TCP read can return less than either part.
2. [EventLoop::runOnce](../src/network/EventLoop.cpp) calls
   [Connection::readRequest](../src/network/Connection.cpp) on read readiness.
   The connection remembers partial reads. After one complete frame it
   pauses reads until the reply has been sent.
3. [dispatchOnce](../src/network/WorkerDispatch.cpp) checks the version,
   opcode and request ID. It moves the body into a task and calls
   `ThreadPool::trySubmit()`. If the queue is full, the Reactor queues
   `OVERLOADED` directly. That request never reaches storage.
4. A worker runs [dispatch](../src/broker/RequestDispatcher.cpp), decodes
   the full operation and calls `Broker::publishBatch()`. The topic selects
   the [partition](../src/broker/Partition.cpp). Its mutex protects offset
   assignment through [AppendLog::appendBatch](../src/storage/AppendLog.cpp)
   and the flush. Another writer cannot split the range.
5. The worker encodes the reply and pushes a `ResponseEnvelope` into
   [ResponseQueue](../src/concurrency/ResponseQueue.cpp) after releasing
   broker locks. The queue owns the bytes. Writing to `eventfd` wakes
   the **Reactor thread** waiting in epoll. Several signals can merge.
6. The Reactor drains the queue, finds the socket by stable connection ID
   and calls `Connection::queueResponse()` to add the frame length.
   On `EPOLLOUT`, `flushResponse()` resumes from the first unsent byte.
   The client checks the request ID and verifies the returned range.

A lost reply leaves the publish outcome uncertain. An interrupted batch
can leave a complete prefix in the log. Retrying can duplicate records.

## Consuming

The analytics group previously committed next offset 4. It can fetch both
new messages in a single request. Each operation below uses the same TCP,
worker and reply path as publishing.

```mermaid
sequenceDiagram
    participant C as Consumer
    participant B as Broker
    participant G as Assignments and OffsetStore
    participant L as Partition and log
    C->>B: CLAIM analytics, orders, partition 0
    B->>G: Read progress and acquire connection ownership
    B-->>C: Resume at 4
    C->>B: FETCH from 4 with count and byte limits
    B->>G: Check connection owns this group partition
    B->>L: Read contiguous indexed range
    L-->>B: Records 4 and 5
    B-->>C: Two records and local next offset 6
    C->>C: Process both records
    alt Commit acknowledged
        C->>B: COMMIT_OFFSET 6
        B->>G: Check owner, append offset and fsync
        B-->>C: Committed next offset 6
    else Disconnect before sending commit
        B->>G: Release claims and retain offset 4
    end
```

- [Consumer::claim](../clients/Consumer.cpp) sets the local cursor from
  saved progress. A new group starts at zero. A competing connection
  in the same group gets `CLAIM_CONFLICT`.
- `fetch({64, 65536})` asks for up to 64 records within 64 KiB. The
  [indexed read](../src/storage/AppendLog.cpp) stops before a record that
  would exceed the budget. A successful empty response means the reader
  reached the current end. The application decides when to poll again.
- `commit()` sends the current cursor. Process all fetched records first.
  If processing record 5 fails, stop and reclaim from 4. Processing record
  4 twice is possible. Use an idempotent handler for external effects.
- [Broker::commitOffset](../src/broker/Broker.cpp) checks the owner and
  partition end. [OffsetStore](../src/storage/OffsetStore.cpp) rejects
  backward movement. An identical commit succeeds without another write.
  If a reply is lost, reclaim to learn the stored position.
- Explicit `RELEASE` relinquishes one claim. A detected disconnect clears
  the connection's claims. Neither action deletes messages. Another group
  can independently read the same partition.

## Three identifiers to remember

| Identifier | Who assigns it | What it does |
| --- | --- | --- |
| Connection ID | Reactor | Routes a reply and identifies a claim owner, even if a socket descriptor is reused |
| Request ID | Client | Correlates an operation and reply on that connection |
| Record offset | Partition | Identifies a position in one partition across restarts |

The broker stores each group's **next offset** by group, topic and partition.
It reconstructs saved offsets at startup. Live connection ownership disappears
when the broker exits. See the [crash test](testing.md#test-recovery-after-a-broker-process-crash).
