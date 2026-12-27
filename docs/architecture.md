# Architecture

## Partition API (Phase 3.1)

Each [Partition](../include/broker/Partition.hpp) owns one AppendLog and a
mutex. Construct it with a log path and a maximum encoded record size.
`publish(message)` takes the next offset from the log, adds the current Unix
time in milliseconds and returns the offset after the append succeeds.
Reopening the log restores the next offset. Timestamps can repeat or move
backward, so offsets define the order.

`fetch(offset)` returns one record without advancing any consumer state.
At the next offset it returns `std::nullopt`, so a caller can poll again.
Beyond that offset it throws `std::out_of_range`. Both operations hold the
partition mutex during file I/O. A slow flush can delay readers of that
partition, while other partitions have independent locks.

## Topic API (Phase 3.2)

[Topic](../include/broker/Topic.hpp) takes a trusted data directory, a topic
name, a positive partition count and a maximum encoded record size. Each
partition opens its own log under
`topics/<name>/partition-<id>/00000000000000000000.log`. A name must be a
single Linux directory component. Empty names, `.`, `..`, slashes and NUL
bytes are rejected. Keep the storage tree under the broker's control.

`publish(id, message)` and `fetch(id, offset)` route directly to the selected
partition. IDs start at zero. Invalid IDs throw `std::out_of_range`.
Each partition has its own offsets and mutex. The fixed vector owns each
partition through a unique pointer so its mutex stays in place.

When using Topic directly, provide the original name, count and settings.
Broker restores the name and count automatically from its metadata log.

## Broker registry (Phase 3.3)

[Broker](../include/broker/Broker.hpp) owns an in-memory topic registry.
`createTopic(name, count)` reserves the name under a mutex, then opens the
topic's logs outside the lock. A duplicate creation throws `std::invalid_argument`.
Only a fully initialized topic becomes available. Failed initialization
releases the reservation for retry and may leave files on disk.

`partitionCount(name)`, `publish(name, id, message)` and `fetch(name, id, offset)`
look up the topic by name. Missing topics and topics still opening throw
`std::out_of_range`. Lookup copies a shared pointer under the registry lock
so the topic stays alive while the operation runs with the lock released.
The partition mutex still protects offset assignment, append and fetch.

## Broker restart (Phase 3.4)

After opening the partitions, the creator appends the topic name and count
to [the metadata log](protocol.md#topic-metadata). A separate mutex serializes
metadata offset assignment and append. The registry exposes the topic only
after the append succeeds. If a write or flush fails, reopen the broker to
recover before retrying. A complete entry may have reached disk.

The Broker constructor replays registrations, opens each existing partition
and rebuilds its index before accepting calls. Duplicate names, malformed
counts and missing registered logs stop startup. The data directory must be
under the broker's control. Startup scans all logs, so its cost grows with
the amount of retained data.

## Blocking TCP baseline (Phase 4.1)

[TcpServer](../include/network/TcpServer.hpp) owns an IPv4 loopback listener.
Port zero asks the OS for an available port. Each blocking `accept()` returns
a TcpConnection that owns the accepted socket. Closing the connection leaves
the listener available for another accept. Both types close their descriptors
on destruction and disallow copying.

`receive` reads up to the caller's buffer size and returns zero on orderly
end of stream. `sendAll` retries short writes until it sends the entire buffer
or encounters an error. The `--echo-once` demo serves one connection with a
4096-byte buffer. An idle client can block it indefinitely.

## Blocking frame I/O (Phase 4.2)

[FrameIO](../include/network/FrameIO.hpp) wraps a TcpConnection with a
[length-prefixed frame](protocol.md#tcp-wire-framing). The reader limits each
receive to the remaining bytes of the current prefix or body. The next frame
stays in the socket buffer until the next call. One writer must finish a
frame before another writer uses the same connection.

## Protocol codec (Phase 4.3)

[ProtocolCodec](../include/protocol/ProtocolCodec.hpp) converts CREATE_TOPIC,
GET_METADATA, PUBLISH and FETCH requests and responses to and from binary frame
bodies independently of sockets and storage. PUBLISH and FETCH support
bounded arrays on the wire and in the broker API. The echo demo uses raw bytes.

## Blocking broker dispatch (Phase 4.4)

In `--serve-once` mode the executable opens the broker before listening.
It reads one frame, calls [dispatch](../src/broker/RequestDispatcher.cpp)
and sends the response before reading again. The dispatcher works on frame
bodies and has no socket state. It checks the common header, selects the
operation codec, calls the broker and encodes a response with the same ID.
The server handles one connection and runs disk I/O on the calling thread.
Linux `--serve` uses the same dispatcher on worker threads.

## Blocking TCP client (Phase 4.5a)

[TcpClient](../include/clients/TcpClient.hpp) owns one loopback connection.
Call `request` serially with an encoded body. The default body limit is
1 MiB in both directions. FrameIO sends and receives one frame. The client
checks the response version, operation, request ID and status code. The
caller uses the operation-specific decoder for the rest of the response.

An oversized outgoing body or invalid request header fails before sending.
A valid broker error reply leaves the connection usable. Once sending begins,
an I/O failure, invalid frame or mismatched response header closes the socket.
The caller must construct a new client. There is no automatic retry because
a publish may already have succeeded. Calls block without a timeout.

## Single-message producer (Phase 4.5b)

[Producer](../include/clients/Producer.hpp) borrows a TcpClient. Calls on
the same connection must be serialized. The caller can pick the partition
or use the message key.
Each producer numbers requests starting at one and encodes messages
using the client's frame limit. A local encoding failure consumes no ID.
The broker enforces its own record and fetch size limits.

TcpClient validates the reply header. Producer decodes the acknowledgment
and requires identical first and last offsets for a single message. Broker
errors carry a status and no offset. A missing or malformed acknowledgment
leaves the publish outcome uncertain, so the producer does not retry.

## Batch publishing (Phase 7.3)

`Producer::publishBatch(topic, partition, messages)` sends one PUBLISH
frame. It verifies that the inclusive offset range has exactly as many
entries as the request. The single-message API uses the same path.
The dispatcher validates the entire frame before passing the messages
through Broker and Topic to one Partition.

The partition holds its mutex while assigning contiguous offsets, giving
the records a common timestamp, and calling `AppendLog::appendBatch()`.
The log assembles the encoded records in one buffer and prepares the index
entries before writing. The ordinary record format stays unchanged. A
successful write loop and one successful fsync precede the ACK. Larger
batches hold the partition lock longer and require extra buffer space.

On write or flush failure the log restores its previous in-memory index
and refuses further appends until reopened. Recovery retains complete
records and truncates a valid incomplete tail. A failed batch can therefore
leave some or all of its records on disk. Retrying can duplicate them.

## Producer metadata discovery (Phase 4.6)

`publish(topic, message)` looks up the partition count with GET_METADATA
and applies the [key routing rule](protocol.md#key-routing). A successful
lookup replaces the producer's single cached topic. This saves a round trip
for repeated publishes to one topic and bounds memory. Alternating topics
requires fresh lookups. A failed lookup returns its status without publishing.
An explicit partition bypasses discovery. UNKNOWN_TOPIC and UNKNOWN_PARTITION
on publish clear a matching cache entry. The next keyed call can refresh it.
No failed publish is automatically retried.

## Consumer read position (Phase 4.5c)

[Consumer](../include/clients/Consumer.hpp) borrows a TcpClient and keeps a
local next fetch offset for one group, topic and partition. A successful
`claim()` restores the committed offset, initially zero. Calls sharing a connection must be serialized.
`fetch()` requests one record and reserves 20 bytes of the client's frame
limit for the response header, count and next offset. `fetch(FetchLimits)`
accepts tighter byte budgets and explicit record counts. Both server modes
return up to 256 records per request.

The codec checks continuity within the batch. Consumer verifies that the
first record matches the requested offset, or that an empty response repeats
that offset. Only a validated success updates the local position. A broker
error, malformed reply or transport failure leaves it unchanged. Fetching
does not acknowledge processing. Call `commit()` after processing everything
fetched so far. The client checks that the broker echoes the requested next
offset. Calling `claim()` again resets the cursor to committed progress.
`release()` gives up ownership without committing.

## Batch fetching (Phase 7.4)

After checking ownership, the dispatcher calls `fetchBatch()` through Broker,
Topic and Partition. The partition holds its mutex while `AppendLog::readBatch()`
walks the in-memory offset index and reads the selected range. Each stored
record occupies four bytes more than its FETCH encoding because the log
includes a length prefix. The index lets the broker stop before reading a
record that would exceed the remaining budget.

The log reads the contiguous range into one buffer, retries short reads,
and decodes each indexed slice in order. The dispatcher advances the next
offset by the returned count. The partition lock is released before response
encoding. Larger batches share one round trip and hold the lock longer.
The count and byte limits bound this work.

## Bounded queue (Phase 5.1)

[BlockingQueue<T>](../include/concurrency/BlockingQueue.hpp) holds a fixed
positive number of items in FIFO order. The capacity counts items, so frame
and message byte limits still matter. The queue is tested in isolation.
The blocking TCP server does not use it yet.

| Operation | Open queue | After shutdown |
| --- | --- | --- |
| `tryPush` | Returns Accepted or Full immediately after acquiring the mutex | Closed |
| `push` | Waits for space and returns Accepted | Closed |
| `tryPop` | Removes the oldest item or returns an empty optional | Drains remaining items, then returns empty |
| `pop` | Waits for an item and removes it | Drains remaining items, then returns empty |

A single mutex protects the queue and closed flag. Waiting releases the mutex
and rechecks the predicate after reacquiring it. Each successful push wakes
one reader and each pop wakes one writer. The try operations can briefly wait
for the mutex but never wait for data or space. The future Reactor can use
them to handle overload without waiting for worker progress.

Rejected pushes leave the supplied object untouched. Items must have a
nonthrowing move constructor so a pop can safely transfer ownership.
Shutdown is idempotent and wakes both sets of waiters. The owner must call
`shutdown()`, join all threads using the queue, then destroy it.

## Worker pool (Phase 5.2)

[ThreadPool](../include/concurrency/ThreadPool.hpp) owns a bounded queue and
a fixed number of threads. Each worker sleeps in `pop()` until a task arrives
or the queue closes. Tasks execute outside the queue mutex. FIFO removal
does not guarantee completion order across workers.

Submit a fresh `std::packaged_task<void()>` with `trySubmit(std::move(task))`.
Accepted transfers ownership. Full and Closed leave the task with the caller.
Obtain the future before submission to observe completion or exceptions with
`get()`. Exceptions from a task are stored in its future, so the worker can
continue. A discarded future leaves those exceptions unobserved.

An external owner calls `shutdown()` or destroys the pool. Closing the queue
rejects new tasks and wakes idle workers. Workers finish accepted tasks before
the owner joins them. Concurrent shutdown calls share one join sequence.
A worker calling shutdown on its own pool gets a logic error. Tasks must
eventually return because shutdown waits for them and does not cancel them.
Keep captured objects alive until their tasks finish.

## Non-blocking sockets (Phase 5.3)

`TcpServer(0, SocketMode::NonBlocking)` binds a loopback listener on an
OS-selected port. The implementation uses `fcntl` to preserve existing
flags and set `O_NONBLOCK` on both the listener and each accepted socket.
On Linux, accepted sockets do not inherit that flag. The default mode stays
blocking for existing clients, FrameIO and the single-client CLI modes.

| Operation | Progress | Would block |
| --- | --- | --- |
| `tryAccept()` | A move-only TcpConnection owning the accepted socket | Empty optional |
| `tryReceive(buffer)` | Byte count, with zero indicating EOF | Empty optional |
| `trySend(bytes)` | Number of bytes accepted by the kernel | Empty optional |

The try operations retry interrupted calls and translate `EAGAIN` or
`EWOULDBLOCK` into an empty optional. Other socket failures raise
`std::system_error`. Calling a blocking operation on a non-blocking socket
or vice versa raises `std::logic_error`. The descriptor from `nativeHandle()`
is borrowed. Only the owning object closes it.

The Reactor retains incomplete frames and unsent bytes between
readiness events. After a short write it advances by the returned byte count.
On would-block it waits for readiness before trying again.

## Linux readiness notifications (Phase 5.4a)

[Epoll](../include/network/Epoll.hpp) owns an epoll descriptor and borrows
the sockets passed to `add`, `modify` and `remove`. Each registration carries
a caller-supplied 64-bit ID in `event.data.u64`. The Reactor assigns
stable IDs so that reuse of a file descriptor cannot redirect old
work to a new connection.

The test uses level-triggered readiness. Unread bytes keep generating
`EPOLLIN`. Enable `EPOLLOUT` only while waiting to send, since a writable
socket can otherwise keep the loop awake. `EPOLLRDHUP` indicates that the
peer closed its write side. Drain remaining bytes before treating a zero
read as EOF. Handle `EPOLLERR` and `EPOLLHUP` even when not requested.

`wait(timeout_ms)` returns up to 64 events in a borrowed span valid until
the next wait or destruction. This batch size does not limit the number of
registered sockets. A timeout of zero polls once and the default of -1
waits indefinitely. Interrupted finite waits use the remaining time.

## Per-connection frame I/O (Phase 5.4b)

`Connection` owns a non-blocking `TcpConnection` and carries a caller-assigned
64-bit ID. It reuses one bounded body buffer and a four-byte header for both
directions. Blocking and non-blocking I/O share the same frame length checks.

1. In `Reading`, call `readRequest()` on read readiness. It saves partial
   header and body progress when the socket would block. EOF between frames
   sets `PeerClosed`. Discard the connection on a malformed or truncated frame.
2. A complete request moves out of the buffer and sets `AwaitingResponse`.
   Later requests stay in the kernel receive buffer until the reply is sent.
3. `queueResponse()` sets `Writing`. Call `flushResponse()` to send the reply.
   If it would block, resume on write readiness from the first unsent byte.
   Once the entire frame is sent, the connection returns to `Reading`.

## Linux Reactor loop (Phase 5.4c)

[EventLoop](../include/network/EventLoop.hpp) owns the listener, epoll
descriptor and live connections. Call `runOnce(timeout_ms)` repeatedly on
one thread. Each call processes one readiness batch and returns complete
request bodies paired with their connection IDs. An empty result can mean
the loop accepted a client, made partial progress or timed out.

The listener uses ID zero. Each batch accepts at most one client so that
existing clients get a turn even during a burst of new connections.
Level-triggered epoll reports the listener again while more clients wait.

After a complete request, the loop pauses reads on that socket. Call
`queueResponse(id, body)` on the same thread to enable write notifications.
Once the reply is sent, the loop switches back to read notifications.
Malformed frames and socket errors remove only the affected client.
A response for a removed ID returns false.

## Worker response queue (Phase 5.5a)

[ResponseQueue](../include/concurrency/ResponseQueue.hpp) combines a bounded
`BlockingQueue<ResponseEnvelope>` with a non-blocking Linux `eventfd`.
Each envelope owns a connection ID, request ID and encoded response body.
The body follows the existing dispatcher format and excludes the frame length.
The queue limits both item count and individual body size.

Workers release broker locks before calling `push()`, which waits for space.
An accepted push signals the descriptor after inserting the response.
The consumer watches for `EPOLLIN` and calls `drain()`. This clears the
counter first so a concurrent push can trigger another wakeup. A batch
contains at most the queue capacity, giving other sockets a turn. Multiple
signals can merge, and a wakeup can yield an empty batch.

Call `shutdown()` before joining workers if the consumer stops draining.
This releases blocked producers, signals the consumer and preserves queued
responses. Join all users before destroying the queue. The standalone test
uses the worker pool and epoll directly.

## Worker replies through the Reactor (Phase 5.5b)

`EventLoop` owns the response queue. Its third constructor argument sets
the queue capacity (default 64 replies). The queue and sockets share the
same body size limit. Epoll ID 0 identifies the listener, ID 1 identifies
the queue's eventfd and client IDs start at 2.

1. Give a worker a reference to `loop.responses()`. Its `push()` stores the
   reply and signals eventfd, waking the thread waiting in `runOnce()`.
2. That thread calls `drain()`, then `queueResponse()` for each envelope.
   With one outstanding request per socket, the connection ID selects the
   destination. The loop leaves the encoded body untouched and does not
   validate the protocol request ID. Replies for removed IDs are ignored.
3. On a subsequent `EPOLLOUT`, the Reactor calls `flushResponse()` and
   resumes reads when the reply is fully sent.

When stopping, call `loop.responses().shutdown()` before joining
workers and destroying the loop. An empty shutdown wakeup lets `runOnce()`
return. The caller controls whether to run another iteration.

## Automatic worker dispatch (Phase 5.5c)

Call [dispatchOnce](../src/network/WorkerDispatch.cpp) repeatedly on the
Reactor thread. It calls `EventLoop::runOnce()` and checks each request's
common header. An invalid header closes that connection. Each task owns
its frame body, connection ID, decoded header and a copy of the handler.
The handler receives the connection ID and a temporary view of the body. Any shared resources
it captures must be safe for concurrent access and outlive the pool's tasks.

`ThreadPool::trySubmit()` either accepts the task or returns immediately
when the queue is full or closed. On rejection the Reactor queues a
correlated OVERLOADED reply directly, keeping memory bounded and leaving
the socket available for a later retry.

The worker invokes the handler and checks the response header and size.
A handler exception, mismatched header or oversized reply produces IO_ERROR.
The worker then pushes the encoded reply to the loop's response queue.
The event loop test exercises overload handling with a metadata handler.

## Broker requests through the Linux Reactor (Phase 5.5d)

[BrokerServer](../src/network/BrokerServer.cpp) owns a broker, event loop
and worker pool. The caller supplies the data directory, loopback port,
worker count and a capacity applied separately to the task and response
queues. The server uses the same default dispatch limits as `--serve-once`.

One caller thread repeatedly invokes `BrokerServer::runOnce()`. It calls
`dispatchOnce()` with a handler that runs `mq::dispatch()` on a worker.
Workers share the broker and use its existing registry and partition locks.
The dispatcher returns an encoded response after the broker releases its
locks. Only the Reactor writes the reply to the client socket.

## Graceful Reactor shutdown (Phase 5.7)

Call `BrokerServer::run(stop_token, drain_timeout_ms)` on one Reactor thread.
The owner requests a stop and joins that thread before destroying the server.
A stop callback signals the response queue's eventfd so an idle Reactor wakes
without periodic polling. The requesting thread never touches client sockets.

1. After the current readiness batch, `EventLoop::drainAndClose()` closes the
   listener and connections still reading a request. Partial frames are discarded.
2. Sockets awaiting a worker or writing a reply stay open. The Reactor keeps
   draining responses to free queue slots for workers. After a final write it
   closes that socket without reading another request.
3. One monotonic deadline covers all pending replies. It defaults to five
   seconds. If it expires, the Reactor closes the remaining sockets.
4. The server closes the response queue and joins the worker pool. Accepted
   tasks finish even if the client has disconnected or the deadline passed.

`run()` returns false on drain timeout. A true result means the Reactor
finished without a timeout. It cannot confirm a peer read the bytes. The
deadline does not cancel storage operations or bound the worker join.
An unanswered publish may already have been applied.

The destructor releases workers if the caller only used `runOnce()` and
stopped processing events. Use `run()` for reply draining.

## Concurrent Linux executable (Phase 5.8)

`broker --serve DATA_DIR` selects a free IPv4 loopback port. The main thread
runs the Reactor. Four workers share a task queue and a response queue with
64 slots each. These are initial defaults for the learning project.

Before creating workers, the main thread blocks SIGINT and SIGTERM. New
threads inherit that mask. A dedicated thread consumes either signal with
`sigwait()` and requests a stop in normal thread context. The stop callback
wakes epoll through eventfd. If the Reactor throws, the main thread sends
SIGTERM to the waiting thread so it can also exit. A completed shutdown
returns exit code 0. A drain timeout or server error returns 1.

## Persistent group progress (Phase 6.1)

[OffsetStore](../include/storage/OffsetStore.hpp) keeps the latest next
offset per (group, topic, partition) in memory. A missing key reads as zero.
After processing offsets 0 through 6, the consumer should commit 7.
Fetching alone never commits progress.

One mutex serializes reads and commits. A commit appends to the shared
offset log and waits for its flush before advancing the in-memory value.
This is simple but a slow flush delays other groups. Repeating the current
offset is a no-op. A lower offset is rejected. Reopening the store replays
the log, so recovery time and log index memory grow with commit count.

Consumers must commit only after successfully
processing a contiguous prefix. A stored offset alone cannot prove processing.

## Explicit partition ownership (Phase 6.2)

[ConsumerAssignments](../include/broker/ConsumerAssignments.hpp) maps each
`ConsumerPartition` (group, topic, partition) to one stable 64-bit connection
ID. A mutex protects the map. Checking and inserting a claim happen under the
same lock, so competing connections cannot both win. The current owner can
repeat its claim. Only that owner can release it.

For example, analytics and email may each own orders partition 0. Another
analytics connection may claim partition 1. A single connection can hold
multiple claims. Claims live in memory until release or disconnect.
Only committed progress belongs in persistent storage.

## Broker commits and resume (Phase 6.3a)

`Broker` opens `consumer-offsets.dat` alongside the topic metadata log.
The broker API accepts a group, topic and partition as a `ConsumerPartition`
and takes the connection ID separately.

- `claim()` checks that the partition exists and that stored progress fits
  its current end. It returns the next committed offset, initially zero,
  or an empty optional when another connection holds the claim.
- `commitOffset()` returns false for a non-owner. An owner may commit up
  to the end offset, including the position just after the last record.
  A larger value throws `std::out_of_range`. Moving backwards throws
  `std::invalid_argument`.
- `release()` removes the caller's claim and preserves committed progress.

`owns()` alone is a snapshot. The broker holds `consumer_mutex_` across
the ownership check and the offset flush. Claims and explicit releases take that
same lock, so a release either follows a completed commit or prevents
the old owner from committing after reassignment. A slow flush can delay
other group operations. The registry lock is released before taking the
consumer lock, and the partition lock is released before persisting offsets.
The end check remains safe because the log only grows.

## Consumer group dispatch over TCP (Phase 6.3c)

The Reactor assigns a stable connection ID. The worker passes it alongside
the request body to the BrokerServer handler and then to `dispatch()`.
The blocking `--serve-once` process uses one fixed ID for its only connection.
The request ID correlates replies and can be identical on different connections.

`executeGroup()` decodes the group request, checks the topic and partition,
then passes the key and server-assigned ID to the broker. The claim or commit
response contains the next committed offset. Release returns only a status.
Explicit release allows another socket to claim the partition.

The dispatcher checks FETCH ownership using the same key and connection ID.
The assignment lock is released before reading storage. A connection has
only one request in flight, so its own RELEASE cannot overtake its FETCH.
Other connections cannot release its claim.

## Disconnect and replacement (Phase 6.4)

When the Reactor closes a socket, BrokerServer's disconnect callback calls
`Broker::releaseAll(id)`. It scans the assignment map under its mutex and
removes claims owned by that connection ID. This costs one scan per disconnect
and avoids maintaining a second index. Saved offsets stay intact.

A worker can finish a queued CLAIM after the socket has gone away. When
the Reactor drains a reply for a missing socket, it runs cleanup again.
Connection IDs are never reused, so repeated cleanup cannot remove a new
owner's claims. A replacement can retry a conflict during this interval.

Cleanup never takes the consumer mutex or waits for an offset flush. If a
commit already passed its ownership check, it holds the consumer mutex until
the flush finishes. A replacement must acquire that mutex before reading
the saved offset. If cleanup wins the ownership check, the old commit fails
with NOT_OWNER. A lost reply alone cannot tell the client which outcome occurred.

## Intended system overview

```mermaid
flowchart TD
    P1[Producer A] -->|TCP publish| N[TCP server and Reactor]
    P2[Producer B] -->|TCP publish| N
    C1[Consumer A] <-->|Fetch and commit| N
    C2[Consumer B] <-->|Fetch and commit| N
    C3[Consumer C] <-->|Fetch and commit| N
    N --> D[Protocol decoder]
    D --> Q[Bounded request queue]
    Q --> W[Worker thread pool]
    W --> B[Broker core]
    B --> T[Topics and partitions]
    B --> G[Consumer assignment and offset store]
    T --> L[One append-only log per partition]
    L <--> F[(Message files)]
    G <--> M[(Offset and topic metadata files)]
    W --> R[Bounded response queue]
    R -->|Wake Reactor| N
```

The server, Reactor, workers, broker core and storage engine run in one process. All clients communicate only through TCP. There is no separate database or distributed broker cluster.

## Components and responsibilities

| Module | Class / type | Responsibility |
| --- | --- | --- |
| Networking | TcpServer | Bind/listen/accept non-blocking connections; own listening socket. |
| Networking | EventLoop | epoll readiness loop; own socket reads/writes, connection state and response notifications. |
| Networking | Connection | Stable connection ID, socket and bounded receive/send buffers; preserve incomplete frames. |
| Protocol | Message, Record | Message is key/payload; Record adds broker-assigned offset and timestamp. |
| Protocol | Request, Response | Typed operation data and correlation ID; response status. |
| Protocol | ProtocolCodec | Explicit encode/decode and validation; no business logic. |
| Concurrency | BlockingQueue<T> | Bounded mutex/condition-variable queue with tryPush, waiting pop, and shutdown. |
| Concurrency | ThreadPool | Worker lifecycle; take requests, invoke broker, submit responses. |
| Broker core | Broker | Topic registry, validate operations, route requests, manage startup/shutdown. |
| Broker core | Topic | Fixed set of partitions, partition lookup and metadata. |
| Broker core | Partition | Own mutex, next offset, append/fetch operations and AppendLog. |
| Consumption | ConsumerAssignments | Track connection-scoped ownership of (group, topic, partition); claim, release, validate group operations. |
| Storage | AppendLog | Own one file, append and read records, rebuild the full index and repair incomplete tails. |
| Storage | OffsetStore | Persist and retrieve next offset by (group, topic, partition); atomic or recoverable updates. |
| Storage | TopicMetadata | Persist/restore topic names, partition counts and settings. Can begin as part of Broker; extract if helpful. |
| Client library | TcpClient | Connect, send complete frames, receive complete responses. |
| Client library | Producer | Create publish/batch requests and partition selection. |
| Client library | Consumer | Claim partitions, fetch records, track local progress, commit and release ownership. |

Class names are proposed interfaces, not an instruction to create empty abstractions before needed. The storage module should be testable without sockets; protocol independent of broker; broker testable without threading/networking.

## Ownership and thread boundaries

- Reactor owns live connection state and all socket I/O. It assembles complete frames and dispatches request envelopes containing an owned Request and stable connection ID. A worker never writes directly to a socket.
- Workers execute broker operations. Use a synchronized topic registry and per-partition mutexes; do not hold a global registry lock during disk I/O. Keep topic/partition lifetime valid while requests are in flight.
- Protect append, fetch and index state with the partition mutex. Serialize writes and expose new offsets only after a successful flush.
- OffsetStore and ConsumerAssignments have their own synchronization. Define lock order and avoid holding assignment locks across unrelated storage operations. Fence ownership changes against in-flight commits so stale owners cannot commit after reassignment.
- Response envelopes carry connection ID + request ID + response. Notify the Reactor through eventfd or an equivalent Linux wakeup mechanism. The Reactor ignores completions for closed connection IDs and handles partial sends.
- Bound queues and per-connection buffers, and limit outstanding requests. Initially use one in-flight request per connection; clients use batching for throughput. If request queue is full, respond with a retryable error or pause reads. Workers must not hold partition locks while waiting on response capacity. Shutdown must wake blocked threads.
- A shared pool does not guarantee arrival-order scheduling across connections. The partition's serialized append assigns authoritative log order.

## Multiple consumers example

```mermaid
flowchart LR
    P0[orders P0] --> A[analytics consumer A]
    P1[orders P1] --> B[analytics consumer B]
    P2[orders P2] --> C[analytics consumer C]
    P0 --> E[email consumer D]
    P1 --> E
    P2 --> E
```

Analytics has three parallel consumers, one per partition. Email is a different group and independently reads the same three partitions. Each group has separate offsets. Analytics A and email D may read P0 concurrently; two analytics consumers may not both own P0. The broker serves fetches; actual message processing occurs in client applications.

If analytics B disconnects, its assignment is released; a replacement explicitly claims P1 and resumes from the persisted group offset. There is no automatic rebalance in this version.
