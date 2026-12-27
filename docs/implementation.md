# Incremental implementation roadmap

Phase 1 setup verified on macOS using Docker Desktop and Debian Linux with GCC 12.2.
The [README commands](../README.md#quick-start) built the C++20
executable and passed the startup smoke test (1/1).

Phase 2 storage prototype verified. Increment 2.1 added in-memory Message and Record types.
Increment 2.2 added bounded binary record encoding and decoding. Increment 2.3
added single-writer appends to a new file. Increment 2.4 added an in-memory
index and reads by logical offset. Increment 2.5 added index reconstruction,
incomplete-tail repair and append after reopen. All four CTest tests passed on
macOS and in Linux Docker with GCC 12.2 (Debug and Release). Linux also tested
reopening after writer process exit without destructors.

Phase 3 broker core verified. Increment 3.1 added single-message publish and fetch
through Partition. Increment 3.2 added named topics with fixed partitions and
explicit routing. Increment 3.3 added the in-memory broker registry and routing
by topic name and partition ID. Increment 3.4 added topic metadata persistence
and automatic registry recovery. All eight CTest tests passed on macOS and in
Linux Docker with GCC 12.2 (Debug and Release).

Phase 4 blocking TCP baseline verified. Increment 4.1 added blocking loopback TCP and a
single-client echo demo. Increment 4.2 added bounded length-prefixed frame I/O.
All ten CTest tests passed on macOS and in Linux Docker with GCC 12.2 (Debug
and Release). A separate macOS check verified a 64 KiB raw echo round trip.
Increment 4.3a added CREATE_TOPIC and GET_METADATA request and response codecs.
Increment 4.3b added bounded PUBLISH request and response encoding and decoding.
Increment 4.3c added FETCH requests and bounded record responses.
Increment 4.4 connected all four operations to the broker over blocking TCP.
All fourteen tests passed on macOS and in Linux Docker (Debug and Release),
including a publish and fetch across two broker processes using the same
data directory. Increment 4.5a added a reusable blocking TcpClient and
response header validation. Increment 4.5b added a single-message Producer
with explicit partition selection. Increment 4.5c added a Consumer with
bounded fetches and local offset tracking. Increment 4.6 added producer
metadata discovery and stable key routing. All eighteen tests passed on
macOS and in Linux Docker (Debug and Release), including keyed publishing
across a broker restart. The Phase 4 blocking server handled one client at a time.

Phase 5 Reactor and concurrency verified. Increment 5.1 added a standalone bounded FIFO queue
with blocking and try operations, shutdown and draining. Increment 5.2 added
a fixed worker pool using that queue. Increment 5.3 added opt-in non-blocking
accept, receive and send operations. All 21 tests passed on macOS and in Linux
Docker (Debug and Release). The non-blocking socket test passed 20 consecutive
runs in each configuration.

Increment 5.4a added Linux epoll readiness registration and waiting. All
22 Linux tests passed in Docker Debug and Release, including 20 additional
consecutive epoll test runs per build. All 21 portable tests passed on macOS.

Increment 5.4b added per-connection state for partial frame reads and writes
with one request in flight per socket. All 22 macOS tests and all 23 Linux
Docker tests (Debug and Release) passed. The connection test also passed
10 consecutive runs in each configuration.

Increment 5.4c added a standalone Linux EventLoop for multiple TCP clients,
stable connection IDs and response routing. All 24 Linux tests passed in
Docker Debug and Release, plus 20 consecutive event loop test runs per build.
All 22 portable tests passed on macOS.

Increment 5.5a added a standalone bounded response queue with Linux eventfd
wakeups. All 25 Linux tests passed in Docker Debug and Release, plus 20
consecutive response wakeup test runs per build. All 22 portable tests
passed on macOS.

Increment 5.5b connected ResponseQueue to EventLoop. A worker can wake the
Reactor and return replies to TCP clients through the queue. All 25 Linux
tests passed in Docker Debug and Release, plus 20 consecutive runs of the
expanded event loop test per build. All 22 macOS tests passed.

Increment 5.5c added automatic request submission to the worker pool and
retryable OVERLOADED replies for rejected tasks. All 25 Linux tests passed
in Docker Debug and Release, plus 20 consecutive event loop runs per build.
All 22 portable tests passed on macOS.

Increment 5.5d connected the real dispatcher to the Linux Reactor through
BrokerServer. Separate TCP clients published and fetched two records, then
a fresh server reopened the same logs for replay. All 26 Linux tests passed
in Docker Debug and Release, plus 20 consecutive broker_reactor runs per
build. All 22 portable tests passed on macOS.

Increment 5.6 verified four concurrent producers over separate TCP
connections to BrokerServer. The test checked unique, contiguous offsets
per partition, each producer's order and the contents of all 32 acknowledged
records across three partitions. All 27 Linux tests passed in Docker Debug
and Release, plus five additional concurrent producer runs per build.
All 22 portable tests passed on macOS.

Increment 5.7 added stop-token wakeup, listener closure and deadline-based
reply draining before worker shutdown. Tests covered a request already
dispatched, a full response queue, an incomplete frame and a slow reader.
All 27 Linux tests passed in Docker Debug and Release. Both event_loop_clients
and broker_reactor passed 10 additional runs per build. All 22 portable
tests passed on macOS.

Increment 5.8 added Linux `broker --serve DATA_DIR` with SIGINT and SIGTERM
shutdown. The executable test published and fetched over separate connections,
checked normal exit on both signals and verified replay after restart. All
28 Linux tests passed in Docker Debug and Release, plus 20 additional
broker_serve_cli runs per build. All 22 portable tests passed on macOS.
A separate Docker stop check with `--init` verified exit code 0.
Phase 5 is complete.

Phase 6 is in progress. Increment 6.1 added a standalone OffsetStore with
independent progress per group, topic and partition. Tests cover concurrent
commits, restart, incomplete-tail recovery and invalid entries. All 23 macOS
tests and 29 Linux Docker tests (Debug and Release) passed, plus 20 additional
offset_store runs per configuration.

Increment 6.2 added standalone ConsumerAssignments for explicit claims,
ownership checks and owner-only releases. Eight threads competing for one
partition in the same group produced one winner. All 24 macOS tests and
30 Linux Docker tests (Debug and Release) passed, plus 20 additional
consumer_assignments runs per configuration.

Increment 6.3a connected ConsumerAssignments and OffsetStore to Broker.
The broker API checks ownership and offset bounds, serializes release with
commit and restores progress on a new claim. All 25 macOS tests and 31 Linux
Docker tests (Debug and Release) passed, plus 20 additional broker_offsets
runs per configuration.

Increment 6.3b added v1 codecs for CLAIM, COMMIT_OFFSET and RELEASE,
including claim conflicts and non-owner errors. All 26 macOS tests and 32
Linux Docker tests (Debug and Release) passed, plus 20 additional group_codec
runs per configuration.

Increment 6.3c enabled CLAIM, COMMIT_OFFSET and RELEASE over TCP using the
server-assigned connection ID. Tests cover competing connections, owner-only
commits and releases, handoff and restart. All 26 macOS tests and 32 Linux
Docker tests (Debug and Release) passed. Each configuration also passed five
extra broker_tcp runs, plus five broker_serve_cli runs per Linux build.

Increment 6.3d added Consumer claim, commit and release. A claim restores
the saved offset and TCP FETCH requires ownership. All 26 macOS tests and
32 Linux Docker tests (Debug and Release) passed. Each configuration passed
three additional consumer_fetch and broker_tcp runs. Both Linux builds also
passed three additional broker_serve_cli runs.

Increment 6.4 releases a disconnected connection's claims and repeats cleanup
on late replies. A standby consumer resumed on the running broker and replayed
the uncommitted record. All 26 macOS tests and 32 Linux Docker tests (Debug
and Release) passed. Each configuration passed ten additional runs of
consumer_assignments and broker_offsets. Both Linux builds also passed ten
additional runs of event_loop_clients and broker_reactor.

Phase 6 verified. Increment 6.5 tested two groups with three concurrent TCP
consumers each. Both groups read every record in partition order. A fourth
consumer in the first group could neither claim nor fetch an occupied
partition. After a clean broker restart, each group resumed at its own saved
offsets and replayed only uncommitted records. All 26 macOS tests and 33
Linux Docker tests (Debug and Release) passed. Each Linux build also passed
five additional runs of concurrent_consumers.

Phase 7.1 measured a [single-message baseline](benchmarks.md#phase-7-single-message-baseline)
over Linux loopback TCP with one outstanding request and fsync before
publish ACK. The Release benchmark verified offsets and payloads and refused
to reuse its data directory. All 27 macOS tests and 34 Linux Docker tests
in each of Debug and Release passed, including benchmark statistics.

Phase 7.2 added an opt-in [TCP_NODELAY comparison](benchmarks.md#compare-tcp_nodelay-on-and-off).
Enabling it at both ends reduced median round-trip times in two short
Release runs with the same payload and fsync policy. Normal socket defaults
are unchanged. All 27 macOS tests and 34 Linux Docker tests in each of
Debug and Release passed.

Phase 7.3 added single-partition publish batches of 1–256 messages within
the existing frame limit. The Linux storage test counted one fsync for a
three-record batch and verified recovery after a partial second record.
All 27 macOS tests and 34 Linux Docker tests in each of Debug and Release
passed. Three [Release comparisons](benchmarks.md#compare-publish-batch-sizes)
measured 1, 16 and 64 messages per request with TCP_NODELAY enabled.

Phase 7.4 added bounded fetches of up to 256 records per response. Tests
cover exact byte limits, partial batches, replay, restart and end offsets.
All 27 macOS tests and 34 Linux Docker tests in each of Debug and Release
passed. Three [Release comparisons](benchmarks.md#compare-fetch-batch-sizes)
measured reads of the same preloaded backlog at 1, 16 and 64 records per
request.

Phase 8.1 verified a [concurrent end-to-end workload](benchmarks.md#end-to-end-benchmark)
with three producers and three consumers validating and committing batches.
Three Release runs measured throughput, publish-to-fetch and publish-to-commit
latency, and the remaining backlog at the final publish ACK. The integration
test verified saved progress after clean shutdown. All 27 macOS tests and
35 Linux Docker tests in each of Debug and Release passed, plus five extra
end_to_end runs per Linux build.

Phase 8.2 verified [broker process crash recovery](testing.md#test-recovery-after-a-broker-process-crash)
after a publish ACK and an offset commit ACK. Two SIGKILL restarts preserved
the acknowledged records and committed offsets, replayed uncommitted work
and allowed appends to resume. Power loss remains untested. All 27 macOS
tests and 36 Linux Docker tests in each of Debug and Release passed, plus
five extra broker_crash_recovery runs per Linux build.

Phase 8.3 completed the agreed interview scope. The [interview guide](interview.md)
connects the architecture, message flow, measurements and recovery evidence
to a whiteboard walkthrough and resume bullets. The Release demo passed
concurrent_consumers and broker_crash_recovery and completed the 393,216-record
workload. The [reported medians](benchmarks.md) use the
original three runs for each workload.

The remaining limitations include unverified power-loss behavior and
unknown sustained throughput at bounded consumer lag.
Segmentation, sparse indexing, retention, cross-request group commit and topic
deletion are deferred.

Follow the dependencies below. Each phase is split into small, testable increments; do not implement a whole phase in one response unless the owner explicitly requests it. Start with a working storage engine, then broker core, then network. Every increment must compile/test before progressing.

| Phase | Deliverables | Acceptance criteria |
| --- | --- | --- |
| 1. Project setup | C++20, CMake, Linux Dockerfile/development workflow, .gitignore, minimal executable and test runner | Build and run tests inside Linux container on macOS; document commands. |
| 2. Storage prototype | Message/Record; single-file AppendLog, bounded binary records, write/read by offset, restart recovery, index in RAM | Write variable-length records, reopen and read identical payloads, detect/truncate an incomplete tail, reject bad sizes; no network needed. |
| 3. Broker core | Broker, Topic, Partition, persisted topic metadata and explicit partition selection | Create multiple topics/partitions, publish/fetch independently, restart and restore metadata and records. |
| 4. Networking and protocol | Blocking TCP server/client baseline, ProtocolCodec, Producer/Consumer classes; metadata and stable key partitioning | CLI/client integration test publishes and fetches through TCP, including partial frame delivery and error cases. |
| 5. Reactor and concurrency | Bounded BlockingQueue, worker pool, non-blocking epoll EventLoop, stable connection IDs, response queue/wakeup, partition mutexes | Concurrent producers across multiple partitions, unique ordered offsets, no lost successful appends, disconnect/slow-client handling, bounded queues and clean shutdown. |
| 6. Reliable consumption and groups | Persistent OffsetStore; explicit assignment claim/release; commit-after-processing; reconnect/replay | At least 3 consumers process 3 partitions concurrently in one group; conflicting claim rejected; another group independently reads same records; replacement resumes correctly; uncommitted records replay. |
| 7. Performance engineering | Baseline benchmarks, bounded publish and fetch batches, one flush per publish batch | Compare batch sizes against single messages under the same durability policy. Verify offsets, byte limits, recovery and overload behavior. |
| 8. Testing and documentation | End-to-end and crash tests, performance analysis, README, diagrams and interview preparation | Reproducible measurements and limitations, verified restart and replay, resume bullets supported by results. |

## Testing checklist

- Storage: empty log, invalid offset, variable and binary payloads, restart, partial tail, I/O failure and batch recovery.
- Protocol: partial reads/writes, coalesced frames, malformed and oversized frames, unknown operation.
- Concurrency: multiple clients and writers, unique offsets, independently progressing partitions, bounded queue behavior, shutdown and disconnected clients.
- Consumers: three partitions and three consumers in group A; each partition assigned once, combined offsets match published records in a no-failure run; group B receives the same complete stream independently. A fourth same-group consumer cannot claim an already-owned partition; a disconnected member's replacement resumes from the committed offset. Test processing before commit followed by reconnect, and stale owner commit rejection.
- Durability: kill broker after acknowledged publish and verify recovery; do not claim power-loss tolerance solely from process-kill tests. Test persisted group progress and report exact ACK mode.
- Benchmarks: producer count, consumer count, partitions, message size, batch size, ACK mode, duration, hardware/container details; report messages/sec, MB/sec and p50/p95/p99 latency under defined load. Compare like with like, include end-to-end consumption and lag where possible.

Use benchmarks to justify optimizations. No arbitrary performance numbers in README or resume until measured.
