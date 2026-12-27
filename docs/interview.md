# Interview guide

## A 45-second introduction

> I built a single-node message broker in C++20 to learn how TCP, threads
> and persistent storage interact. Producers append to partition logs.
> Consumers pull records and save their progress independently by group.
> One Linux epoll thread handles sockets, and workers handle requests and
> disk I/O. I used a partition mutex to keep batches in order and flushed
> each batch before acknowledging it. I tested recovery by killing the
> broker after publish and commit acknowledgements. The most interesting
> result was that the broker could finish a burst at about 88,000 records
> per second while individual batches spent over a second waiting for
> consumers. Measuring both exposed a backlog that throughput alone hid.

## Whiteboard walkthrough

Draw the [Linux broker overview](architecture.md#linux-broker-overview).
Then trace [one publish and fetch](message_lifecycle.md) using two records.

1. Give a producer and a consumer separate TCP connections. Draw one Reactor
   with a bounded task queue feeding four workers. Draw the return path
   through a bounded response queue and label the wakeup `eventfd`.
2. Add one partition log. The next offset is 4. Publish two records in
   one request, label them 4 and 5, then draw one `fsync()` before the
   producer receives the inclusive range [4, 5].
3. Draw the analytics group's saved position at 4. After a fetch of both
   records the local cursor is 6 and the saved position is still 4.
   Only successful processing followed by a commit moves saved progress to 6.
4. Cross out the consumer before it sends the commit. A replacement claims
   the partition and reads 4 and 5 again. A separate audit group can start
   at 0 because it owns a different entry in the offset store.

## Resume bullets

Choose two or three that match the role. Keep the workload with any number.

- Built a single-node C++20 message broker using Linux epoll, eventfd,
  bounded worker queues and partitioned append-only logs. Implemented
  connection-scoped consumer assignments and persistent group offsets.
- Raised median publish throughput from 2,218 to 92,155 messages/s in
  three short Docker loopback runs by batching 64 messages per request
  with one fsync per batch and 256-byte payloads.
- Measured 87,602 records/s median across three 393,216-record bursts
  with three producers and three consumers committing every 64 records.
  Tracked consumer backlog and publish-to-commit latency.
- Verified recovery of acknowledged writes and committed offsets across
  forced broker exits using SIGKILL integration tests, including replay
  of uncommitted records and continued appends after restart.

## Defend the numbers

| Question | Experiment and interpretation |
| --- | --- |
| Why were both reads and writes slow initially? | [TCP comparison](benchmarks.md#compare-tcp_nodelay-on-and-off). The header and body use separate writes. Enabling TCP_NODELAY on both ends cut median publish round trips from 85.877 ms to 0.446 ms in the first comparison. The result supports a small-write delay hypothesis. We did not capture ACK timing or isolate each direction. |
| Why does batching help? | [Publish comparison](benchmarks.md#compare-publish-batch-sizes). At fixed TCP settings, 64 messages share one request and flush. The median throughput ratio was about 41.5×. Median request latency rose from 0.428 to 0.654 ms. Timing excluded waiting to fill the batch. |
| Can the broker sustain 604,026 messages/s? | [Fetch comparison](benchmarks.md#compare-fetch-batch-sizes). That figure measures one consumer fetching a preloaded, potentially cached backlog with no commits. A 64-record pass took about 0.21 seconds. Sustained production capacity is unknown. |
| How can 87,602 records/s coexist with 1.34 s median delivery latency? | [Concurrent workload](benchmarks.md#end-to-end-benchmark). Producers kept sending while consumers fetched, validated and committed earlier batches. About 52% of records still awaited commit replies at the final publish ACK. Consumers took about 1.28 s more to finish. |
| What would you measure next? | Hold payloads, partitions and flush policy fixed. Pace the producers at several input rates. Track lag over time, commit lock wait, flush duration and p99 delivery latency. Find a rate where lag stays bounded. The shared commit lock is a hypothesis until measured. |

The three workloads answer different questions. In the concurrent workload,
one sample spans a full batch from the producer call to the consumer's
decoded fetch or commit reply. Throughput counts each record once and
includes the time for the slower side to finish. All results are local
Linux Docker measurements with the clients and broker in one process.

## Questions to rehearse

### Why use epoll if workers already handle requests?

The Reactor waits for socket readiness and handles partial frames. A slow
client needs connection state but does not occupy a worker while sending
its next bytes. Blocking filesystem operations happen on workers. One
outstanding request per socket simplifies reply ordering and limits
pipelining. See [Connection](../src/network/Connection.cpp).

### Which thread does eventfd wake?

The Reactor waits on epoll for sockets and the eventfd. Workers append
encoded replies to [ResponseQueue](../src/concurrency/ResponseQueue.cpp)
and signal the descriptor. Several notifications can merge. The queue holds
the replies and the Reactor drains it. Idle workers wake separately through
the task queue's condition variable.

### What happens when a queue fills?

If submission fails, the Reactor responds with OVERLOADED before any broker
work runs. A worker facing a full response queue waits after releasing
broker locks. Shutdown releases blocked workers. Per-connection frame limits
and bounded queues constrain memory, but total memory still depends on open
connections and index size. See [worker dispatch](../src/network/WorkerDispatch.cpp).

### Can two producers write the same partition?

Yes. The [partition lock](../src/broker/Partition.cpp) covers assigning
offsets, writing the batch and flushing it. Whichever writer acquires it
first gets the earlier range. A key maps consistently to a partition with
a fixed count. Different partitions may progress independently. There is
no global ordering guarantee.

### Why store the next offset?

After processing offset 5 the next record is 6. Saving 6 makes the restart
position explicit and supports a new group starting at 0. A commit advances
only that group's cursor. It leaves the records available for replay.

### What stops a stale consumer from advancing progress?

The broker checks a server-assigned connection ID for the group, topic
and partition. A replacement waits for an already-authorized commit to
finish before reading the saved offset. If cleanup happens first, the stale
commit fails. A late reply triggers cleanup again for that same ID.
See [disconnect handling](architecture.md#disconnect-and-replacement-phase-64).

### Where can duplicates arise?

A lost publish ACK leaves the producer unsure whether the log contains the
batch. An interrupted write may leave a complete prefix. A consumer can
also finish an external action before crashing without committing. Retrying
can repeat that action. For example, a downstream database could store a
processed event ID in the same transaction as the business update. The
broker cannot make external actions atomic with its offset commit.

### What happens after a crash?

Startup restores topics, scans each log, rebuilds byte boundaries and
restores group offsets. Recovery truncates a valid incomplete tail.
A malformed complete record can fail recovery, and silent payload corruption
can go undetected without checksums. The [SIGKILL test](testing.md#test-recovery-after-a-broker-process-crash)
keeps the OS running. Disk loss and power failure remain outside its evidence.

### What limits scale?

One file per partition and a full boundary index make offset lookup direct.
With N records the index holds N + 1 file positions and startup scans the
log. There is no automatic retention or replication. A hot partition
serializes operations, and the shared offset log serializes commits. More
group members than partitions cannot increase partition-level parallelism.

## Five-minute demo

From the repository root, use Docker Desktop and the
[development image](../README.md#quick-start). Build once,
then show group ownership, crash recovery and one concurrent run.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build -DCMAKE_BUILD_TYPE=Release
  cmake --build /tmp/build --parallel 6 --target dispatch_test concurrent_consumers_test end_to_end_benchmark
  ctest --test-dir /tmp/build -R "^(concurrent_consumers|broker_crash_recovery)$" --output-on-failure
  /tmp/build/end_to_end_benchmark /tmp/demo
'
```

Point out the two different latency rows and the count awaiting commit
acknowledgements. Explain why a fresh run may differ from the README.
