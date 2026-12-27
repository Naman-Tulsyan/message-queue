# Benchmarks

After the [Docker quick start](../README.md#quick-start), run any of these
commands at the container prompt on either platform. Each command creates
fresh benchmark data under a temporary directory.

```sh
/tmp/build/single_message_benchmark "$(mktemp -d)/publish" --compare-publish
/tmp/build/single_message_benchmark "$(mktemp -d)/fetch" --compare-fetch
/tmp/build/end_to_end_benchmark "$(mktemp -d)/demo"
```

The sections below include standalone commands for a POSIX host shell.
For the combined workload see the [end-to-end benchmark](#end-to-end-benchmark).

## Phase 7 single-message baseline

Run the [benchmark](../benchmarks/single_message.cpp) from the repository root
after building the development image. The benchmark creates a fresh data
directory and refuses to reuse an existing path. Docker removes the data
when the container exits.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build -DCMAKE_BUILD_TYPE=Release
  cmake --build /tmp/build --target single_message_benchmark --parallel 6
  /tmp/build/single_message_benchmark /tmp/bench-data
'
```

The benchmark starts the Linux broker with four workers and queue capacity
64. Clients and broker share a process and communicate over loopback TCP.
A single producer publishes to one partition. After publishing finishes, one
consumer reads the backlog without committing. Each client waits for a reply
before sending the next request. Each publish calls `fsync()` before ACK.

Each pass uses 10 warm-up requests followed by 200 measured requests, with
one 256-byte payload and an empty key per request. Timings use a monotonic
clock around the client call and result checks. They exclude connection
setup, topic creation, claiming and the final end-of-log check. Percentiles
use nearest rank. MB/s counts payload bytes only, with 1 MB = 1,000,000 bytes.

### One Release run

Docker Desktop on an ARM64 MacBook Air, Linux 6.10.14-linuxkit aarch64,
8 visible CPUs, Debian GCC 12.2.0, container overlay storage under `/tmp`.

| Operation | Seconds | Messages/s | Payload MB/s | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Publish to ACK | 17.436 | 11.47 | 0.002937 | 86.29 | 89.95 | 92.57 |
| Fetch | 17.239 | 11.60 | 0.002970 | 86.56 | 90.39 | 91.58 |

These are client round trips under a single outstanding request. This run
doesn't measure maximum throughput, concurrent producer-to-consumer latency,
or power-loss durability. With 200 samples, p99 is the third slowest request.

### Compare TCP_NODELAY on and off

Run both modes in one container from the repository root. Each pass uses a
new directory. The first pass takes about 36 seconds on the machine above.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build -DCMAKE_BUILD_TYPE=Release
  cmake --build /tmp/build --target single_message_benchmark --parallel 6
  /tmp/build/single_message_benchmark /tmp/baseline
  /tmp/build/single_message_benchmark /tmp/nodelay --tcp-nodelay
'
```

The flag sets `TCP_NODELAY` on the producer, consumer and accepted broker
sockets. The default benchmark and regular broker keep their original socket
settings. The benchmark prints `tcp_nodelay=off` or `tcp_nodelay=on` before
each pair of measurements. Both passes keep the same workload and publish
flush policy described above.

| TCP_NODELAY | Operation | Seconds | Messages/s | Payload MB/s | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Off | Publish | 17.2365 | 11.60 | 0.002970 | 85.877 | 89.494 | 96.842 |
| Off | Fetch | 17.1831 | 11.64 | 0.002980 | 85.825 | 90.942 | 92.016 |
| On | Publish | 0.0956 | 2,092.10 | 0.535578 | 0.446 | 0.740 | 0.867 |
| On | Fetch | 0.0102 | 19,556.56 | 5.006478 | 0.052 | 0.057 | 0.067 |
| On, repeat | Publish | 0.0856 | 2,336.42 | 0.598123 | 0.418 | 0.651 | 0.804 |
| On, repeat | Fetch | 0.0102 | 19,648.86 | 5.030108 | 0.051 | 0.056 | 0.065 |

Both [the client](../src/network/FrameIO.cpp) and
[the Reactor](../src/network/Connection.cpp) send a frame's header and body
in separate writes. Nagle's algorithm can hold a small second write while
the first awaits a TCP acknowledgement. If the receiving stack delays that
acknowledgement, the application can wait for the rest of the frame.
`TCP_NODELAY` disables Nagle's algorithm and can increase packet count.

The comparison shows that socket buffering strongly affected this workload.
It doesn't isolate the contribution of each direction or measure TCP ACK
timing directly. The enabled fetch pass lasted only about 10 ms. Use longer
runs for sustained throughput estimates.

## Compare publish batch sizes

Run from the project root in a Mac terminal with Docker Desktop running.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build -DCMAKE_BUILD_TYPE=Release
  cmake --build /tmp/build --target single_message_benchmark --parallel 6
  for round in 1 2 3; do
    /tmp/build/single_message_benchmark /tmp/compare-$round --compare-publish
  done
'
```

Each pass uses one producer, no consumers and a fresh single-partition
topic. The broker uses four workers, queue capacity 64 and one log flush
per request. TCP_NODELAY is enabled at both ends. After 640 warm-up
messages per size, the producer sends 12,800 measured messages with empty
keys and 256-byte payloads. It waits for each ACK and verifies its range.
The timer starts with a prepared batch and includes the client call and
response checks. It excludes time spent collecting messages into batches.

Three Release runs on the Docker setup above gave the following results.
Each column reports the median of the three per-run values. Latency is per
request, with 12,800, 800 and 200 samples respectively per run.

| Messages/request | Seconds | Messages/s | Payload MB/s | p50 ms | p95 ms | p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 5.771 | 2,218 | 0.568 | 0.428 | 0.712 | 0.883 |
| 16 | 0.495 | 25,834 | 6.613 | 0.520 | 0.912 | 1.350 |
| 64 | 0.139 | 92,155 | 23.592 | 0.654 | 1.003 | 1.455 |

Batching spreads a round trip and a flush across multiple messages.
The 64-message runs lasted only 0.128–0.211 seconds and ranged from
60,706 to 100,328 messages/s. These short tests show the batching effect.
See the [concurrent workload](#end-to-end-benchmark) for delivery latency during a burst.

## Compare fetch batch sizes

Run in the Mac terminal from the repository root with Docker Desktop running.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build -DCMAKE_BUILD_TYPE=Release
  cmake --build /tmp/build --target single_message_benchmark --parallel 6
  for round in 1 2 3; do
    /tmp/build/single_message_benchmark /tmp/fetch-$round --compare-fetch
  done
'
```

Each round preloads one partition with 134,400 records using 64-message
publishes and a flush per publish. The producer disconnects before timing.
One consumer reclaims the partition from offset zero for each batch size.
It reads 6,400 warm-up records and times the next 128,000. The benchmark
checks every offset and 256-byte payload. It uses a 64 KiB record budget,
one outstanding request and TCP_NODELAY at both ends. No offsets are committed.

Each column reports the median of three Release runs on the Docker setup
above. Latency covers one fetch request, including validation. Each run
measures 128,000, 8,000 and 2,000 requests respectively.

| Records/request | Seconds | Records/s | Payload MB/s | p50 ms | p95 ms | p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 10.724 | 11,936 | 3.056 | 0.0825 | 0.0944 | 0.1170 |
| 16 | 0.726 | 176,398 | 45.158 | 0.0903 | 0.1001 | 0.1100 |
| 64 | 0.212 | 604,026 | 154.631 | 0.1063 | 0.1185 | 0.1593 |

The 64-record passes lasted 0.202–0.215 seconds. These rates describe
short, potentially cached backlog reads. They exclude concurrent publishing,
application processing and commit latency.

## End-to-end benchmark

Run from the repository root with Docker Desktop running.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build -DCMAKE_BUILD_TYPE=Release
  cmake --build /tmp/build --target end_to_end_benchmark --parallel 6
  for round in 1 2 3; do
    /tmp/build/end_to_end_benchmark /tmp/e2e-$round
  done
'
```

The [workload](../benchmarks/EndToEnd.cpp) runs three producers and three
consumers in one group alongside the Linux broker in one process. Each pair
uses separate loopback TCP connections and one dedicated partition. The
broker has four workers and queue capacity 64. TCP_NODELAY is enabled.

Each producer sends 2,048 batches of 64 records with 256-byte payloads.
The broker flushes each publish before acknowledging it. Each consumer
fetches up to 64 records, verifies each partition-specific payload and
offset, then waits for the flushed offset commit before fetching again.
Empty polls sleep for 100 microseconds. The test checks every publish
range and commit reply. A [short test](../tests/end_to_end_test.cpp) also
reopens the data directory after shutdown and checks all three saved offsets.

### Three Release runs

Docker Desktop on an ARM64 MacBook Air, Linux 6.10.14-linuxkit aarch64,
8 visible CPUs, Debian GCC 12.2.0 and container overlay storage. Each run
uses a fresh directory. The timer starts after topic creation and claims,
before launching the client tasks. It stops at the later of the last
publish and commit replies. It includes all 393,216 records with no warm-up.

| Run | Seconds | Records/s | Payload MB/s | Records awaiting commit ACK at last publish ACK | Drain ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 4.352 | 90,360 | 23.132 | 204,160 | 1,194 |
| 2 | 4.489 | 87,602 | 22.426 | 204,672 | 1,283 |
| 3 | 4.656 | 84,462 | 21.622 | 203,328 | 1,276 |

Latency starts immediately before calling `publishBatch()`. Fetch latency
ends when the consumer receives the decoded batch. Commit latency includes
payload validation and the commit round trip. Both include time waiting
behind earlier batches. Each cell is the median of three per-run percentiles
with 6,144 batch samples per run.

| Client-observed interval | p50 ms | p95 ms | p99 ms |
| --- | ---: | ---: | ---: |
| Publish to fetch | 1,340.257 | 1,559.389 | 1,585.421 |
| Publish to commit ACK | 1,341.645 | 1,560.642 | 1,586.696 |

**The consumers fell behind during this burst.** About 52% of records still
awaited commit replies at the last publish reply. Drain time measures how
long those remaining replies took. The count includes commits in flight.
All three runs finished with every offset acknowledged. The shared commit
lock and offset log serialize commit flushes across partitions, which is
one possible contributor to the backlog. This workload does not isolate
its cost or establish a sustained rate at low latency.
