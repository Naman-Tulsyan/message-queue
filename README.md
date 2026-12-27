# High-performance C++ message broker

A learning-oriented, single-node, persistent message broker for Linux. The project explores network programming, concurrent request handling, partitioned append-only storage, reliable consumption and measurable performance.

## Intended capabilities

- Multiple producers publish concurrently over TCP.
- Multiple consumers process messages concurrently across topic partitions.
- Consumers in one group share partition-level work; independent groups replay the same stream with independent offsets.
- Messages persist in one log per partition and can be replayed by offset. Publish batches share one flush per partition request.
- A non-blocking Reactor and bounded mutex-based worker queues separate network I/O from broker operations.

This is an original learning project, not a production-ready distributed broker. Replication, automatic broker failover and exactly-once processing are outside the current scope.


## Build and test on macOS

Start Docker Desktop and run these commands from the project root.
Build the Linux toolchain once and repeat this step when the Dockerfile changes.
Using standard input keeps the project files out of the image.

```sh
docker build -t message-queue-dev - < Dockerfile
```

After each edit, run a clean build, the tests and the executable.

```sh
docker run --rm -v "$PWD:/workspace:ro" message-queue-dev sh -c '
  cmake -S . -B /tmp/build &&
  cmake --build /tmp/build &&
  ctest --test-dir /tmp/build --output-on-failure &&
  /tmp/build/broker
'
```

Docker mounts the current directory read-only at `/workspace`. CMake generates
build files in `/tmp/build` inside the container, then invokes Make to compile
the C++20 targets. CTest checks startup output, record values, binary
encoding and decoding, single-file storage and restart recovery. The
[partition test](tests/partition_test.cpp) exercises publishing and fetching
messages directly through the C++ API using temporary log files. The
[topic test](tests/topic_test.cpp) shows how to select a partition explicitly
and reopen a topic. The [broker test](tests/broker_test.cpp) shows how to
register multiple topics and route messages by name and partition ID.
The [recovery test](tests/broker_recovery_test.cpp) opens a second broker
after closing the first and reads existing messages without recreating topics.

Keep `consumer-offsets.dat`, `topic-metadata.dat` and the `topics/` tree together in the same data
directory. Reopen with a record limit that covers existing messages. For
logs created before Phase 3.4, register each topic once with its original
partition count. An absent metadata file starts an empty registry.

The final command prints
`Message broker development build` and exits. The default command starts no listener.
Docker removes the container and build files on exit, so each run recompiles.

## Try the blocking TCP echo demo

Choose either macOS or Docker. Open two terminals. The server selects a
free port each time. Replace `54321` below with the number printed after
`Listening on 127.0.0.1:`. The server waits for a client at this point.

### Option A — macOS terminals

**Terminal 1** — From the project root with CMake and a C++20 compiler installed,
build and start the server.

```sh
cmake -S . -B build/host
cmake --build build/host --target broker
./build/host/broker --echo-once
```

**Terminal 2** — Connect using the printed port.

```sh
nc 127.0.0.1 54321
```

### Option B — Docker Desktop on macOS

Build the `message-queue-dev` image as described above. Both processes must
share the container's loopback interface. The Mac has its own `127.0.0.1`.

**Terminal 1** — From the project root, start a named container.

```sh
docker run --rm -it --name mq-dev -v "$PWD:/workspace:ro" message-queue-dev bash
```

At the container prompt, build and start the server.

```sh
cmake -S . -B /tmp/build
cmake --build /tmp/build --target broker
/tmp/build/broker --echo-once
```

**Terminal 2** — From macOS, open another shell in that same container.

```sh
docker exec -it mq-dev bash
```

At the container prompt, install netcat and connect using the printed port.

```sh
apt-get update
apt-get install -y netcat-openbsd
nc 127.0.0.1 54321
```

### Check the echo and stop

Type `hello` in Terminal 2 and press Enter. You should see a second `hello`
from the server. Press Ctrl+C in Terminal 2 to disconnect. The server exits
after one connection. The demo echoes raw bytes and leaves broker data untouched.

For Docker, type `exit` in Terminal 2 and then Terminal 1. The `--rm` option
removes the container, its build files and its temporary netcat installation.

## Test binary TCP framing

The raw echo demo accepts plain text. The separate [framing test](tests/frame_io_test.cpp)
sends binary length prefixes and bodies over loopback. To run just that test
after configuring the macOS build above, use these commands.

```sh
cmake --build build/host --target frame_io_test
ctest --test-dir build/host -R '^tcp_framing$' --output-on-failure
```

The full Docker test command also runs this test.

## Test binary protocol request and response bodies

The [protocol codec test](tests/protocol_codec_test.cpp) checks the
[wire format](docs/protocol.md#topic-request-and-response-bodies-phase-43a)
for creating a topic and looking up its partition count. The
[publish test](tests/publish_codec_test.cpp) checks binary messages, size
limits and returned offsets. The [fetch test](tests/fetch_codec_test.cpp)
checks record batches, next offsets and empty responses. The
[group test](tests/group_codec_test.cpp) checks exact bytes, ownership errors
and malformed [CLAIM, COMMIT_OFFSET and RELEASE bodies](docs/protocol.md#consumer-group-bodies-phase-63b).
Run the codec tests without a listening server from a configured macOS build.

```sh
cmake --build build/host --target protocol_codec_test publish_codec_test fetch_codec_test group_codec_test
ctest --test-dir build/host -R '^(protocol|publish|fetch|group)_codec$' --output-on-failure
```

## Run the broker over TCP

From the project root, run the [end-to-end test](tests/dispatch_test.cpp)
with the macOS toolchain. It starts its own broker on loopback, sends
binary requests, restarts the broker and reads back the published message.
The full Docker suite runs this test too.

```sh
cmake -S . -B build/host
cmake --build build/host --target dispatch_test
ctest --test-dir build/host -R '^broker_tcp$' --output-on-failure
```

To start the server manually with a dedicated writable data directory, run
`./build/host/broker --serve-once ./data`. Inside the Docker shell from
the echo walkthrough, use `/tmp/build/broker --serve-once /tmp/mq-data`.
Container-local files disappear when the container is removed. Mount a named
volume at the data path to keep them between containers.

The server prints its port and serves multiple [binary requests](docs/protocol.md)
on one connection. It exits when that client disconnects. Use the echo demo
for plain-text netcat input. The broker supports topic creation, metadata
lookup, up to 256 messages per publish or fetch, and explicit
group claims, commits and releases.

## Run the concurrent Linux broker

From a macOS terminal at the project root, use the Docker image built above.
The named volume keeps the broker data across container restarts. Use only
one broker process per data directory.

```sh
docker run --rm --init -it --name mq-server --network none \
  -v "$PWD:/workspace:ro" -v mq-server-data:/data message-queue-dev sh -ec '
  cmake -S . -B /tmp/build
  cmake --build /tmp/build --target broker --parallel 4
  exec /tmp/build/broker --serve /data
'
```

The broker prints its loopback port and keeps accepting clients until
shutdown. In another terminal, use `docker exec -it mq-server bash` to run
your C++ clients inside the same container. Use the printed port. The
protocol is binary, so plain text from netcat will not publish a message.

Press Ctrl+C in the first terminal for SIGINT, or run
`docker stop --time 30 mq-server` from another terminal for SIGTERM.
The broker allows five seconds for pending replies and then joins workers.
Docker can force termination if its own stop timeout expires.

To test both signals automatically, run the following command from the
project root. The test starts its own broker with temporary storage, uses
separate producer and consumer sockets and checks replay after restart.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build
  cmake --build /tmp/build --target dispatch_test --parallel 4
  ctest --test-dir /tmp/build -R "^broker_serve_cli$" --output-on-failure
'
```

## Use the blocking C++ client

Link the `tcp_client` CMake target. Pass the port printed by
`broker --serve-once` or Linux `broker --serve` to the client. Run both in the same loopback environment.
This example looks up a topic on an existing broker.

```cpp
#include "clients/TcpClient.hpp"
#include "protocol/ProtocolCodec.hpp"

mq::TopicResponse lookupOrders(std::uint16_t port)
{
    mq::TcpClient client(port);
    const auto query = mq::encodeRequest({mq::Operation::GetMetadata, 1, "orders", {}});
    return mq::decodeResponse(client.request(query));
}
```

Check the returned status before using the partition count. An absent topic
returns `Status::UnknownTopic`. For multiple operations keep the same client
alive as shown in the [broker integration test](tests/dispatch_test.cpp).
To run that test and the [client failure tests](tests/tcp_client_test.cpp)
from a configured macOS build, use the following commands.

```sh
cmake --build build/host --target tcp_client_test dispatch_test
ctest --test-dir build/host -R '^(tcp_client_exchange|broker_tcp)$' --output-on-failure
```

## Publish through the C++ Producer

Link the `producer` CMake target. Use an existing topic and keep the client
alive for the producer's lifetime. In this example, `orders` needs at least
two partitions because IDs start at zero.

```cpp
#include "clients/Producer.hpp"

mq::PublishResult publishOrder(mq::TcpClient &client)
{
    mq::Producer producer(client);
    return producer.publish("orders", 1, {"customer123", "Order created"});
}
```

To let the producer select the partition, omit the partition ID. Keep the
producer alive to reuse its most recent successful metadata lookup.

```cpp
mq::Producer producer(client);
const auto result = producer.publish("orders", {"customer123", "Order created"});
```

The same key bytes select the same partition while the count stays fixed.
With three partitions, `customer123` selects partition 0. Empty keys also
share one partition. Use explicit IDs to spread keyless messages.

On success, `result.status` is `mq::Status::Ok` and `result.partition_id` and
`result.offset` identify the record. Either number can be zero. A broker
error leaves both fields empty. Transport and malformed reply errors throw. If a reply
is lost, the message may already be on disk. The producer never retries.

The [integration test](tests/dispatch_test.cpp) creates the topic and
publishes over the same connection. Run it alongside the producer test
from a configured macOS build.

```sh
cmake --build build/host --target producer_test partition_routing_test dispatch_test
ctest --test-dir build/host -R '^(producer_publish|partition_routing|broker_tcp)$' --output-on-failure
```

### Publish a batch to one partition

With an existing `mq::Producer producer` and an `orders` topic, send related
events in order on partition 0.

```cpp
const auto ack = producer.publishBatch("orders", 0, {
    {"order-7", "created"},
    {"order-7", "paid"}
});
if (ack.status == mq::Status::Ok)
    std::cout << ack.offsets->first << " through " << ack.offsets->last << '\n';
```

Supply 1–256 messages within the 1 MiB frame body limit. Group messages
by partition before calling. A successful reply covers every offset in the
inclusive range after one `fsync()`. Invalid batches fail before writing.
After an I/O error or a lost reply, some or all records may already exist.
Retrying can duplicate records.

## Fetch through the C++ Consumer

Link the `consumer` target. Keep one consumer alive for each partition you
want to follow. This example resumes at the saved position on partition 1
of `orders` and prints up to ten records.

```cpp
#include "clients/Consumer.hpp"
#include <iostream>

void readOrders(mq::TcpClient &client)
{
    mq::Consumer consumer(client, "analytics", "orders", 1);
    const auto claim = consumer.claim();
    if (claim.status != mq::Status::Ok)
    {
        std::cerr << "Claim failed\n";
        return;
    }

    for (int i = 0; i < 10; ++i)
    {
        const auto result = consumer.fetch();
        if (result.status != mq::Status::Ok)
        {
            std::cerr << "Fetch failed\n";
            break;
        }
        if (result.records.empty())
            break;
        if (!(std::cout << result.records.front().message.payload << std::endl))
            break;

        const auto saved = consumer.commit();
        if (saved.status != mq::Status::Ok)
        {
            std::cerr << "Commit failed\n";
            break;
        }
    }
    const auto released = consumer.release();
    if (released.status != mq::Status::Ok)
        std::cerr << "Release failed\n";
}
```

`claim()` loads the group's committed offset (zero for a new group).
`fetch()` advances the local `nextOffset()`. An empty success means the
consumer has reached the current end. Call `commit()` only after processing
**all** records fetched so far. If processing fails, stop and claim again
to replay from the saved offset. Releasing a claim never commits progress.

### Fetch a batch

After a successful claim, use `consumer.fetch({64, 64 * 1024})` to request
up to 64 records with a combined 64 KiB budget. Each record costs 24 bytes
plus its key and payload. Both broker modes return up to 256 records.
`consumer.fetch()` still requests one.

A short batch can mean the next record would exceed the budget. Continue
from `nextOffset()` until an empty success. If the first record is too large,
the broker returns `InvalidRequest` and the cursor stays put. Retry with a
larger budget. Process the full batch before committing. If processing
fails partway through, reclaim to replay from the last commit.

Run the consumer and broker integration tests from a configured macOS build.

```sh
cmake --build build/host --target consumer_test dispatch_test
ctest --test-dir build/host -R '^(consumer_fetch|broker_tcp)$' --output-on-failure
```

## Test the bounded queue

The [queue test](tests/blocking_queue_test.cpp) covers capacity, FIFO order,
move-only items, concurrent delivery and shutdown. Run it repeatedly from
a configured macOS build to exercise different thread schedules.

```sh
cmake --build build/host --target blocking_queue_test
ctest --test-dir build/host -R '^blocking_queue$' --repeat until-fail:20 --output-on-failure
```

The full Docker suite also runs this test.

## Test the fixed worker pool

The [worker pool](include/concurrency/ThreadPool.hpp) runs tasks from a
bounded queue. For example, `mq::ThreadPool pool(2, 8)` allows two running
tasks and up to eight waiting tasks. The blocking broker still handles
requests on its calling thread.

The [pool test](tests/thread_pool_test.cpp) uses latches to occupy both
workers before testing overload, then verifies retry, exception handling
and shutdown. Run it from a configured macOS build.

```sh
cmake --build build/host --target thread_pool_test
ctest --test-dir build/host -R '^thread_pool$' --repeat until-fail:20 --output-on-failure
```

## Test non-blocking sockets

The [loopback test](tests/nonblocking_socket_test.cpp) checks idle sockets,
partial transfers, EOF and resuming a send after a slow reader drains data.
Run it from a configured macOS build or use the full Docker suite above.

```sh
cmake --build build/host --target nonblocking_socket_test
ctest --test-dir build/host -R '^nonblocking_socket$' --output-on-failure
```

Linux `--serve` uses non-blocking sockets. The two single-client modes use blocking I/O.

## Test Linux epoll readiness

On macOS, use the Docker image from the build instructions. The native
macOS build skips the Linux-only epoll target. Run this from the project root.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build
  cmake --build /tmp/build --target epoll_test
  ctest --test-dir /tmp/build -R "^epoll_readiness$" --output-on-failure
'
```

The [test](tests/epoll_test.cpp) opens two loopback connections inside
the container. It leaves one idle and checks read, write and half-close
notifications for the other. No separate client or published port is needed.

## Test non-blocking connection state

From the project root on macOS, run the loopback test with a configured host build.

```sh
cmake -S . -B build/host
cmake --build build/host --target connection_test
ctest --test-dir build/host -R '^connection_state$' --repeat until-fail:10 --output-on-failure
```

The full Docker suite also runs [this test](tests/connection_test.cpp).
It splits a request across reads, sends back-to-back frames and checks
that a slow reader receives every byte of a 1 MiB reply after a partial write.
It creates both ends of the connection automatically.

## Test the Linux Reactor loop

Run this from the project root using the same Docker image.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build
  cmake --build /tmp/build --target event_loop_test
  ctest --test-dir /tmp/build -R "^event_loop_clients$" --output-on-failure
'
```

The [test](tests/event_loop_test.cpp) holds one request halfway through
its body while another client receives a reply. A worker also queues replies
for two clients in reverse order. The Reactor wakes through `eventfd`, skips
a stale reply and sends each live client its own bytes. The test supplies
the response bodies and needs no separate broker process.

The same test also runs `dispatchOnce()` with a metadata handler. It fills
the task queue, verifies an OVERLOADED reply while the worker is busy,
then retries on the same socket and checks the successful response.

## Test worker response wakeups on Linux

Run the [response queue test](tests/response_queue_test.cpp) in Docker.
It passes 100 replies through a single queue slot and checks that shutdown
preserves accepted replies and releases producers waiting for space.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build
  cmake --build /tmp/build --target response_queue_test
  ctest --test-dir /tmp/build -R "^response_wakeup$" --output-on-failure
'
```

## Test the broker through the Linux Reactor

Run this from the project root on macOS with Docker Desktop running.
The [integration test](tests/broker_server_test.cpp) starts the server and
both TCP clients inside the container. No published port or separate
terminal is needed.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build
  cmake --build /tmp/build --target broker_server_test --parallel 4
  ctest --test-dir /tmp/build -R "^broker_reactor$" --output-on-failure
'
```

The producer publishes two records to partition 1 of `orders`. A consumer
on a second connection fetches each record. The test then reopens the
temporary data directory and reads both records again. The existing
`--serve-once` command still uses the blocking server.

## Test concurrent producers on Linux

The [concurrent producer test](tests/concurrent_producers_test.cpp) starts
four producers on separate TCP connections. A C++20 barrier releases them
together for each of eight rounds. In the first four rounds all producers
write to partition 0. In the remaining rounds two producers write to
partition 1 and two to partition 2.

After the producers finish, a consumer reads all 32 records. The test
checks each key and payload at the acknowledged offset, checks for gaps
and duplicates, and verifies that each partition ends where expected.
The order between producers may vary from run to run.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build -DCMAKE_BUILD_TYPE=Debug
  cmake --build /tmp/build --target concurrent_producers_test --parallel 4
  ctest --test-dir /tmp/build -R "^concurrent_producers$" --repeat until-fail:5 --output-on-failure
'
```

## Test graceful Reactor shutdown

The Linux tests request a stop after dispatch, drain a full response queue,
discard a partial request and exercise the timeout with a client that never
reads its reply. Run both tests from the project root.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build
  cmake --build /tmp/build --target event_loop_test broker_server_test --parallel 4
  ctest --test-dir /tmp/build -R "^(event_loop_clients|broker_reactor)$" --output-on-failure
'
```

`BrokerServer::run()` allows five seconds by default to finish pending replies.
The server still waits for accepted worker tasks to finish after that deadline.
See [shutdown behavior](docs/architecture.md#graceful-reactor-shutdown-phase-57).

## Test persistent consumer offsets

[OffsetStore](include/storage/OffsetStore.hpp) tracks the next offset to
process for each consumer group, topic and partition. After processing
records 0 through 6, commit 7. Reopening the store restores 7 for that
group while a new group starts at 0. The broker opens `consumer-offsets.dat`
in its data directory and creates it if missing.
The TCP consumer still tracks its position locally.

Run the [test](tests/offset_store_test.cpp) from the project root on macOS.
The full Linux Docker suite also includes it.

```sh
cmake -S . -B build/host
cmake --build build/host --target offset_store_test
ctest --test-dir build/host -R '^offset_store$' --output-on-failure
```

## Test consumer partition ownership

The [assignment test](tests/consumer_assignments_test.cpp) starts eight
threads competing for one group, topic and partition. It checks that exactly
one connection wins and that a previous owner cannot release a replacement's
claim. Different groups can claim the same partition independently.

```sh
cmake -S . -B build/host
cmake --build build/host --target consumer_assignments_test
ctest --test-dir build/host -R '^consumer_assignments$' --repeat until-fail:20 --output-on-failure
```

This standalone test also runs in Docker.

## Test broker commits and resume

The [broker API test](tests/broker_offsets_test.cpp) commits offset 1,
hands the partition to another connection and fetches record 1. It reopens
the broker before committing that record and verifies that record 1 replays.
It also races a commit against release and checks the replacement's offset.

```sh
cmake -S . -B build/host
cmake --build build/host --target broker_offsets_test
ctest --test-dir build/host -R '^broker_offsets$' --repeat until-fail:20 --output-on-failure
```

## Test consumer group operations over TCP

Both broker modes accept `CLAIM`, `COMMIT_OFFSET` and `RELEASE`. Send all
three on the same TCP connection. Claim returns the next committed offset.
After successfully processing a contiguous range, commit the next offset
to process. Fetching alone leaves the committed offset unchanged.

FETCH requires the connection that claimed the group, topic and partition.
Use `release()` for a planned handoff. If the connection drops, the Linux
broker releases all its claims when it detects the disconnect. A replacement
may briefly see `ClaimConflict` and can retry `claim()`. It resumes at the
last committed offset, so previously fetched records can be delivered again.

The [TCP integration test](tests/dispatch_test.cpp) uses two live connections
to check ownership conflicts, release, handoff and resume after restart.
The [Reactor test](tests/broker_server_test.cpp) disconnects an owner after
committing one record and reading another. A standby consumer claims the
partition on the running broker and receives the second record again.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build
  cmake --build /tmp/build --target dispatch_test broker_server_test --parallel 4
  ctest --test-dir /tmp/build -R "^(broker_tcp|broker_serve_cli|broker_reactor)$" --output-on-failure
'
```

## Test concurrent consumers and independent replay

The [Linux integration test](tests/concurrent_consumers_test.cpp) publishes
four records to each of three partitions. Two groups each use three TCP
connections, one per partition. While all six claims are active, a fourth
`analytics` consumer tries to claim partition 1 and fetch from it. The broker
rejects both requests.

Both groups read all 12 records. They commit different next offsets so the
test can check independent progress after a clean broker restart.

| Group | Saved offsets for P0, P1, P2 | Records replayed after restart |
| --- | --- | --- |
| `analytics` | 4, 4, 4 | None |
| `audit` | 1, 2, 3 | 3 from P0, 2 from P1, 1 from P2 |

Run from the repository root with Docker Desktop running.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build
  cmake --build /tmp/build --target concurrent_consumers_test --parallel 4
  ctest --test-dir /tmp/build -R "^concurrent_consumers$" --repeat until-fail:5 --output-on-failure
'
```

## Test recovery after a broker process crash

Run this in the Mac terminal from the repository root with Docker Desktop
running. The [Linux test](tests/dispatch_test.cpp) launches its own broker
processes and uses a temporary data directory inside the container.

```sh
docker run --rm --network none -v "$PWD:/workspace:ro" message-queue-dev sh -ec '
  cmake -S . -B /tmp/build -DCMAKE_BUILD_TYPE=Release
  cmake --build /tmp/build --target dispatch_test --parallel 6
  ctest --test-dir /tmp/build -R "^broker_crash_recovery$" --repeat until-fail:5 --output-on-failure
'
```

Each run starts `broker --serve` three times on the same directory.

1. Publish records 0 and 1. The analytics group processes record 0, commits
   next offset 1, then fetches record 1 without committing it. Publish
   records 2 and 3 and send `SIGKILL` after the batch acknowledgement.
2. Restart. A fresh group verifies the keys, payloads and offsets of all
   four records. Analytics resumes at 1 and reads records 1–3. Send
   `SIGKILL` again after the broker acknowledges next offset 4.
3. Restart. Analytics resumes at offset 4 and receives an empty fetch. Verify
   the next publish receives offset 4 and the consumer can fetch it.

The test verifies both termination signals with `waitpid`. The broker uses
`fsync()` before acknowledging each publish batch and each advancing offset
commit. The operating system and its page cache survive this test. Power loss
and storage device failure remain untested.

## Phase 7 single-message baseline

Run the [benchmark](benchmarks/single_message.cpp) from the repository root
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

Both [the client](src/network/FrameIO.cpp) and
[the Reactor](src/network/Connection.cpp) send a frame's header and body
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
Sustained throughput and latency under concurrent load remain unmeasured.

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

The [workload](benchmarks/EndToEnd.cpp) runs three producers and three
consumers in one group alongside the Linux broker in one process. Each pair
uses separate loopback TCP connections and one dedicated partition. The
broker has four workers and queue capacity 64. TCP_NODELAY is enabled.

Each producer sends 2,048 batches of 64 records with 256-byte payloads.
The broker flushes each publish before acknowledging it. Each consumer
fetches up to 64 records, verifies each partition-specific payload and
offset, then waits for the flushed offset commit before fetching again.
Empty polls sleep for 100 microseconds. The test checks every publish
range and commit reply. A [short test](tests/end_to_end_test.cpp) also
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

## Start here

- [Requirements](docs/requirements.md)
- [Architecture](docs/architecture.md)
- [Message lifecycle](docs/message_lifecycle.md)
- [Design decisions](docs/design_decision.md)
- [Protocol and record contracts](docs/protocol.md)
- [Implementation roadmap](docs/implementation.md)
- [Proposed file structure](docs/file_structure.md)
- [Codex working agreement](docs/codex.md)

Codex should read AGENTS.md before implementing any phase.
