# Development and testing

For a first run on Windows or macOS, follow the [Docker quick start](../README.md#quick-start).
Inside that container, run `ctest --test-dir /tmp/build --output-on-failure`
for the entire Linux suite. The commands below are individual recipes
for macOS Terminal or a POSIX shell on the host.

[Echo demo](#try-the-blocking-tcp-echo-demo) · [Linux server](#run-the-concurrent-linux-broker) ·
[Consumer groups](#test-concurrent-consumers-and-independent-replay) · [Crash recovery](#test-recovery-after-a-broker-process-crash)

## Build and test on macOS

Start Docker Desktop and run these commands from the project root.
Build the Linux toolchain once and repeat this step when the Dockerfile changes.
The Dockerfile installs the compiler and CMake. The source is mounted at runtime.

```sh
docker build -t message-queue-dev .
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
[partition test](../tests/partition_test.cpp) exercises publishing and fetching
messages directly through the C++ API using temporary log files. The
[topic test](../tests/topic_test.cpp) shows how to select a partition explicitly
and reopen a topic. The [broker test](../tests/broker_test.cpp) shows how to
register multiple topics and route messages by name and partition ID.
The [recovery test](../tests/broker_recovery_test.cpp) opens a second broker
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

The raw echo demo accepts plain text. The separate [framing test](../tests/frame_io_test.cpp)
sends binary length prefixes and bodies over loopback. To run just that test
after configuring the macOS build above, use these commands.

```sh
cmake --build build/host --target frame_io_test
ctest --test-dir build/host -R '^tcp_framing$' --output-on-failure
```

The full Docker test command also runs this test.

## Test binary protocol request and response bodies

The [protocol codec test](../tests/protocol_codec_test.cpp) checks the
[wire format](protocol.md#topic-request-and-response-bodies-phase-43a)
for creating a topic and looking up its partition count. The
[publish test](../tests/publish_codec_test.cpp) checks binary messages, size
limits and returned offsets. The [fetch test](../tests/fetch_codec_test.cpp)
checks record batches, next offsets and empty responses. The
[group test](../tests/group_codec_test.cpp) checks exact bytes, ownership errors
and malformed [CLAIM, COMMIT_OFFSET and RELEASE bodies](protocol.md#consumer-group-bodies-phase-63b).
Run the codec tests without a listening server from a configured macOS build.

```sh
cmake --build build/host --target protocol_codec_test publish_codec_test fetch_codec_test group_codec_test
ctest --test-dir build/host -R '^(protocol|publish|fetch|group)_codec$' --output-on-failure
```

## Run the broker over TCP

From the project root, run the [end-to-end test](../tests/dispatch_test.cpp)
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

The server prints its port and serves multiple [binary requests](protocol.md)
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

## Test the bounded queue

The [queue test](../tests/blocking_queue_test.cpp) covers capacity, FIFO order,
move-only items, concurrent delivery and shutdown. Run it repeatedly from
a configured macOS build to exercise different thread schedules.

```sh
cmake --build build/host --target blocking_queue_test
ctest --test-dir build/host -R '^blocking_queue$' --repeat until-fail:20 --output-on-failure
```

The full Docker suite also runs this test.

## Test the fixed worker pool

The [worker pool](../include/concurrency/ThreadPool.hpp) runs tasks from a
bounded queue. For example, `mq::ThreadPool pool(2, 8)` allows two running
tasks and up to eight waiting tasks. The blocking broker still handles
requests on its calling thread.

The [pool test](../tests/thread_pool_test.cpp) uses latches to occupy both
workers before testing overload, then verifies retry, exception handling
and shutdown. Run it from a configured macOS build.

```sh
cmake --build build/host --target thread_pool_test
ctest --test-dir build/host -R '^thread_pool$' --repeat until-fail:20 --output-on-failure
```

## Test non-blocking sockets

The [loopback test](../tests/nonblocking_socket_test.cpp) checks idle sockets,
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

The [test](../tests/epoll_test.cpp) opens two loopback connections inside
the container. It leaves one idle and checks read, write and half-close
notifications for the other. No separate client or published port is needed.

## Test non-blocking connection state

From the project root on macOS, run the loopback test with a configured host build.

```sh
cmake -S . -B build/host
cmake --build build/host --target connection_test
ctest --test-dir build/host -R '^connection_state$' --repeat until-fail:10 --output-on-failure
```

The full Docker suite also runs [this test](../tests/connection_test.cpp).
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

The [test](../tests/event_loop_test.cpp) holds one request halfway through
its body while another client receives a reply. A worker also queues replies
for two clients in reverse order. The Reactor wakes through `eventfd`, skips
a stale reply and sends each live client its own bytes. The test supplies
the response bodies and needs no separate broker process.

The same test also runs `dispatchOnce()` with a metadata handler. It fills
the task queue, verifies an OVERLOADED reply while the worker is busy,
then retries on the same socket and checks the successful response.

## Test worker response wakeups on Linux

Run the [response queue test](../tests/response_queue_test.cpp) in Docker.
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
The [integration test](../tests/broker_server_test.cpp) starts the server and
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

The [concurrent producer test](../tests/concurrent_producers_test.cpp) starts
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
See [shutdown behavior](architecture.md#graceful-reactor-shutdown-phase-57).

## Test persistent consumer offsets

[OffsetStore](../include/storage/OffsetStore.hpp) tracks the next offset to
process for each consumer group, topic and partition. After processing
records 0 through 6, commit 7. Reopening the store restores 7 for that
group while a new group starts at 0. The broker opens `consumer-offsets.dat`
in its data directory and creates it if missing.
The TCP consumer tracks fetch progress locally and persists it on an explicit commit.

Run the [test](../tests/offset_store_test.cpp) from the project root on macOS.
The full Linux Docker suite also includes it.

```sh
cmake -S . -B build/host
cmake --build build/host --target offset_store_test
ctest --test-dir build/host -R '^offset_store$' --output-on-failure
```

## Test consumer partition ownership

The [assignment test](../tests/consumer_assignments_test.cpp) starts eight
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

The [broker API test](../tests/broker_offsets_test.cpp) commits offset 1,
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

The [TCP integration test](../tests/dispatch_test.cpp) uses two live connections
to check ownership conflicts, release, handoff and resume after restart.
The [Reactor test](../tests/broker_server_test.cpp) disconnects an owner after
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

The [Linux integration test](../tests/concurrent_consumers_test.cpp) publishes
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
running. The [Linux test](../tests/dispatch_test.cpp) launches its own broker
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
