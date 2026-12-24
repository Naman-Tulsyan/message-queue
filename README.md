# High-performance C++ message broker

A learning-oriented, single-node, persistent message broker for Linux. The project explores network programming, concurrent request handling, partitioned append-only storage, reliable consumption and measurable performance.

## Intended capabilities

- Multiple producers publish concurrently over TCP.
- Multiple consumers process messages concurrently across topic partitions.
- Consumers in one group share partition-level work; independent groups replay the same stream with independent offsets.
- Messages persist on disk, can be fetched in batches and replayed within the retention window.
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

Keep `topic-metadata.dat` and the `topics/` tree together in the same data
directory. Reopen with a record limit that covers existing messages. For
logs created before Phase 3.4, register each topic once with its original
partition count. An absent metadata file starts an empty registry.

The final command prints
`Message broker development build` and exits. The default command starts no listener.
Docker removes the container and build files on exit, so each run recompiles.

## Try the blocking TCP echo demo

The [loopback test](tests/tcp_server_test.cpp) runs in the Docker suite.
For an interactive demo with a local C++20 compiler and CMake, run these
commands in one terminal.

```sh
cmake -S . -B build/host
cmake --build build/host --target broker
./build/host/broker --echo-once
```

In a second terminal on the same machine, run `nc 127.0.0.1 PORT` using
the printed port number. Type a line and press Enter to see the echo.
Close the client with Ctrl+C. The server exits after that connection.
The demo only echoes bytes. It does not read or write broker data.
When running inside Docker, the client must share the container's loopback.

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
