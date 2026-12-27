# C++20 Message Broker

A single-node Linux broker that stores messages in partitioned logs. Producers publish over TCP. Consumer groups read independently and resume from their last committed offset after a restart.

- **Concurrency** — An epoll event loop handles sockets while a bounded worker pool processes requests.
- **Persistence** — One `fsync()` per publish batch before acknowledgement. Batches support up to 256 messages.
- **Performance** — [87,602 records/s median](docs/benchmarks.md#end-to-end-benchmark) across three short Docker runs with three producers and three consumers committing every 64 records.

## Quick start

Start [Docker Desktop](https://www.docker.com/products/docker-desktop/). On Windows, use Linux containers. The Docker image includes CMake and a C++20 compiler.

**1. Get the code.** In macOS Terminal or Windows PowerShell, clone the repository with Git. Alternatively, use **Code → Download ZIP** on GitHub, extract it and open a terminal in the folder containing `Dockerfile`.

```sh
git clone https://github.com/Naman-Tulsyan/message-queue.git
cd message-queue
```

**2. Open the Docker shell.** Run both commands from the repository root.

```sh
docker build -t message-queue-dev .
docker run --rm --init -it --name mq-quickstart -v "${PWD}:/workspace:ro" -v mq-data:/data message-queue-dev bash
```

**3. Build and run the demo inside Docker.** At the `/workspace` prompt, paste these commands.

```sh
cmake -S . -B /tmp/build -DCMAKE_BUILD_TYPE=Release
cmake --build /tmp/build --parallel 4
/tmp/build/end_to_end_benchmark "$(mktemp -d)/demo"
```

The demo starts its own broker, publishes and consumes **393,216 messages**, verifies each payload, and exits. Look for `messages=393216`, throughput and latency in the output.

To run the tests in the same shell, use `ctest --test-dir /tmp/build --output-on-failure`.

## Run the broker

For a persistent server, run this at the same Docker prompt.

```sh
/tmp/build/broker --serve /data
```

The broker prints `Listening on 127.0.0.1:<port>`. [Send your own message](docs/clients.md#send-your-own-message) from a second terminal using that port. The broker listens inside the container.

Press **Ctrl+C** to stop the broker, then type `exit` to leave Docker. The `mq-data` volume keeps server data. The temporary build and demo data disappear when you exit.

## Learn more

[Architecture](docs/architecture.md) · [Message flow](docs/message_lifecycle.md) · [Benchmarks](docs/benchmarks.md) · [Testing](docs/testing.md) · [Protocol](docs/protocol.md) · [Interview guide](docs/interview.md)
