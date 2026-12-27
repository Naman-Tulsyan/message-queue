# Repository layout

Headers live under `include/`. The source tree mirrors those modules except for the client library, which lives in `clients/`. The data tree shows an example after creating a two-partition topic.

```text
message-queue/
├── AGENTS.md
├── README.md
├── CMakeLists.txt             # C++20 executable and CTest startup test
├── Dockerfile                 # Linux development environment
├── .gitignore
├── include/
│   ├── network/               # TcpServer, EventLoop, Connection
│   ├── protocol/              # Message, Record, ConsumerNames, ProtocolCodec
│   ├── concurrency/           # BlockingQueue<T>, ThreadPool
│   ├── broker/                # Broker, Topic, Partition, ConsumerAssignments
│   ├── storage/               # AppendLog, RecordCodec, OffsetStore
│   └── clients/               # TcpClient, Producer, Consumer
├── src/
│   ├── main.cpp
│   ├── network/
│   ├── protocol/
│   ├── concurrency/
│   ├── broker/
│   └── storage/
├── clients/
│   ├── TcpClient.cpp
│   ├── Producer.cpp
│   └── Consumer.cpp
├── tests/
├── benchmarks/               # Single-operation comparisons and concurrent workload
├── docs/
│   ├── benchmarks.md
│   ├── clients.md
│   ├── testing.md
│   ├── requirements.md
│   ├── design_decision.md
│   ├── architecture.md
│   ├── message_lifecycle.md
│   ├── protocol.md
│   ├── file_structure.md
│   ├── implementation.md
│   ├── interview.md
│   └── codex.md
└── data/                      # runtime, ignored by Git
    ├── topics/
    │   └── orders/
    │       ├── partition-0/
    │       │   └── 00000000000000000000.log
    │       └── partition-1/
    ├── topic-metadata.dat
    └── consumer-offsets.dat
```

Use configurable data directory rather than a hard-coded absolute path. Do not track build artifacts or runtime logs. Use a mounted Docker volume for persistent runtime data. Headers and source files should mirror modules where practical; template implementations such as BlockingQueue<T> may live in headers.
