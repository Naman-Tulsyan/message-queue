# Proposed repository layout

Create files incrementally as needed; this is a guide, not a requirement to scaffold empty classes or files.

```text
message-queue/
├── AGENTS.md
├── README.md
├── CMakeLists.txt             # C++20 executable and CTest startup test
├── Dockerfile                 # Linux development environment
├── .gitignore
├── include/
│   ├── network/               # TcpServer, EventLoop, Connection
│   ├── protocol/              # Message, Record, Request, Response, ProtocolCodec
│   ├── concurrency/           # BlockingQueue<T>, ThreadPool
│   ├── broker/                # Broker, Topic, Partition, ConsumerAssignments
│   ├── storage/               # AppendLog, LogSegment, OffsetIndex, OffsetStore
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
│   ├── Consumer.cpp
│   └── examples/
├── tests/
├── benchmarks/
├── docs/
│   ├── requirements.md
│   ├── design_decision.md
│   ├── architecture.md
│   ├── message_lifecycle.md
│   ├── protocol.md
│   ├── file_structure.md
│   ├── implementation.md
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
