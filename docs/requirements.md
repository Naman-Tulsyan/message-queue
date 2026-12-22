# Project requirements

## Goal and scope

Build a high-throughput, persistent, multithreaded message broker in C++20 as a practical systems engineering and interview project. Use one Linux broker process on one machine, developed inside Docker on macOS. Prioritize correctness, clarity, and measurable improvements over feature count.

The broker is the server. Producers and consumers are separate TCP clients; the broker does not execute their business logic.

## Functional requirements

1. Create named topics with a fixed configurable number of partitions; persist topic metadata and restore it on restart.
2. Accept messages from multiple concurrent producers. Support explicit partition selection initially and stable key-based partitioning once metadata discovery is available.
3. Store records in per-partition append-only disk logs with broker-assigned, monotonically increasing logical offsets.
4. Fetch bounded batches of records starting at a requested offset. Support concurrent consumers of different partitions.
5. Support multiple consumers within the same consumer group: one active consumer owns a given partition within that group, and different group members process different partitions simultaneously. Initially assign partitions explicitly; reject a second active owner of the same group/topic/partition. Release ownership at disconnect or graceful unsubscribe so a replacement can resume from the committed offset.
6. Support multiple independent consumer groups. They may read the same partition simultaneously and maintain independent progress without duplicating records.
7. Persist the next offset to be processed per (group, topic, partition). Consumers commit only after successful processing of a contiguous prefix, enabling replay after restart and at-least-once processing under the stated assumptions.
8. Recover records and metadata after normal restart or an incomplete trailing write.
9. Support bounded message sizes, batch sizes, internal queues and connection buffers. On overload, return a retryable error or apply backpressure.
10. Support batch publishing, batch fetching, log segmentation, sparse indexing and configurable segment-based retention. Report an explicit error if a requested offset has expired.
11. Support safe administrative topic deletion as a later milestone (reject deletion while active assignments or requests exist; do not expose unsafe filesystem paths).

## Non-functional goals

| Area | Target / semantics |
| --- | --- |
| Throughput | Explore 100,000+ small messages/sec as a stretch goal; measure actual results, in messages/sec and MB/sec. |
| Latency | Aim for low-millisecond broker latency under normal load; measure p50, p95 and p99 and report workload. |
| Concurrency | Multiple simultaneous TCP clients, configurable worker pool and parallel operations on different partitions. |
| Ordering | Per-partition append order. No global ordering across partitions. One outstanding publish batch per producer connection in the initial client preserves that client's submission order. |
| Durability | A durable publish ACK is sent only after a successful configured disk flush. Buffered ACKs, if supported later, are explicitly weaker. |
| Delivery | At least once for retained, durably stored messages when the consumer retries and commits only after successful processing. Duplicates are possible; arbitrary external effects are not guaranteed exactly once. |
| Resource bounds | Configurable limits; no unbounded queue or network-buffer growth. |
| Design | Simple C++20 ownership, RAII, mutex-based synchronization, tests and clear interfaces. |

## Explicitly outside scope

- Multiple broker nodes, replication, leader/follower architecture, consensus or automatic broker failover.
- Distributed or automatic consumer group balancing in the initial version. Explicit partition assignments and connection-scoped ownership are sufficient; lightweight automatic reassignment can be considered only after the core is complete.
- Dead-letter queues, custom lock-free MPMC queues, record checksums, exactly-once transactions, complex compression and production authentication/TLS.
- Unlimited retention or permanent machine/disk failure protection.

Partitioning enables intra-broker parallelism and gives a path toward future horizontal scaling, but this project does not implement distributed scaling. Demo locally or on a trusted network; it is not an Internet-facing production service.
