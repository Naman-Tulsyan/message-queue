# Design decisions

See the [message walkthrough](message_lifecycle.md) for the runtime path and the [interview guide](interview.md) for benchmark interpretation.

| Decision | Rationale and trade-off |
| --- | --- |
| Single-node partitioned log broker | Demonstrates queue and pub/sub concepts without distributed consensus; cannot survive disk/machine loss. |
| TCP, length-prefixed binary protocol | Persistent connections, batching and efficient framing. TCP is a byte stream; handle partial reads/writes explicitly. |
| Linux epoll Reactor + worker pool | One network event loop can serve multiple connections; disk/business operations execute in workers rather than blocking the network thread. The blocking mode remains available for single-client tests. |
| Bounded mutex/condition-variable queues | Simple, safe and testable; benchmark contention before considering optimizations. No custom lock-free queue. |
| Per-partition mutex | Serialize offset assignment and log mutations within one partition; independent partitions may progress in parallel. Shared worker scheduling does not imply network-arrival ordering. |
| One append-only log per partition | Rebuild the full boundary index on startup. Disk usage and index memory grow with the workload. Defer segmentation, sparse indexing and retention. |
| Flush before ACK | One fsync covers one producer-supplied batch. Larger batches reduce flushes per message and hold the partition mutex longer. |
| Pull-based batched consumption | Consumers control their fetch speed and batch size; the application decides when to retry an empty fetch. |
| Consumer groups with explicit assignment | One owner per group/topic/partition, multiple partition owners per group, independent groups. Reject conflicting claims; release on disconnect. No automatic rebalance initially. |
| Persist next offset | Resume at the first unprocessed record. Commit after processing; retries may duplicate effects. Consumers must handle duplicates when required. |
| Fixed partitions, stable key hash | Related keys preserve partition affinity when count is unchanged; callers can also supply explicit partition IDs. Do not rely on implementation-specific std::hash across clients. |
| Docker/Linux on macOS | Standard Linux build/runtime and epoll support. Keep persistent data in a mounted volume when testing restart durability. C++20 and CMake. |
| No record checksum | Detect incomplete records through bounded framing and valid offsets; cannot detect all silent corruption. Unexpected interior corruption is an error, not a reason to silently drop later messages. |

## Messaging model

The broker uses one stored record per partition offset, retained independently of consumer progress.

- **Work sharing:** Consumers in one group own separate partitions, so work is processed in parallel without normal duplicate assignment inside that group.
- **Publish/subscribe:** Different groups independently consume the same stream.
- **Limits:** A group with more consumers than partitions has idle members. A consumer may own more than one partition. Partition order describes log order, not completion order if application processing is parallelized.

An offset commit updates group progress and leaves the record available for replay.
