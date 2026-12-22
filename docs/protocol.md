# Protocol and storage contracts

This is the intended v1 baseline. Finalize exact field encoding when implementing the protocol and storage phases; update this document and tests together rather than relying on native C++ struct layout.

## TCP wire framing

- A frame starts with a 32-bit unsigned length in network byte order (big-endian), counting bytes after the length field.
- Body begins with protocol version (u8), operation code (u8), request ID (u32), followed by operation-specific data. Responses additionally contain a status code (u16).
- Specify all integer encodings explicitly. Encode strings and binary blobs as a u32 length plus bytes. Arrays use a bounded u32 item count followed by elements. Payloads may contain arbitrary bytes including NULs.
- Validate frame length, version, opcode, nested lengths, message and batch limits before allocating or decoding. Do not cast a received buffer to a native struct.
- Correlate every response to its request ID; a connection's identity is internal, not supplied by the client.
- Initial client uses one outstanding request per connection. Handle incomplete reads, multiple frames in a buffer, partial writes, disconnects, and backpressure.

## Operations

| Operation | Request data | Success response |
| --- | --- | --- |
| CREATE_TOPIC | topic, partition count, settings | metadata |
| GET_METADATA | topic | partition count and settings |
| PUBLISH | topic, partition, array of key/payload messages | first and last assigned offset |
| CLAIM | group, topic, partition | next committed offset |
| FETCH | group, topic, partition, start offset, max records, max bytes | array of Records, next fetch offset |
| COMMIT_OFFSET | group, topic, partition, next offset | persisted next offset |
| RELEASE | group, topic, partition | released |
| GET_OFFSET | group, topic, partition | next committed offset |
| DELETE_TOPIC | topic | success (later phase) |

Use explicit errors for invalid frames, unknown topic/partition, invalid offsets, ownership conflicts, overload, I/O failure and unsupported operation. Document numeric opcode/status mappings in the implementation phase.

## In-memory values (Phase 2.1)

[Message](../include/protocol/Message.hpp) owns its key and payload as byte
strings. Both can be empty or contain embedded NUL bytes. Use explicit lengths
when constructing strings from raw buffers. [Record](../include/protocol/Record.hpp)
owns a message and adds a 64-bit unsigned partition offset and a 64-bit unsigned
Unix timestamp in milliseconds. The caller supplies both values. A record has
no pointers into the original input buffer.

## Persistent record format

Proposed record: u32 body length, u64 logical offset, u64 timestamp (milliseconds since epoch), u32 key length, key bytes, u32 payload length, payload bytes. Use explicit byte order (big-endian is the baseline), validate all nested sizes and maximum record length. No checksum in v1. The record body length excludes the leading length field.

- One log per partition; segment filename uses its base logical offset, e.g. 00000000000000000000.log.
- Logical offsets are not byte positions. Sparse index entries map selected logical offsets to file byte positions. Rebuild indexes from the log at startup initially.
- Retry partial file writes correctly and surface failures. Do not advance the visible offset on failed append. A partially failed write or flush can leave ambiguity; fail the partition or recover its tail before accepting further appends.
- On recovery, scan with bounded record lengths and monotonic offset validation, truncate an incomplete active tail only. Unexpected interior corruption is an error. Without checksums, silent corruption may go undetected.
- Durable ACK requires successful data flush, including necessary filesystem metadata persistence for new segments. Offset metadata must also be persisted before durable commit ACK.
- Retention removes sealed segments, not individual acknowledged records. Restore the retained starting offset on restart.

## Consumer ownership and progress

Use a connection-scoped claim for each (group, topic, partition). Serialize ownership changes against commits; a worker from a disconnected owner must not advance the replacement owner's progress. Multiple independent groups may claim the same partition. Only one active consumer per group/partition. Store next offset, not last processed offset. Empty fetch at end is success; offset below retained start reports out-of-range. Default new groups to earliest retained offset.
