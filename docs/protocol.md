# Protocol and storage contracts

This is the intended v1 baseline. Finalize exact field encoding when implementing the protocol and storage phases; update this document and tests together rather than relying on native C++ struct layout.

## TCP wire framing

Phase 4.2 implements the outer frame in [FrameIO](../include/network/FrameIO.hpp).
`sendFrame` and `receiveFrame` accept a caller-supplied body limit. Bodies
must be nonempty and fit that limit. For example, the bytes `00 00 00 03 41 00 FF`
carry three body bytes, including a NUL. The prefix excludes its own four bytes.

`receiveFrame` checks the length before allocating and reads exactly one body.
It returns `std::nullopt` on clean EOF between frames. A partial prefix or
body raises `std::runtime_error`. A zero length raises `std::invalid_argument`
and an oversized length raises `std::length_error`. Close the connection on
a receive error because unread bytes may remain. The raw echo demo bypasses framing.

### Topic request and response bodies (Phase 4.3a)

[ProtocolCodec](../include/protocol/ProtocolCodec.hpp) encodes one version 1
body. All integers are unsigned and big-endian. FrameIO adds the outer length.

| Operation | Code | Fields after version (u8), code (u8), request ID (u32) |
| --- | --- | --- |
| CREATE_TOPIC | 1 | name length (u32), name bytes, partition count (u32) |
| GET_METADATA | 2 | name length (u32), name bytes |

A topic name occupies 1–255 bytes. The names `.` and `..`, slash and NUL bytes
are invalid. Partition counts must be positive. No per-topic settings are
encoded in this increment.

Responses repeat the version, operation and request ID, then carry a u16
status. Success includes a positive u32 partition count. Error bodies end
after the status. The caller is responsible for matching the response to
the outstanding request.

| Status | Code |
| --- | --- |
| OK | 0 |
| INVALID_REQUEST | 1 |
| UNKNOWN_TOPIC | 2 |
| TOPIC_EXISTS | 3 |
| IO_ERROR | 4 |
| OVERLOADED | 7 |

Malformed bodies, unsupported codes and extra bytes raise
`std::invalid_argument`. The codec performs no network or broker operations.

### Publish bodies (Phase 4.3b)

PUBLISH uses opcode 3. Both directions start with version 1 (u8), opcode
(u8) and request ID (u32). All integers use big-endian byte order.

| Request field | Encoding |
| --- | --- |
| Topic | u32 name length followed by name bytes, with the same rules as CREATE_TOPIC |
| Partition ID | u32 |
| Message count | u32, at least one |
| Each message in order | u32 key length, key bytes, u32 payload length, payload bytes |

Keys and payloads can be empty and can contain arbitrary bytes. Pass
`PublishLimits` to both request functions. The body limit includes the common
header and excludes the outer frame length. The message limit counts the
combined key and payload bytes, excluding both lengths. The count limit
bounds how many messages the decoder may allocate. The storage record adds
28 bytes to each message, so account for that when choosing limits.

Responses add a u16 status. OK (0) requires two inclusive u64 offsets,
first then last. A single message has equal offsets. INVALID_REQUEST (1),
UNKNOWN_TOPIC (2), IO_ERROR (4), UNKNOWN_PARTITION (5) and OVERLOADED (7)
carry no offsets.
The codec rejects reversed ranges. Matching the response ID and range to
the original request belongs to the caller.

### Key routing

The producer sends a concrete partition ID in every PUBLISH request.
For automatic selection, compute FNV-1a using a 64-bit unsigned accumulator
initialized to 14695981039346656037. For each unsigned key byte in order,
XOR the accumulator with that byte and multiply by 1099511628211 modulo
2^64. Include embedded zeros. Take the final value modulo the positive
partition count. The payload and topic name do not enter the hash.

| Key bytes (hex) | Partition count | Selected ID |
| --- | ---: | ---: |
| 68 65 6c 6c 6f | 7 | 5 |
| empty | 7 | 2 |
| 6b 00 ff | 11 | 4 |

### Fetch bodies (Phase 4.3c)

FETCH uses opcode 4. Both directions start with version 1 (u8), opcode
(u8) and request ID (u32). All integers are unsigned and big-endian.

| Request field in order | Encoding |
| --- | --- |
| Consumer group | u32 length followed by 1–255 bytes, excluding NUL |
| Topic | u32 length followed by a valid topic name |
| Partition ID | u32 |
| Start offset | u64 |
| Maximum records | u32 |
| Maximum record bytes in the batch | u32 |

Both requested limits must be positive and within the supplied ceilings.
For responses, pass the accepted request limits. A successful response
includes status OK (u16, value 0), record count (u32), records in order,
then the next fetch offset (u64). Each record has an offset (u64), a Unix
timestamp in milliseconds (u64), then key and payload as u32-length-prefixed
blobs. Thus each record consumes 24 bytes plus key and payload. There is
no outer storage-record length on the wire. Reserve 20 additional bytes
in the frame body for the response header, count and next offset.

Offsets must be consecutive and end immediately before the next offset.
At log end the responder returns zero records and repeats the requested
start offset. The caller matches the start offset and ID to the request.
The next fetch offset does not commit consumer progress.

Error responses end after the u16 status. Allowed errors are INVALID_REQUEST
(1), UNKNOWN_TOPIC (2), IO_ERROR (4), UNKNOWN_PARTITION (5),
OFFSET_OUT_OF_RANGE (6), OVERLOADED (7) and NOT_OWNER (9). FETCH returns
NOT_OWNER when the connection lacks the specified group partition claim.

### Blocking dispatcher limits (Phase 4.4)

The executable accepts 1 MiB frame bodies and at most 128 partitions per
CREATE_TOPIC request. PUBLISH accepts 1–256 messages for one partition
within the frame limit. Each key and payload together must leave 44 bytes
for the FETCH response header, record fields and next offset. Both broker
modes reject invalid batches before writing. A successful response covers
the whole batch in request order after one log flush. Recovery after an
interrupted write can retain a complete prefix of an unacknowledged batch.

FETCH accepts a positive record count and a byte budget up to 1 MiB minus
20 bytes. Both server modes return the longest contiguous prefix that fits
the requested count, requested bytes and a server cap of 256 records.
Larger requested counts are accepted. A record that would exceed the budget
stays at the next fetch offset. If even the first record cannot fit, the
result is INVALID_REQUEST. At log end an empty success preserves the start
offset. Reading beyond it returns OFFSET_OUT_OF_RANGE.
FETCH requires a claim on the same connection for the group, topic and partition.

Malformed bodies with a valid version, operation and request ID get
INVALID_REQUEST and the session can continue. Invalid framing, incomplete
headers, unknown versions or unsupported operations end the connection.

### Worker overload (Phase 5.5c)

All operations accept OVERLOADED (7). The eight-byte error body repeats
the version, operation and request ID and ends with the u16 status. The
Reactor sends it when the pool is full or closed, before the handler runs.
The caller may retry later on the same connection if service resumes.
Clients do not retry automatically. An IO_ERROR provides no such guarantee
about whether the operation ran.

### Consumer group bodies (Phase 6.3b)

All three operations use the same six-byte v1 request header and big-endian
integers. After the header, encode the group and topic as two separate
u32-length-prefixed strings using the FETCH name rules, then the partition
ID (u32). Only COMMIT_OFFSET appends a next offset (u64). The maximum body
size is 528 bytes for CLAIM and RELEASE, or 536 for COMMIT_OFFSET. Connection
identity comes from the server and has no wire field.

| Operation | Code | Successful response after the eight-byte response header |
| --- | --- | --- |
| CLAIM | 5 | Next committed offset (u64), initially zero |
| COMMIT_OFFSET | 6 | Persisted next offset (u64) |
| RELEASE | 7 | No additional bytes |

Errors end after the status. All three accept INVALID_REQUEST (1),
UNKNOWN_TOPIC (2), IO_ERROR (4), UNKNOWN_PARTITION (5) and OVERLOADED (7).
CLAIM and COMMIT_OFFSET also accept OFFSET_OUT_OF_RANGE (6). CLAIM_CONFLICT
(8) means another connection owns the requested claim. NOT_OWNER (9) applies
to COMMIT_OFFSET, RELEASE and FETCH. The decoder rejects extra or missing
fields, including an offset on an error response.

### Consumer group dispatch (Phase 6.3c)

Both server modes use the connection ID supplied by the server. Repeating
CLAIM on the same connection returns current committed progress. A competing
connection receives CLAIM_CONFLICT. Only the owner can fetch, commit or release.
RELEASE preserves committed progress for the next owner.

Committing the current offset again succeeds. Moving backward returns
INVALID_REQUEST. Advancing past the partition end returns OFFSET_OUT_OF_RANGE.
An unknown topic or partition returns UNKNOWN_TOPIC or UNKNOWN_PARTITION.
RELEASE gives up one claim. When the server detects a disconnect it removes
all claims for that connection. A replacement may receive CLAIM_CONFLICT
until cleanup completes. If a commit reply was lost, use the next successful
CLAIM response to determine which offset the broker saved.

### General v1 contract and planned extensions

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

[RecordCodec](../include/storage/RecordCodec.hpp) encodes one record in big-endian order.
Lengths count bytes. The key and payload have no terminators or padding.

```text
u32 body length | u64 offset | u64 timestamp_ms | u32 key length | key | u32 payload length | payload
```

The body length excludes its own four bytes. The caller's `max_record_bytes`
includes them. An empty key and payload produce a 24-byte body and a 28-byte
record. A two-byte key and three-byte payload produce a 29-byte body and a
33-byte record.

`encodeRecord` returns an owning binary string. `decodeRecord` accepts exactly
one record and validates all lengths before copying the key and payload.
Both throw `std::length_error` for inputs over the configured limit. Decoding
throws `std::invalid_argument` for malformed or incomplete frames. There is
no checksum, so changes to payload bytes can go undetected.

### Single-file appends (Phase 2.3)

[AppendLog](../include/storage/AppendLog.hpp) creates or reopens a regular file
in an existing directory. Use a dedicated log path because recovery can shorten the file.
One writer supplies records starting at offset zero. The log owns its file
descriptor and closes it on destruction. Creation flushes both the file and
its parent directory to persist the new directory entry.

`append` checks the offset and encodes the record before writing anything.
An incorrect offset or oversized record leaves the log usable. The writer
retries interrupted calls and writes any remaining bytes after short writes.
Only a successful file `fsync` advances `nextOffset()`. If writing or flushing
fails, the file may contain part or all of the record. The log rejects further
appends because the tail needs inspection. Power-loss behavior is untested.

### Indexed reads (Phase 2.4)

While the file is open, the log keeps a vector of byte boundaries starting
at zero. For records of 32, 28 and 31 bytes the vector is `[0, 32, 60, 91]`.
`read(1)` uses `pread` to read 28 bytes starting at byte 32, decodes them
and verifies that the stored offset is 1. Lookup takes constant time and
the index uses one file position per record plus one end position.

The caller must serialize operations. An append reserves its index entry
before writing and removes it on write or flush failure. Only successful
records are available to subsequent reads. An offset at or beyond
`nextOffset()` throws `std::out_of_range`. Unexpected EOF or a mismatched
offset signals a damaged record. Reads never repair the file.

### Restart recovery (Phase 2.5)

Opening the file takes a nonblocking, exclusive advisory lock for the object's
lifetime. Other AppendLog instances fail to open the same file while it is in
use. External writers must also honor the lock.

Recovery scans from byte zero, bounding each length before reading the body.
Complete records must decode and have consecutive offsets beginning at zero.
Each valid record adds one boundary to the index. Startup time scales with
file size and index memory scales with record count.

If the last prefix or body is short, recovery checks the available length
and offset bytes for consistency with a possible next record. Only then does
it truncate to the last valid boundary and flush the file. Impossible lengths,
malformed complete records and unexpected offsets abort opening without
truncation. Reopen with a limit large enough for all existing records.

A complete record may survive even if the writer never reported success.
Without checksums, some damage can look like valid data or an incomplete tail.
The tests cover process exit and simulated torn writes. Power loss is untested.

## Topic metadata

`topic-metadata.dat` is an AppendLog in the broker's data directory. Each
registration uses the existing record format with a consecutive metadata
offset starting at zero, timestamp zero, topic name as key and positive
decimal uint32 partition count as payload. The encoded limit is 293 bytes
(28 framing bytes, 255 name bytes and 10 count digits). The broker's configured
message size limit applies separately to partition logs.

An incomplete final entry follows the same recovery rules as a message log.
Only complete registrations restore topics. Unregistered directories can
remain after interrupted creation. The broker never infers counts from them.

## Partition log behavior

- Each partition uses one file named `00000000000000000000.log`.
- The in-memory index maps every logical offset to a byte position. Rebuild it from the log at startup.
- Retry partial file writes correctly and surface failures. Do not advance the visible offset on failed append. A partially failed write or flush can leave ambiguity; fail the partition or recover its tail before accepting further appends.
- Flush the data and necessary filesystem metadata before a durable ACK. Persist offset metadata before acknowledging a commit.

## Consumer offset log (Phase 6.1)

`consumer-offsets.dat` uses AppendLog framing. Each record's own offset is
its position in the commit history. The timestamp is zero. The key is the
group, a NUL byte, the topic, a NUL byte and the decimal uint32 partition ID.
Group and topic follow FETCH name rules. The payload is the decimal uint64
next offset to process. Numbers have no sign or leading zeroes except zero
itself. The maximum encoded size is 570 bytes including 28 framing bytes.

Replay restores the latest value for each key. An incomplete final record
uses normal AppendLog repair. Invalid complete entries and backwards progress
fail recovery. This disk format adds no network operation.

## Consumer ownership and progress

Use a connection-scoped claim for each (group, topic, partition). Serialize ownership changes against commits; a worker from a disconnected owner must not advance the replacement owner's progress. Multiple independent groups may claim the same partition. Only one active consumer per group/partition. Store next offset, not last processed offset. Empty fetch at end is success; offset below retained start reports out-of-range. Default new groups to earliest retained offset.
