# Complete message lifecycle

## Publishing

Example: producer publishes key customer123 and payload "Order 500 created" to orders/partition 0.

```mermaid
sequenceDiagram
    participant P as Producer
    participant N as Reactor
    participant Q as Request queue
    participant W as Worker
    participant B as Broker / Partition
    participant L as AppendLog / Disk
    participant R as Response queue
    P->>N: Serialized PUBLISH frame
    N->>N: Buffer bytes, decode complete request
    N->>Q: Request + connection ID
    Q->>W: Dequeue
    W->>B: Locate topic and partition
    B->>B: Lock partition, assign next offset
    B->>L: Append record / batch
    L-->>B: Successful configured flush
    B-->>W: Assigned offset(s)
    W->>R: Response + connection ID
    R-->>N: Notify Reactor
    N-->>P: PUBLISH ACK
```

1. Producer creates Message(key, payload); selects partition explicitly or by stable hash of the key using topic metadata.
2. Producer encodes request ID, topic, partition, message(s) into a length-prefixed binary frame and sends through TCP.
3. Reactor reads available bytes into the Connection input buffer; decoder validates and reconstructs a full Request.
4. Reactor enqueues RequestEnvelope containing the owned Request and a stable connection ID.
5. Worker dequeues, calls Broker, locates Topic and Partition, and acquires the partition mutex.
6. Partition assigns the next logical offset(s), creates Record(s) with timestamps, and appends to the active log segment. Rotate segment if required; update index and offset after successful append. In the initial durable mode, flush before success or fetch visibility.
7. Worker builds success response with assigned offset(s), or an explicit error on failure; release partition lock before submitting response.
8. Worker enqueues response with connection ID and request ID, then wakes Reactor. Reactor serializes response and sends it fully, including handling partial writes.
9. Producer treats success as acceptance according to the documented ACK policy; missing ACK is ambiguous and retries can cause duplicates.

Consumer presence is not required for publishing.

## Consuming

Example: analytics-group has committed next offset 4 on orders/P0. Consumer A explicitly claims that partition.

```mermaid
sequenceDiagram
    participant C as Consumer A
    participant N as Reactor
    participant W as Worker / Broker
    participant O as Assignment / OffsetStore
    participant L as AppendLog
    C->>N: CLAIM group, topic, partition
    N->>W: Dispatch
    W->>O: Validate ownership and get next offset
    O-->>W: Next offset 4
    W-->>N: Claim response
    N-->>C: Offset 4
    C->>N: FETCH from 4 with limits
    N->>W: Dispatch fetch
    W->>L: Locate segment and read committed records
    L-->>W: Record at offset 4
    W-->>N: Fetch response
    N-->>C: Message
    C->>C: Application processes record
    C->>N: COMMIT next offset 5
    N->>W: Dispatch commit
    W->>O: Validate assignment and persist progress
    O-->>W: Success
    W-->>N: Commit response
    N-->>C: ACK
```

Each dispatched operation uses the same request/response queues and Reactor path as publishing; the diagram abbreviates those steps.

- Claim returns the group's next offset, or earliest retained offset for a new group. Claim another partition if desired.
- Fetch contains request ID, group, topic, partition, start offset and bounded count/byte limits. Validate current assignment. At log end return an empty batch; client backs off before retrying.
- Broker locates the segment and uses the sparse index to find a nearby byte position; read records sequentially. The OS page cache may serve recent data without physical disk I/O.
- Consumer processes messages outside the broker. Commit only the next offset after a successfully processed contiguous prefix; do not skip unfinished records.
- Broker validates ownership, offset bounds and monotonic progress, persists the offset update, and acknowledges only success.
- On disconnect, ownership is released. On reconnect or replacement, claim and resume from stored progress. A crash after processing but before committing can cause a duplicate; this is at-least-once behavior.
- A commit never deletes a message: independent groups may still require it. Retention removes eligible sealed segments; expired offsets return a clear offset-out-of-range error.

## Data flow and state

| Boundary | Data |
| --- | --- |
| Client to Reactor | Binary request/frame bytes |
| Reactor to worker | RequestEnvelope(connection ID, Request) |
| Worker to broker | Typed publish/fetch/claim/commit operation |
| Broker to partition | Message(s), fetch offset/limits |
| Partition to storage | Record(s) with assigned metadata |
| Disk to partition | Stored record bytes decoded into Records |
| Worker to Reactor | ResponseEnvelope(connection ID, Response) |
| Reactor to client | Binary response/frame bytes |
| Consumer to OffsetStore via broker | Group/topic/partition and next offset |
