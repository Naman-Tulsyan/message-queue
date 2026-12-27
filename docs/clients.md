# C++ clients

## Send your own message

Follow the [Docker quick start](../README.md#quick-start) and start the
[standalone broker](../README.md#run-the-broker). Keep it running.
Open another macOS Terminal or Windows PowerShell window and enter the
same container.

```sh
docker exec -it mq-quickstart bash
```

Paste this block at the container prompt. It builds a small client under
`/tmp` using the libraries from the quick start.

```sh
cat >/tmp/hello.cpp <<'CPP'
#include "clients/Producer.hpp"
#include "clients/Consumer.hpp"
#include <iostream>

int main(int argc, char **argv)
{
    if (argc != 3)
        return 1;
    mq::TcpClient client(std::stoi(argv[1]));
    const auto create = mq::encodeRequest({mq::Operation::CreateTopic, 1, "demo", 1});
    const auto topic = mq::decodeResponse(client.request(create));
    if (topic.status != mq::Status::Ok && topic.status != mq::Status::TopicExists)
        return 1;

    mq::Producer producer(client);
    const auto ack = producer.publish("demo", 0, {"", argv[2]});
    if (ack.status != mq::Status::Ok)
        return 1;
    std::cout << "Published offset " << *ack.offset << '\n';

    mq::Consumer consumer(client, "demo-reader", "demo", 0);
    if (consumer.claim().status != mq::Status::Ok)
        return 1;
    while (consumer.nextOffset() <= *ack.offset)
    {
        const auto batch = consumer.fetch();
        if (batch.status != mq::Status::Ok || batch.records.empty())
            return 1;
        std::cout << "Received " << batch.records.front().message.payload << std::endl;
        if (!std::cout || consumer.commit().status != mq::Status::Ok)
            return 1;
    }
    return consumer.release().status == mq::Status::Ok ? 0 : 1;
}
CPP
g++ -std=c++20 -Iinclude /tmp/hello.cpp -L/tmp/build -lproducer -lconsumer -ltcp_client -ltcp_server -lprotocol_codec -o /tmp/hello
```

Replace `54321` with the port printed by the broker in the first terminal.

```sh
/tmp/hello 54321 "Hello from Docker"
```

On a fresh volume, expect `Published offset 0` and `Received Hello from Docker`.
Run it again with another message to see the next offset. Type `exit` here
when finished. Ctrl+C in the first terminal stops the broker.

## API reference

The examples below assume a connected client. The optional native test
commands use a [macOS build](testing.md#try-the-blocking-tcp-echo-demo).

## Use the blocking C++ client

Link the `tcp_client` CMake target. Pass the port printed by
`broker --serve-once` or Linux `broker --serve` to the client. Run both in the same loopback environment.
This example looks up a topic on an existing broker.

```cpp
#include "clients/TcpClient.hpp"
#include "protocol/ProtocolCodec.hpp"

mq::TopicResponse lookupOrders(std::uint16_t port)
{
    mq::TcpClient client(port);
    const auto query = mq::encodeRequest({mq::Operation::GetMetadata, 1, "orders", {}});
    return mq::decodeResponse(client.request(query));
}
```

Check the returned status before using the partition count. An absent topic
returns `Status::UnknownTopic`. For multiple operations keep the same client
alive as shown in the [broker integration test](../tests/dispatch_test.cpp).
To run that test and the [client failure tests](../tests/tcp_client_test.cpp)
from a configured macOS build, use the following commands.

```sh
cmake --build build/host --target tcp_client_test dispatch_test
ctest --test-dir build/host -R '^(tcp_client_exchange|broker_tcp)$' --output-on-failure
```

## Publish through the C++ Producer

Link the `producer` CMake target. Use an existing topic and keep the client
alive for the producer's lifetime. In this example, `orders` needs at least
two partitions because IDs start at zero.

```cpp
#include "clients/Producer.hpp"

mq::PublishResult publishOrder(mq::TcpClient &client)
{
    mq::Producer producer(client);
    return producer.publish("orders", 1, {"customer123", "Order created"});
}
```

To let the producer select the partition, omit the partition ID. Keep the
producer alive to reuse its most recent successful metadata lookup.

```cpp
mq::Producer producer(client);
const auto result = producer.publish("orders", {"customer123", "Order created"});
```

The same key bytes select the same partition while the count stays fixed.
With three partitions, `customer123` selects partition 0. Empty keys also
share one partition. Use explicit IDs to spread keyless messages.

On success, `result.status` is `mq::Status::Ok` and `result.partition_id` and
`result.offset` identify the record. Either number can be zero. A broker
error leaves both fields empty. Transport and malformed reply errors throw. If a reply
is lost, the message may already be on disk. The producer never retries.

The [integration test](../tests/dispatch_test.cpp) creates the topic and
publishes over the same connection. Run it alongside the producer test
from a configured macOS build.

```sh
cmake --build build/host --target producer_test partition_routing_test dispatch_test
ctest --test-dir build/host -R '^(producer_publish|partition_routing|broker_tcp)$' --output-on-failure
```

### Publish a batch to one partition

With an existing `mq::Producer producer` and an `orders` topic, send related
events in order on partition 0.

```cpp
const auto ack = producer.publishBatch("orders", 0, {
    {"order-7", "created"},
    {"order-7", "paid"}
});
if (ack.status == mq::Status::Ok)
    std::cout << ack.offsets->first << " through " << ack.offsets->last << '\n';
```

Supply 1–256 messages within the 1 MiB frame body limit. Group messages
by partition before calling. A successful reply covers every offset in the
inclusive range after one `fsync()`. Invalid batches fail before writing.
After an I/O error or a lost reply, some or all records may already exist.
Retrying can duplicate records.

## Fetch through the C++ Consumer

Link the `consumer` target. Keep one consumer alive for each partition you
want to follow. This example resumes at the saved position on partition 1
of `orders` and prints up to ten records.

```cpp
#include "clients/Consumer.hpp"
#include <iostream>

void readOrders(mq::TcpClient &client)
{
    mq::Consumer consumer(client, "analytics", "orders", 1);
    const auto claim = consumer.claim();
    if (claim.status != mq::Status::Ok)
    {
        std::cerr << "Claim failed\n";
        return;
    }

    for (int i = 0; i < 10; ++i)
    {
        const auto result = consumer.fetch();
        if (result.status != mq::Status::Ok)
        {
            std::cerr << "Fetch failed\n";
            break;
        }
        if (result.records.empty())
            break;
        if (!(std::cout << result.records.front().message.payload << std::endl))
            break;

        const auto saved = consumer.commit();
        if (saved.status != mq::Status::Ok)
        {
            std::cerr << "Commit failed\n";
            break;
        }
    }
    const auto released = consumer.release();
    if (released.status != mq::Status::Ok)
        std::cerr << "Release failed\n";
}
```

`claim()` loads the group's committed offset (zero for a new group).
`fetch()` advances the local `nextOffset()`. An empty success means the
consumer has reached the current end. Call `commit()` only after processing
**all** records fetched so far. If processing fails, stop and claim again
to replay from the saved offset. Releasing a claim never commits progress.

### Fetch a batch

After a successful claim, use `consumer.fetch({64, 64 * 1024})` to request
up to 64 records with a combined 64 KiB budget. Each record costs 24 bytes
plus its key and payload. Both broker modes return up to 256 records.
`consumer.fetch()` still requests one.

A short batch can mean the next record would exceed the budget. Continue
from `nextOffset()` until an empty success. If the first record is too large,
the broker returns `InvalidRequest` and the cursor stays put. Retry with a
larger budget. Process the full batch before committing. If processing
fails partway through, reclaim to replay from the last commit.

Run the consumer and broker integration tests from a configured macOS build.

```sh
cmake --build build/host --target consumer_test dispatch_test
ctest --test-dir build/host -R '^(consumer_fetch|broker_tcp)$' --output-on-failure
```
