# Producing to Kafka for high throughput

| Field | Value |
|---|---|
| Audience | Developers who write to Kafka topics and need many messages per second, where a delay of tens of milliseconds is acceptable |
| Status | Draft for review |
| Last checked | 2026-12-21 |
| Document owner | <name or team, to be assigned> |

**Goal:** get the most records per second out of a producer without giving up the delivery guarantees from page 01.
**How to read this page:** Items marked *(check)* need to be confirmed against our clusters and client versions. "Last checked" is the date the statements were last compared with their sources (listed at the end); it does not mean the open points have been settled.
**Companion pages:** [01 Producing reliably](01-reliable-kafka-producing.md), [02 Consuming reliably](02-reliable-kafka-consuming.md), [04 Consuming for high throughput](04-high-throughput-kafka-consuming.md).

## The rule in one paragraph

Producer throughput comes from **sending fewer, larger requests**: let the producer **batch** (`linger.ms`, `batch.size`), **compress** the batches, keep **many records in flight** instead of waiting for each one, and spread the load over **enough partitions**. Keep `acks=all` and idempotence on while you do it; durability is not what makes a producer slow, one record per request is. This page is about throughput, so it accepts that a record may wait a few milliseconds in a batch. If you need the lowest possible latency, the trade-offs differ.

## 1. Why batching decides everything

The producer does not send each record on its own. It collects records per partition into batches and sends the batches in requests. Every request has a fixed cost (network round trip, broker work, replication wait with `acks=all`). The fewer requests you send for the same data, the more records per second you move.

![Comparison of one request per record against one batch per request, with measured throughput](diagrams/03-batching.png)

*Figure 1: the same six records without and with batching, plus the limit when a sender waits for acknowledgements.*

Two settings control it (descriptions from `ProducerConfig`):

| Setting | Default | What it does |
|---|---|---|
| `linger.ms` | 5 (since Kafka 4.0; it was 0 before) | The producer waits up to this long for more records to join a batch that is not full yet. Under heavy load batches fill up before the timer ends and it has no effect; under light load it adds up to this much delay. |
| `batch.size` | 16384 (16 KB) | Upper size of a batch per partition, in bytes. A batch is sent as soon as it is full, whatever `linger.ms` says. Zero disables batching. |

The Kafka documentation notes that the default of `linger.ms` changed from 0 to 5 in Kafka 4.0 because "the efficiency gains from larger batches typically result in similar or lower producer latency despite the increased linger". *(check: which client version we run; with a client before 4.0 the default is 0 and you must set it yourself.)*

### What we measured

Our Ingest Service tests (`docs/load-test-results.md`, three repeats per setting, same machine) compared batching settings with `acks=all`, idempotence and lz4 compression:

| Setting | Direct ingest sustained (laptop) | Direct ingest sustained (two AWS machines) |
|---|---|---|
| No batching (`linger.ms=0`, `batch.size=0`) | about 6,600 msg/s | about 2,500 msg/s |
| `linger.ms=5` or more, 64 KB or 256 KB batches | about 77,000 to 79,000 msg/s | about 71,000 to 74,000 msg/s |

That is roughly a factor 12 on the laptop and 30 on the network. The tests were on one shared laptop and two small cloud machines, so read them as a comparison between settings, not as a capacity figure. Differences below about 20 % between runs were within the run-to-run spread.

Two things to learn from the same results:

- **Past a point, bigger batches did nothing.** `batch.size` of 64 KB and 256 KB gave the same results. Our telemetry messages are 69 bytes, so a batch holds far less than 64 KB before the linger time ends. For small messages the lever is `linger.ms`, not `batch.size`.
- **A larger `linger.ms` can lower throughput when your sender waits for acknowledgements.** In our pipeline each Ack waits for the producer batch, and a stream may have at most 1,000 unacknowledged records in flight. The rate per stream is then at most about 1,000 divided by the batch wait: about 20,000 records per second per stream at `linger.ms=50`. The measured end-to-end rates at 50 ms were in line with this (about 55,000 to 58,000 msg/s for three streams). This is a plausible explanation that we did not test directly. The general rule: if your code limits how many records are in flight, then throughput is at most *in-flight records divided by latency*, and `linger.ms` is part of the latency. Raise the in-flight limit, or keep `linger.ms` small.

## 2. Recommended starting point

```properties
# durability stays as on page 01
acks=all
enable.idempotence=true

# batching and compression
linger.ms=10                    # 5 to 20 is a good range; measure before going higher
batch.size=131072               # 128 KB; raise it when your records are large or the topic is busy
compression.type=lz4            # or zstd, see below

# room to buffer while the brokers are busy
buffer.memory=67108864          # 64 MB; the default is 32 MB
max.block.ms=60000              # default: how long send() may block when the buffer is full
```

Treat the numbers as a first guess and **measure** with your real message size and rate. Change one setting at a time, repeat each run (we saw a few percent of run-to-run noise), and ignore differences under about 20 %.

### Compression

`compression.type` defaults to `none`. Compression is applied per batch, so it works best when batches are large (more data to find patterns in) and costs CPU on the producer and the consumer. It reduces network and broker disk traffic, which is usually the real limit once batching is in place.

- **`lz4`** is cheap on CPU and a good default.
- **`zstd`** compresses better and costs more CPU. It pays off when network or storage is the limit, for example over a WAN link.
- In our tests `lz4` and `zstd` were indistinguishable, because the limit was elsewhere. Do not assume that holds for large JSON or text payloads; test them.
- `gzip` and `snappy` exist; for new code use `lz4` or `zstd`.
- Compression is per batch and the broker stores the batch as received, so the consumer pays the decompression cost (page 04).

Note that `batch.size` limits the batch before compression; what goes over the network is smaller. *(check: confirm against the client version we run.)*

### Buffer and back-pressure

`buffer.memory` is the total memory for records waiting to be sent. When producing is faster than sending, the buffer fills; `send()` then blocks for up to `max.block.ms` and throws a timeout. That is a feature: it is the producer telling you that the brokers or network are the limit. Do not "fix" it by raising `max.block.ms` and `buffer.memory` without end; that hides an overload and increases memory use. Decide what your service does when it is slow (slow down its own inputs, in our case via gRPC flow control).

## 3. Keep many records in flight

**Never wait for each record before sending the next.** The anti-pattern:

```java
producer.send(record).get();    // blocks for one round trip per record
```

This limits you to one record per round trip, which is the "no batching" row in the table above, whatever your settings are. Instead:

1. Call `send(record, callback)` in a loop and let the callback handle success and failure (page 01, section 3).
2. If you must wait for completion (for example before acknowledging a request), collect futures or counters and wait for a group of them, or wait in the callback path rather than in the sending thread.
3. If you limit the number of records in flight (you should, so that memory stays bounded), choose the limit from the formula in section 1: it must be at least target rate times expected latency. At 50,000 msg/s and 50 ms latency, that is 2,500 records.

### One producer, many threads

`KafkaProducer` is thread-safe, and **sharing one instance across threads is the recommended approach**; the documentation says this is generally faster than several instances. One shared producer also gives the best batches, because records from all threads land in the same batches. Our Ingest Service uses one shared producer for all streams for this reason.

Do not create a producer per message or per request. Creating one is expensive (connections, metadata fetch) and it ruins batching.

### Callbacks run on the I/O thread

Callbacks generally run on the producer's I/O thread and should be reasonably fast (page 01). A slow callback delays sending for everyone. In a high-throughput producer this is the most common self-inflicted limit. Do the minimum there (complete a future, decrement a counter, send an acknowledgement) and move anything heavier to another thread.

## 4. Partitions are your parallelism

A partition is the unit of parallelism, for producers and even more for consumers (page 04).

- **More partitions mean more batches in parallel** and more consumers that can read in parallel. A topic with 3 partitions can never be read faster than by 3 consumers in one group. All our load tests used 3-partition topics; whether more partitions would raise the ceiling was not tested.
- **Do not just add partitions at will.** Each partition costs broker memory, file handles and replication work, and increases recovery time after a broker failure. Choose the count from the throughput you need divided by what one partition handles, plus headroom for growth. *(check: our cluster guidelines for maximum partitions per broker.)*
- **You cannot reduce the number of partitions, and increasing it changes where keyed records go.** With keys, the same key goes to a different partition after the change, which breaks per-key ordering across the change. Plan the count up front.
- **Keys decide balance.** Records with the same key go to the same partition. A few very hot keys (one device sending most of the data, one customer) overload one partition while the others idle. Check the spread of your keys before you rely on keyed partitioning. If you have no ordering requirement, send records without a key and the producer will spread them over partitions.
- **Batches form per partition.** Many partitions with few records each produce many small batches. If you see small batches in the metrics (below) with a high partition count, raise `linger.ms` or reduce partitions.

## 5. Serialization and message size

- **Serialize once, cheaply.** Reuse serializer instances and avoid building intermediate strings or JSON trees. With Schema Registry, make sure the schema id lookup is cached (the standard Confluent serializers do this); a lookup per record would cost a network call each time.
- **Prefer compact formats.** Protobuf or Avro are much smaller than JSON, so the same batch holds more records and compresses at least as well.
- **Keep messages small.** Kafka handles many small and medium records better than few huge ones. The default `max.request.size` is 1 MB and the broker's limit for a batch is `message.max.bytes` (or the topic's `max.message.bytes`). Do not raise them to push large blobs through Kafka; store the blob elsewhere and send a reference.

## 6. Measure with the producer metrics

Read these from JMX (or your metrics library) while you load test:

| Metric | What it tells you |
|---|---|
| `batch-size-avg` | Average batch size in bytes. Far below `batch.size`: raise `linger.ms`, or the records are few. |
| `records-per-request-avg` | How many records one request carries. Near 1 means you are not batching. |
| `compression-rate-avg` | Compressed size divided by original size. Lower is better. |
| `request-latency-avg` | Broker response time per request. Rising values mean broker or network limits. |
| `bufferpool-wait-ratio` (also `buffer-available-bytes`) | Time senders spent waiting for buffer space. Above zero means the producer is the faster side. |
| `record-error-rate`, `record-retry-rate` | Failures and retries. Must stay at zero or close to it. |

*(check: exact metric names in the client version we run.)*

Two rules for load tests, learned the hard way in ours:

1. **Warm up before you measure.** We use 10 seconds of warm-up and then a 30 second window; only the window counts. Connections, metadata and the JIT compiler all need time.
2. **Check the limit is the producer.** In our direct-ingest tests the rate stayed flat at 77,000 msg/s for every batching setting from 5 to 50 ms, which suggested that the limit was the load client and not Kafka. A flat result across settings means you are measuring something else. Look at CPU of the client, the broker and the network before you tune further.

## 7. What silently costs throughput

| Mistake | Effect |
|---|---|
| `send(...).get()` per record | One record per round trip. In our test: about 12 times slower. |
| `linger.ms=0` and `batch.size=0` | No batching. Same effect. |
| A producer per request or per thread | No shared batches, high connection and metadata cost. |
| Slow work in the send callback | Blocks the I/O thread, delays all sends. |
| Too few partitions | Limits parallelism for producers and especially consumers. |
| One hot key | One partition is overloaded, the others idle. |
| Lowering `acks` to go faster | Risks data loss and usually does not remove the real limit. Fix batching first. |
| Raising `linger.ms` without raising the in-flight limit | Throughput per sender drops, because every record waits longer for its acknowledgement. |
| Huge messages | Large requests, memory pressure, broker limits. |
| Tuning without measuring | Changes of less than about 20 % are noise in our setup. |

## 8. Checklist for code review

- [ ] `acks=all` and idempotence are still on (page 01 checklist).
- [ ] Batching is on: `linger.ms` is 5 or more, `batch.size` fits the message size.
- [ ] Compression is set deliberately (`lz4` or `zstd`).
- [ ] No blocking `get()` per record; sends are asynchronous with callbacks.
- [ ] One shared producer per application, not one per request.
- [ ] The number of records in flight is bounded, and large enough for the target rate.
- [ ] Callbacks are short.
- [ ] Partition count and key distribution have been checked against the target rate.
- [ ] A load test with realistic message sizes was run, with warm-up, and the producer metrics were read.

## 9. Example in this project

The Ingest Service shares one producer across all gRPC streams, sends asynchronously, and bounds in-flight records per stream (`max-in-flight` 1,000). Only `linger.ms`, `batch.size` and `compression.type` are configurable, on purpose. The measurements above are in `docs/load-test-results.md` and the architecture is described in the deck `docs/kafka-bridge-architecture.pptx`.

## 10. Notes for Amazon MSK

AWS's client recommendations for MSK agree with the baseline in section 2: `linger.ms` of at least 5 ms (AWS suggests 25 ms for most use cases and advises against 0), `batch.size` of 64 KB or 128 KB, `buffer.memory` of 64 MB with larger batches, and `lz4` or `zstd` compression on a high-latency network. Our starting value of 10 ms is inside the same range; choose by measurement. The availability settings for broker patching (`request.timeout.ms`, `retry.backoff.ms`, bootstrap list with one broker per zone) are on page 01, section 2.

Two cluster-side limits matter for throughput planning (page 05): the recommended number of partitions per broker, and the CPU ceiling of 60 %.

## Sources

- `ProducerConfig` (defaults and descriptions of `linger.ms`, `batch.size`, `buffer.memory`, `max.block.ms`, `compression.type`, `max.request.size`): <https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java>
- `KafkaProducer` Javadoc (thread safety, callbacks): <https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java>
- Kafka documentation, producer configs and monitoring: <https://kafka.apache.org/documentation/>
- Load-test results of the Ingest Service: `docs/load-test-results.md`

The defaults above come from the current Kafka source (trunk). They can differ in older client versions.

## Open points to settle before publishing

- Confirm the Kafka client version (the `linger.ms` default depends on the client; the broker is MSK on Kafka 4.2.x, see page 05).
- Check the exact producer metric names for the version we run.
- Add our guideline for the maximum number of partitions per broker and per topic.
- Re-test with our real message sizes. All measurements here use 69-byte telemetry messages; with 1 KB or 10 KB messages `batch.size` and compression will matter more.
