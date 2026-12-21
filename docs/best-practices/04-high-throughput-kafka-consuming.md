# Consuming from Kafka for high throughput

| Field | Value |
|---|---|
| Audience | Developers who read from Kafka topics and need to keep up with many messages per second, where a delay of tens of milliseconds is acceptable |
| Status | Draft for review |
| Last checked | 2026-12-21 |
| Document owner | <name or team, to be assigned> |

**Goal:** read and process as many records per second as the topic receives, keep consumer lag from growing, and stay reliable (page 02) while doing it.
**How to read this page:** Items marked *(check)* need to be confirmed against our clusters and client versions. "Last checked" is the date the statements were last compared with their sources (listed at the end); it does not mean the open points have been settled.
**Companion pages:** [01 Producing reliably](01-reliable-kafka-producing.md), [02 Consuming reliably](02-reliable-kafka-consuming.md), [03 Producing for high throughput](03-high-throughput-kafka-producing.md).

## The rule in one paragraph

Consumer throughput is limited by **partitions** (the unit of parallelism), by **how fast your processing is per record**, and only after that by fetch settings. So: have **at least as many partitions as consumer instances you will ever need**, make the **processing loop fast** (batch the work, avoid one network call per record), **fetch larger chunks** (`fetch.min.bytes`, `max.poll.records`), **commit once per batch**, and watch **consumer lag** as the one number that says whether you keep up. In most real consumers the broker is not the bottleneck; your processing code is.

## 1. Where the limit usually is

Think of the consumer as three stages in a row; the slowest one sets the rate:

1. **Fetching** records from the brokers (network, decompression, deserialization).
2. **Processing** each record (your code: transformations, database writes, HTTP calls).
3. **Committing** offsets.

Most often the limit is stage 2, in particular when it does one synchronous remote call per record. A consumer that writes each record to a database with its own round trip of 2 ms cannot exceed 500 records per second on one thread, however well Kafka is configured. So measure first: if the consumer's CPU is low and lag grows, the time goes into waiting on something, and the fix is in the processing, not in fetch settings.

## 2. Partitions limit parallelism

Within a consumer group, **each partition is read by exactly one consumer at a time**. The consequences:

![Three panels: one consumer reading three partitions, three consumers with one partition each, four consumers where the fourth is idle](diagrams/04-partitions-consumers.png)

*Figure 1: a partition is read by one consumer of the group at a time, so partitions cap the useful number of consumers.*

- With **P partitions** you can use at most **P consumer instances (or threads) in one group**. Extra instances sit idle. A topic with 3 partitions cannot be read faster than by 3 consumers; this was the situation in all our load tests (3-partition topics, one stream per partition in the ATU Proxy).
- **Decide the partition count for the consumers, not only for the producers.** You cannot reduce partitions later, and increasing the number changes which partition a key goes to (page 03, section 4).
- Rule of thumb: partitions = target throughput divided by the throughput **one consumer** reaches on one partition, rounded up, plus headroom (for example 2 times) for growth and for catching up after an outage. Measure the per-consumer figure with your real processing code.
- **Uneven keys give uneven load.** A hot key keeps one partition, hence one consumer, busy while the others wait. Look at lag per partition, not only the total.
- **Slow consumers cannot be fixed with more instances than partitions.** Make each partition's processing faster, or add partitions.

## 3. Fetch settings

Defaults come from `ConsumerConfig`:

| Setting | Default | Effect when raised |
|---|---|---|
| `fetch.min.bytes` | 1 | The broker waits until this much data is available before answering. The documentation says larger values "can improve server throughput a bit at the cost of some additional latency". |
| `fetch.max.wait.ms` | 500 | Upper bound on that wait. With `fetch.min.bytes` raised, this is the added latency in the worst case. |
| `max.partition.fetch.bytes` | 1 MB | Maximum data returned per partition in one fetch. |
| `fetch.max.bytes` | 50 MB | Maximum data per fetch request over all partitions. |
| `max.poll.records` | 500 | Maximum records returned by one `poll()`. |

A reasonable throughput-oriented starting point:

```properties
fetch.min.bytes=65536           # 64 KB: fewer, fuller fetches (adds at most fetch.max.wait.ms of delay)
fetch.max.wait.ms=500           # default, keeps the worst-case added delay at half a second
max.partition.fetch.bytes=1048576   # default; raise for large records or high-volume partitions
max.poll.records=500            # default; raise only if processing a batch is cheap, lower it if not
```

Treat these as a first guess. The Kafka documentation says the effect of `fetch.min.bytes` is "a bit"; in practice these settings matter less than the processing. If the average size of your messages is small, a `poll()` returns 500 records long before the fetch limits matter. **Do not tune fetch settings before you know that fetching is the limit** (section 7).

Because `max.poll.records` also controls how much work one loop iteration does, it is bound to `max.poll.interval.ms` (page 02, section 4): the time to process one batch must stay far below that interval.

## 4. Make processing fast

This is where most of the gain is.

1. **Batch your side effects.** Process the records of one `poll()` as a group: one multi-row database insert or `executeBatch` instead of 500 single inserts, one bulk request instead of 500 HTTP calls. Then commit once. This turns 500 round trips into one and is typically a larger gain than anything in the fetch settings.
2. **Do not make a blocking remote call per record** when you can avoid it. Look up reference data in a local cache, or load it in bulk per batch.
3. **Keep the poll loop thin.** Do the minimum on the consuming thread; the thread that calls `poll()` must come back within `max.poll.interval.ms`.
4. **Deserialize efficiently.** Reuse deserializer instances, make sure Schema Registry lookups are cached (the standard Confluent deserializers cache them), and avoid converting to a generic JSON tree if you only need two fields. Compressed batches (page 03) are decompressed on your side: it costs CPU, and a CPU-bound consumer can be the reason lag grows.
5. **Commit once per batch**, not per record. A synchronous commit is a round trip to the broker (page 02, section 3).
6. **Use `commitAsync()` for the hot path if commits are your bottleneck**, with a final `commitSync()` on shutdown and on rebalance. Accept that an async commit failure is not retried, and make sure a later commit covers it.

### More threads without losing reliability

If one thread per partition is not fast enough (for example because each record needs a slow remote call), you can process records in parallel. Doing this safely is harder than it looks, because `KafkaConsumer` is not thread-safe and you must never commit an offset beyond records that are not yet finished.

| Pattern | How it works | Trade-off |
|---|---|---|
| **One consumer per thread** | Run several consumers (same `group.id`), each in its own thread, each with its own partitions. | Simplest and safe. Limited by the number of partitions. This is the default choice. |
| **Poll on one thread, process in a pool, commit when the batch is done** | The polling thread hands the batch to workers, **waits for all of them**, then commits. Use `pause()` and keep calling `poll()` if the wait is long, or the poll interval expires. | Keeps ordering only if you route all records of a partition (or key) to the same worker. Throughput per batch is that of the slowest worker. |
| **Per-partition queues with tracked offsets** | Workers process records of one partition in order; you commit the lowest offset that is fully done. | Highest throughput, most code. Easy to get wrong; use a tested library instead of writing it. *(check: which library we recommend.)* |

Whichever you choose, the test from page 02 still applies: kill the process mid-batch and verify that nothing is lost.

## 5. Staying caught up: lag

**Consumer lag** is the number of records written to a partition that the group has not yet committed. It is the headline metric for a consumer:

- **Lag is flat or falling:** you keep up.
- **Lag grows steadily:** the consumers are slower than the producers. Find the limit (section 7) or add capacity.
- **Lag grows for one partition only:** a hot key, a poison record, or one slow instance.

Alert on lag that grows for more than a few minutes, and on lag expressed as time (how old is the oldest unprocessed record), because "10,000 records behind" means something very different at 100 and at 100,000 records per second. Tools: the `kafka-consumer-groups.sh --describe` command, the client metric `records-lag-max`, or a lag exporter in your monitoring.

Also plan for **catching up**. After an outage the consumer must read faster than the producer writes, to work off the backlog. That is why you need headroom (section 2): if the consumer only just keeps up in normal operation, a one-hour outage takes forever to recover from.

## 6. Rebalances cost throughput

While a group rebalances, consumers (in the classic protocol) stop reading until partitions are reassigned. Frequent rebalances can cut throughput severely, even if each one is short.

- Avoid the causes: batches longer than `max.poll.interval.ms`, instances that are killed and restarted without `close()`, and rolling restarts that trigger one rebalance per instance.
- Static membership (`group.instance.id`) and the cooperative assignment strategy reduce the cost of restarts and scaling; they are worth knowing about for large groups. *(check: which of these our client version and platform support.)*
- Scale on purpose, not constantly: autoscaling that adds and removes instances every few minutes keeps the group in rebalance.

## 7. Find the real limit before you tune

Do this in order:

1. **Is lag growing?** If not, you are done.
2. **Are all partitions assigned to a consumer?** Check that no instance is idle and that the number of instances does not exceed the partitions.
3. **Look at CPU and wait time in the consumer.** High CPU: deserialization, decompression or your own logic. Low CPU: waiting on a database or an HTTP service. Take a thread dump or a profile for ten seconds; the answer is usually visible immediately.
4. **Only then look at the fetch metrics:** `fetch-size-avg`, `records-per-request-avg` (records per fetch), `fetch-latency-avg`, and the time spent in `poll()` against the time spent in your processing. Very small fetches (a few records each) point to fetch settings; large fetches with slow processing point back to step 3. *(check: exact metric names in the client version we run.)*

A lesson from our own load tests applies here too: in the ingest test the rate stayed flat across all batching settings, which pointed at the load client and not Kafka as the limit. When changing a setting changes nothing, the setting was not the limit.

## 8. What silently costs throughput or stability

| Mistake | Effect |
|---|---|
| One blocking remote call per record | Consumer waits, lag grows, CPU is idle. |
| Committing after every record | One broker round trip per record. |
| More consumer instances than partitions | The extra instances do nothing. |
| Too few partitions chosen at the start | Parallelism cannot be raised without repartitioning. |
| A hot key | One partition lags while others are idle. |
| A batch that takes longer than `max.poll.interval.ms` | Rebalance, duplicate processing, failed commit. |
| Frequent instance restarts or autoscaling flapping | Constant rebalances. |
| Poison record retried forever on one partition | That partition stalls (page 02, section 5). |
| Raising `max.poll.records` without checking batch time | Longer loops, risk of exceeding the poll interval. |
| Tuning fetch settings before finding the limit | No effect, or worse latency. |

## 9. Checklist for code review

- [ ] The partition count supports the consumer instances needed at peak, plus headroom.
- [ ] Per-partition (and per-key) load has been checked for skew.
- [ ] Side effects are batched per `poll()`; there is no per-record remote call in the hot path.
- [ ] Offsets are committed once per batch, after processing (page 02).
- [ ] Time to process one batch is far below `max.poll.interval.ms`.
- [ ] If processing is multi-threaded, offsets are committed only for finished records, and this has been tested by killing the process mid-batch.
- [ ] Consumer lag (records and time) has a dashboard and an alert.
- [ ] A recovery test has been run: stop the consumer for some minutes, restart, measure how long the backlog takes to drain.
- [ ] Fetch settings were changed only after the limit was identified.

## 10. Example in this project

Our load tests include a **drain test**: 5,000,000 messages are written into a topic first, and the ATU Proxy then reads them with three streams (one per source partition) and forwards them. The steady rate was about 180,000 msg/s on the laptop with `linger.ms=5`, and it fell to about 55,000 msg/s with `linger.ms=50`, because the forwarding side waited for acknowledgements (page 03). The likely reason is that the proxy waits for each producer batch before it frees capacity for the next records (a plausible reading from the results, not tested directly), so this test says little about the plain consuming speed of Kafka. The topics had 3 partitions, so three streams was the maximum; whether more partitions would have raised the rate was not tested. Details are in `docs/load-test-results.md`. This repository contains no stand-alone Kafka consumer application, so there is no consumer code to point to yet.

## 11. Notes for Amazon MSK

- **Read from the nearest replica.** AWS recommends setting `client.rack` to the Availability Zone ID of the consumer, so it fetches from a replica in its own zone. This cuts cross-zone network cost and latency. The broker side must allow it. *(check: the broker setting, `replica.selector.class`, in the MSK configuration.)*
- **Number of consumers.** AWS recommends at least as many consumers as partitions, for parallelism and resilience (the point of section 2).
- **`fetch.min.bytes`.** AWS gives 32 bytes as a minimum and 128 bytes for most use cases. The unit in the AWS text looks very small, so treat it as a lower bound. Section 3 suggests 64 KB for a throughput-oriented consumer: keep that if lag requires it, and measure.
- **Lag metrics.** MSK publishes `MaxOffsetLag`, `SumOffsetLag` and `EstimatedMaxTimeLag` to CloudWatch at the default monitoring level, once a consumer group has consumed from the topic. They need ASCII-only consumer group names (page 05, section 6).
- **Client metrics.** AWS lists these consumer metrics to monitor: `records-consumed-rate`, `bytes-consumed-rate`, `fetch-rate`, `records-lag-max`, `record-error-rate`, `fetch-error-rate`, `poll-rate`, `rebalance-latency-avg`, `commit-rate`. High fetch and commit rates cause unnecessary load on the cluster, so work in larger batches.
- **Rebalances and connections:** see page 02, section 10 and page 01, section 2.

## Sources

- `ConsumerConfig` (defaults and descriptions of `fetch.min.bytes`, `fetch.max.wait.ms`, `fetch.max.bytes`, `max.partition.fetch.bytes`, `max.poll.records`): <https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java>
- `KafkaConsumer` Javadoc (consumer groups and partitions, multi-threaded processing, `max.poll.interval.ms`, commits): <https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java>
- Kafka documentation, consumer configs and monitoring: <https://kafka.apache.org/documentation/>
- Load-test results of the Ingest Service and ATU Proxy: `docs/load-test-results.md`

The defaults above come from the current Kafka source (trunk). They can differ in older client versions.

## Open points to settle before publishing

- Confirm the Kafka client version and which group protocol and assignment strategy we use.
- Pick the recommended library or pattern for parallel processing with safe offset commits.
- Check the exact consumer metric names for our version and where lag is monitored today.
- Replace section 10 with a real example once we have a consumer application; the figures there come from a forwarding proxy, not from a plain consumer.
- Measure per-consumer throughput with our real processing code to give partition-count guidance.
