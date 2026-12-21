# Consuming reliably from Kafka: offsets, rebalances and failures

| Field | Value |
|---|---|
| Audience | Developers who read from Kafka topics |
| Status | Draft for review |
| Last checked | 2026-12-21 |
| Document owner | <name or team, to be assigned> |

**Goal:** every record that was written to a topic is processed at least once, even when your service crashes, restarts or is rebalanced, and a single bad record does not stop the stream.
**How to read this page:** Items marked *(check)* need to be confirmed against our clusters and client versions. "Last checked" is the date the statements were last compared with their sources (listed at the end); it does not mean the open points have been settled.
**Companion pages:** [01 Producing reliably](01-reliable-kafka-producing.md), [03 Producing for high throughput](03-high-throughput-kafka-producing.md), [04 Consuming for high throughput](04-high-throughput-kafka-consuming.md).

## The rule in one paragraph

A consumer is reliable when it **commits an offset only after the records before that offset are fully processed**. That gives **at-least-once** delivery: after a crash you re-read from the last committed offset, so some records are processed twice but none are skipped. Make your processing **idempotent** (or detect duplicates by message id), handle **rebalances** by committing before partitions are taken away, send records you cannot process to a **dead-letter topic** instead of blocking or dropping them, and **close the consumer** on shutdown.

## 1. What an offset commit means

The committed offset of a partition is where a consumer group continues after a restart or rebalance. It is a promise you make: "everything before this is done". The Kafka `KafkaConsumer` documentation describes the two ways to get it wrong and right:

| Commit timing | What happens on a crash | Delivery |
|---|---|---|
| Commit **after** processing | Records since the last commit are read again. | **At-least-once** (duplicates possible, no loss). |
| Commit **before** processing | Records that were committed but not yet processed are skipped. | **At-most-once** (loss possible). |

![Two timelines of offsets 10 to 16 showing a crash when committing after processing and when committing before processing](diagrams/02-commit-timing.png)

*Figure 1: committing after processing gives duplicates, committing before gives loss.*

Choose the first for anything where loss matters. Kafka cannot give you "exactly once" for side effects outside Kafka (a database insert, an HTTP call). If a crash happens after the side effect but before the commit, the record is processed again. The `KafkaConsumer` documentation says the same: the process "would repeat the insert of the last batch of data", and calls this at-least-once.

## 2. Recommended baseline

```properties
group.id=<one stable id per application>
enable.auto.commit=false
auto.offset.reset=earliest        # or none, see below
max.poll.records=500              # the default; lower it if one batch takes long to process
max.poll.interval.ms=300000       # the default; must exceed your worst-case batch time
isolation.level=read_committed    # only if producers use transactions
```

- **`enable.auto.commit=false`** and commit yourself. Auto-commit defaults to `true` with a 5 second interval. The Kafka documentation says auto-commit can also be at-least-once, but only if you "consume all data returned from each call to `poll()` before any subsequent calls, or before closing the consumer"; otherwise "the committed offset [can] get ahead of the consumed position, which results in missing records". That rule is easy to break once processing moves to another thread or a queue, so manual commits are the safer default.
- **`auto.offset.reset`** only applies when the group has no committed offset (new group) or the offset no longer exists (data was deleted by retention). The default is `latest`, which silently skips everything already in the topic. For a new consumer group that must see all data, set `earliest`. For a group that must never skip data silently, use `none`: the consumer then fails loudly and you decide what to do. *(check: which of the two we want as our standard.)*
- **`isolation.level`** defaults to `read_uncommitted`. If producers write transactionally and you must not see aborted records, set `read_committed`.
- **One `group.id` per application**, not per instance. Instances of the same application share the id and split the partitions among themselves. Two different applications reading the same topic need two different ids, or they will steal each other's partitions.

## 3. Commit after processing

The standard loop:

```java
try {
    while (running) {
        ConsumerRecords<K, V> records = consumer.poll(Duration.ofMillis(500));
        for (ConsumerRecord<K, V> record : records) {
            process(record);              // must be finished, or have failed visibly, before the commit
        }
        if (!records.isEmpty()) {
            consumer.commitSync();        // commits the offsets returned by the last poll()
        }
    }
} catch (WakeupException e) {
    // shutdown requested from another thread: fall through
} finally {
    try {
        consumer.commitSync();            // final commit of what was processed
    } finally {
        consumer.close();
    }
}
```

Rules:

1. **Commit after the work is done**, never before. If `process()` throws, do not commit past that record (see section 5).
2. **Commit the position of the next record to process.** The `KafkaConsumer` documentation says that when you commit explicit offsets you should use the offset of the next record to be processed (the last processed offset plus one), and include the leader epoch.
3. **`commitSync()` is the safe choice.** It retries until it succeeds or hits an unrecoverable error. `commitAsync()` is faster but does not retry; if you use it in the loop, still finish with a `commitSync()` on shutdown and on rebalance.
4. **Do not commit after every record** unless you must. A commit is a request to the broker. Commit once per `poll()` batch. This also matters for throughput (page 04).
5. **A commit can fail** (for example after a rebalance, with `CommitFailedException`). Treat that as "these records will be processed again by someone else", which at-least-once already allows. Log it, do not crash silently.

### Do not process on other threads and then commit

`KafkaConsumer` is not thread-safe. If you hand records to a worker pool and commit while the workers are still running, the committed offset gets ahead of the processed position, and a crash loses records. If you need parallel processing, commit only the offsets that all earlier records have finished (page 04 describes the pattern).

## 4. Rebalances

When instances join or leave, or when a consumer is considered dead, Kafka moves partitions between instances (a rebalance). The partition you were reading can disappear in the middle of a batch.

- **Commit what you finished before you lose the partition.** Register a `ConsumerRebalanceListener` and in `onPartitionsRevoked` call `commitSync()` for the records processed so far. Otherwise the next owner re-reads from the old committed offset: no loss, but more duplicates.
- **Stay alive in the poll loop.** There are two separate failure detectors. The *session timeout* (`session.timeout.ms`, default 45 seconds) detects a dead process through heartbeats. The *poll interval* (`max.poll.interval.ms`, default 5 minutes) detects a process that is alive but stuck: according to the Kafka documentation, if `poll()` is not called within this time "the consumer is considered failed and the group will rebalance". So **the time to process one `poll()` batch must stay well below `max.poll.interval.ms`**. If it does not, reduce `max.poll.records` first, and raise the interval only as a second step.
- **Expect duplicates around every rebalance.** That is normal, and the reason section 6 exists.
- **Optional:** static membership (`group.instance.id`) lets an instance restart within the session timeout without triggering a rebalance. It is useful for stateful or slow-starting consumers. Use it deliberately, because a crashed instance's partitions stay unassigned until the session timeout expires.

## 5. Failures while processing a record

Decide before you write the code what a failing record means. The three honest options:

![Decision diagram for transient failures, permanent failures of one record and permanent failures of everything](diagrams/02-failure-handling.png)

*Figure 2: the three kinds of processing failure and what to do with each.*

| Kind of failure | Example | What to do |
|---|---|---|
| **Transient** | Database down, HTTP 503, timeout | Retry with a bounded back-off. While retrying, keep calling `poll()` (use `pause()` on the partitions) or the poll interval expires and you get rebalanced. Do not commit past the record. |
| **Permanent for this record** | Deserialization error, schema violation, business rule violation | Do not retry forever. Write the record to a **dead-letter topic** with the original key, value, topic, partition, offset and the error, then commit and move on. |
| **Permanent for everything** | Wrong configuration, missing permission | Stop the consumer and alert. Retrying or dead-lettering every record only hides the problem. |

Points that are easy to miss:

- **A poison record blocks its partition.** If you retry a record that can never succeed and never commit past it, that partition stalls (and lag grows) while the other partitions continue. A dead-letter topic is how you avoid this without losing the record.
- **Never swallow exceptions in the loop and commit anyway.** That is at-most-once with extra steps.
- **Handle deserialization errors explicitly.** With the standard deserializers a bad record makes `poll()` itself throw, and the same record fails again on the next `poll()` unless you skip past it. Wrap the deserializer (or consume bytes and deserialize yourself) so you can route the record to the dead-letter topic. *(check: how our shared libraries handle this.)*
- **Monitor the dead-letter topic.** A dead-letter topic nobody reads is a slow way to lose data. Someone owns it, with an alert and a replay procedure.

## 6. Duplicates: make processing idempotent

Because delivery is at-least-once, the same record can reach your code twice (after a crash, a rebalance, or an application resending a record after a failed send; see page 01, section 4). Processing is **idempotent** when running it twice has the same effect as running it once. Typical ways:

- **Upsert by a natural key** instead of insert (`INSERT ... ON CONFLICT DO UPDATE`).
- **Store the message id** in the same transaction as the effect and skip ids you already have. Our Ingest Service writes a client-generated id as the Kafka header `message-id` for this purpose.
- **Write the result and the offset together** when the target is transactional (a database): keep the offset in the database in the same transaction as the data, and seek to it on start. Then "processed" and "committed" cannot diverge. This is more work than committing to Kafka and only worth it when duplicates are expensive.
- Do not rely on ordering of *effects* across partitions. Kafka orders records only within a partition. If order matters, the producer must put related records on the same key (for us: the field marked `kafka_key` in the Protobuf schema).

If your consumer reads from Kafka and writes to Kafka, Kafka transactions can make the read-process-write cycle atomic. That is a separate topic and out of scope here.

## 7. Shutdown and restart

- Call `consumer.wakeup()` from your shutdown hook (the only `KafkaConsumer` method that is safe from another thread). It makes a blocked `poll()` throw `WakeupException`, which ends the loop as shown in section 3.
- Then commit what you processed and call `close()`. Closing leaves the group cleanly, so the partitions move immediately instead of after the session timeout.
- In Kubernetes, give the pod a termination grace period longer than your slowest batch.

## 8. What silently weakens the guarantee

| Mistake | Effect |
|---|---|
| Committing before processing | Records are lost on a crash. |
| Auto-commit with asynchronous or queued processing | The committed offset runs ahead of the work; a crash loses records. |
| `auto.offset.reset=latest` for a new group | Existing data is skipped without any error. |
| Catching all exceptions and carrying on | Failed records are never retried, never dead-lettered. |
| Retrying a poison record forever | One partition stalls, lag grows. |
| Processing a batch longer than `max.poll.interval.ms` | The consumer is removed from the group, the batch is processed again by someone else, and your commit fails. |
| Sharing one `group.id` between different applications | Each application sees only part of the data. |
| Several threads using one `KafkaConsumer` | `ConcurrentModificationException`, or worse, undefined behaviour. |
| No `close()` on shutdown | Slow rebalance, repeated processing. |
| Non-idempotent side effects | Duplicates after every crash and rebalance. |

## 9. Checklist for code review

- [ ] `enable.auto.commit=false`, or an explicit reason why not.
- [ ] Offsets are committed only after the batch is processed.
- [ ] `auto.offset.reset` is a deliberate choice, not the default.
- [ ] Time to process `max.poll.records` records is far below `max.poll.interval.ms`.
- [ ] A rebalance listener commits processed offsets on partition revoke.
- [ ] Processing is idempotent, or duplicates are detected by message id.
- [ ] Failed records go to a dead-letter topic with enough context to replay them.
- [ ] The dead-letter topic has an owner and an alert.
- [ ] Consumer lag has an alert.
- [ ] `wakeup()`, final commit and `close()` run on shutdown.
- [ ] The restart path has been tested: kill the process mid-batch and check that nothing is lost and duplicates are handled.

## 10. Notes for Amazon MSK

On MSK, brokers are patched, resized and upgraded one at a time (page 05), which causes leader moves and, for consumers, rebalances. These recommendations come from AWS's client guidance for MSK:

| Setting | AWS recommendation | Note |
|---|---|---|
| `session.timeout.ms` / `heartbeat.interval.ms` | 60 s / 10 s for most use cases, and longer than the application's start-up time. | Classic group protocol. The Kafka client default is 45 s. |
| `group.instance.id` | A distinct value per instance (host name or pod id). | Static membership: makes behaviour deterministic and logs easier to correlate (section 4). |
| `partition.assignment.strategy` | `StickyAssignor` or `CooperativeStickyAssignor`. | Fewer partitions move during a rebalance. |
| `group.initial.rebalance.delay.ms` (broker setting) | About the average deployment time. | Stops a rolling deployment from causing continual rebalances. |
| `auto.commit.interval.ms` | At least 5 seconds, if you use auto-commit. | We use manual commits (section 2). |
| `isolation.level` | Set it explicitly; AWS recommends `read_uncommitted` and says some clients omit the setting. Use `read_uncommitted` with tiered storage. | Our rule in section 2 stays: `read_committed` only for transactional topics, and not with tiered storage. |
| Shutdown | A shutdown hook that closes the consumer on SIGTERM, with a random delay so that not all clients close at once. | Section 7. |

**Where AWS and this page differ: `auto.offset.reset`.** AWS suggests `latest` for new or recreated groups, to avoid loading the cluster by reading a whole topic. Section 2 suggests `earliest` when the group must see all data. A bulk read from `earliest` on a large topic is a real load event: decide per consumer, and for `earliest` start the instances in small batches.

**New consumer protocol.** Kafka 4.0 and later (our MSK cluster runs 4.2.x) offers `group.protocol=consumer`. With it, the session timeout is controlled by the broker (`group.consumer.session.timeout.ms`) and the client settings `session.timeout.ms` and `heartbeat.interval.ms` are not supported (Kafka client documentation). Pick one protocol per application and test rebalances and failover with it. *(check: client library versions that support it.)*

Connections: see page 01, section 2 (bootstrap list with one broker per zone, one client per application, jitter, IAM connection limits).

## Sources

- `KafkaConsumer` Javadoc (offset management, at-least-once, auto-commit requirement, `max.poll.interval.ms`, multi-threaded processing, `wakeup`): <https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java>
- `ConsumerConfig` (`enable.auto.commit` true and `auto.commit.interval.ms` 5000, `auto.offset.reset` default `latest`, `session.timeout.ms` 45000, `max.poll.records` 500, `isolation.level`): <https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java>
- `CommonClientConfigs` (descriptions of `max.poll.interval.ms`, `session.timeout.ms`, `heartbeat.interval.ms`): <https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/CommonClientConfigs.java>
- Kafka documentation, consumer configs: <https://kafka.apache.org/documentation/>

The defaults above come from the current Kafka source (trunk). They can differ in older client versions.

## Open points to settle before publishing

- Confirm the Kafka client version we run. Newer clients also offer a new group protocol (`group.protocol=consumer`) in which some of the timeouts above are set on the broker. This page describes the classic protocol.
- Decide our standard for `auto.offset.reset`.
- Decide the standard dead-letter topic naming and record format (headers for the original topic, partition, offset and error).
- Decide whether Kafka-to-Kafka exactly-once (transactions) gets its own page.
- This page has no example from our code base: the repository contains no consumer of its own (the Ingest Service only produces). Add one when a real consumer exists.
