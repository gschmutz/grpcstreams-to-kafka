# Consuming reliably from Kafka: offsets, rebalances and failures

| Field | Value |
|---|---|
| Audience | Developers who read from Kafka topics |
| Status | Draft for review |
| Last checked | 2026-12-21 |
| Document owner | <name or team, to be assigned> |

**Goal:** every record that was written to a topic is processed at least once, even when your service crashes, restarts or is rebalanced, and a single bad record does not stop the stream.

## The rule in one paragraph

A consumer is reliable when it **commits an offset only after the records before that offset are fully processed**. That gives **at-least-once** delivery: after a crash you re-read from the last committed offset, so some records are processed twice but none are skipped. Make your processing **idempotent** (or detect duplicates by message id), handle **rebalances** by committing before partitions are taken away, send records you cannot process to a **dead-letter topic** instead of blocking or dropping them, and **close the consumer** on shutdown.

## 1. What an offset commit means

The committed offset of a partition is where a consumer group continues after a restart or rebalance. It is a promise you make: "everything before this is done". There are two ways you can commit:

| Commit timing | What happens on a crash | Delivery |
|---|---|---|
| Commit **after** processing | Records since the last commit are read again. | **At-least-once** (duplicates possible, no loss). |
| Commit **before** processing | Records that were committed but not yet processed are skipped. | **At-most-once** (loss possible). |

![Two timelines of offsets 10 to 16 showing a crash when committing after processing and when committing before processing](diagrams/02-commit-timing.png)

*Figure 1: committing after processing gives duplicates, committing before gives loss.*

**Decision (2026-12-22): every consumer uses at-least-once delivery.** That means committing only after processing and making processing idempotent (section 4). **At-most-once (commit before processing) is allowed only as an approved exception**: the team documents why a lost record is acceptable for that consumer (for example a metrics feed where the next value replaces the last), and `<approver, to be named>` approves it in writing before the consumer goes live. An exception covers one consumer, not a topic or a team.

## 2. Recommended baseline

```properties
group.id=<one stable id per application>
enable.auto.commit=false
auto.offset.reset=earliest        # or none, see below
max.poll.records=500              # the default; lower it if one batch takes long to process
max.poll.interval.ms=300000       # the default; must exceed your worst-case batch time
isolation.level=read_committed    # only if producers use transactions
```

- **`enable.auto.commit=false`** and commit yourself. Auto-commit defaults to `true` with a 5 second interval. Auto-commit can also be at-least-once, but only if you "consume all data returned from each call to `poll()` before any subsequent calls, or before closing the consumer"; otherwise "the committed offset [can] get ahead of the consumed position, which results in missing records". That rule is easy to break once processing moves to another thread or a queue, so manual commits are the safer default.
- **`auto.offset.reset`** only applies when the group has no committed offset (new group) or the offset no longer exists (data was deleted by retention). The default is `latest`, which silently skips everything already in the topic. For a new consumer group that must see all data, set `earliest`. For a group that must never skip data silently, use `none`: the consumer then fails loudly and you decide what to do. *(check: which of the two we want as our standard.)*
- **`isolation.level`** defaults to `read_uncommitted`. If producers write transactionally and you must not see aborted records, set `read_committed`.
- **One `group.id` per application**, not per instance. Instances of the same application share the id and split the partitions among themselves. Two different applications reading the same topic need two different ids, or they will steal each other's partitions.

## 3. Failures while processing a record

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

## 4. Duplicates: make processing idempotent

Because delivery is at-least-once, the same record can reach your code twice (after a crash, a rebalance, or an application resending a record after a failed send; see page 01, section 4). Processing is **idempotent** when running it twice has the same effect as running it once. Typical ways:

- **Upsert by a natural key** instead of insert (`INSERT ... ON CONFLICT DO UPDATE`).
- **Store the message id** in the same transaction as the effect and skip ids you already have. Our Ingest Service writes a client-generated id as the Kafka header `message-id` for this purpose.
- **Write the result and the offset together** when the target is transactional (a database): keep the offset in the database in the same transaction as the data, and seek to it on start. Then "processed" and "committed" cannot diverge. This is more work than committing to Kafka and only worth it when duplicates are expensive.
- Do not rely on ordering of *effects* across partitions. Kafka orders records only within a partition. If order matters, the producer must put related records on the same key (for us: the field marked `kafka_key` in the Protobuf schema).

If your consumer reads from Kafka and writes to Kafka, Kafka transactions can make the read-process-write cycle atomic. That is a separate topic and out of scope here.

## 5. Shutdown and restart

- Call `consumer.wakeup()` from your shutdown hook (the only `KafkaConsumer` method that is safe from another thread). It makes a blocked `poll()` throw `WakeupException`, which ends the loop.
- Then commit what you processed and call `close()`. Closing leaves the group cleanly, so the partitions move immediately instead of after the session timeout.
- In Kubernetes, give the pod a termination grace period longer than your slowest batch.

## 6. What silently weakens the guarantee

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

## 7. Checklist for code review

- [ ] `enable.auto.commit=false`, or an explicit reason why not.
- [ ] Offsets are committed only after the batch is processed.
- [ ] Any at-most-once consumer has an approved, documented exception.
- [ ] `auto.offset.reset` is a deliberate choice, not the default.
- [ ] Time to process `max.poll.records` records is far below `max.poll.interval.ms`.
- [ ] A rebalance listener commits processed offsets on partition revoke.
- [ ] Processing is idempotent, or duplicates are detected by message id.
- [ ] Failed records go to a dead-letter topic with enough context to replay them.
- [ ] The dead-letter topic has an owner and an alert.
- [ ] Consumer lag has an alert.
- [ ] `wakeup()`, final commit and `close()` run on shutdown.
- [ ] The restart path has been tested: kill the process mid-batch and check that nothing is lost and duplicates are handled.
