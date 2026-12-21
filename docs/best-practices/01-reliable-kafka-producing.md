# Producing reliably to Kafka - setting acks=all and min.insync.replicas

| Field | Value |
|---|---|
| Audience | Developers who write to Kafka topics |
| Status | Draft for review |
| Last checked | 2026-12-21 |
| Document owner | <name or team, to be assigned> |
| Binding part | Section 2 ("Our standard") is mandatory for every producer and topic on our Kafka cluster. Formal approval: <name and date, to be added> |

**Goal:** a record that your code has been told was written is not lost when a broker fails.

## The rule in one paragraph

**Our standard (section 2) is binding:** every topic is created with **replication factor 3** and **`min.insync.replicas=2`**, and every producer uses **`acks=all`** and **idempotence on**. Then treat the producer's send result (the callback or future) as the only proof of delivery: a record counts as written only once it reports success. With this setup a write is rejected rather than silently weakened when too few replicas are available.

## 1. The three settings and how they work together

| Setting | Where | What it does |
|---|---|---|
| `replication.factor` | Topic | How many copies of each partition exist (including the leader). |
| `min.insync.replicas` | Topic | The minimum number of in-sync replicas (including the leader) that must hold a write before it succeeds when the producer uses `acks=all`. |
| `acks` | Producer | How many acknowledgements the producer waits for before it considers a request complete. |

`acks` alone is not enough. According to the Kafka producer documentation:

- `acks=0`: the producer does not wait for any acknowledgement. There is no guarantee the server received the record, and retries do not apply.
- `acks=1`: the leader writes the record to its own log and answers without waiting for the followers. If the leader fails right after answering, before the followers copied the record, the record is lost. It can also be lost when leadership moves.
- `acks=all`: the leader waits for the full set of in-sync replicas. The record is not lost as long as at least one in-sync replica stays alive. This is the strongest guarantee available.

The catch: "the full set of in-sync replicas" can shrink. If two of three replicas fall out of sync, `acks=all` is satisfied by the leader alone, which is no better than `acks=1`. `min.insync.replicas` sets the floor. If the in-sync set is smaller than the floor, the broker rejects the write and the producer gets a `NotEnoughReplicas` (or `NotEnoughReplicasAfterAppend`) error. So:

- `acks=all` says "wait for every in-sync replica".
- `min.insync.replicas` says "and there must be at least this many of them".

Kafka's own topic documentation gives the typical combination: replication factor 3, `min.insync.replicas=2`, producer `acks=all`. A write then needs a majority of the replicas to have persisted it before the producer sees success. Records are also not visible to consumers until they are replicated to all in-sync replicas and the in-sync set meets the minimum.

## 2. Our standard (mandatory)

**This section is our decision, not a recommendation.** Every team that writes to our Kafka cluster must follow it, for new and for existing producers and topics. "Must" means a deviation needs a documented exception (end of this section). The reasons are in section 1 and in "What the standard survives" below.

### Topic settings (must)

```properties
replication.factor=3
min.insync.replicas=2
unclean.leader.election.enable=false
```

- All three are set on **every topic**, in the topic definition, even if the cluster default is already the same value.
- Unclean leader election lets a replica that is *not* in sync become leader as a last resort, "even though doing so may result in data loss". **On Amazon MSK Standard brokers the cluster default is `true`** (AWS default configuration, clusters without tiered storage), so it is also set to `false` in the cluster configuration.

### Producer settings (must)

```properties
acks=all
enable.idempotence=true
delivery.timeout.ms=120000        # must be at least 60000 on MSK; 120000 is our standard value
request.timeout.ms=30000          # must be at least 10000 on MSK; the client default of 30000 is our standard value
retry.backoff.ms=200              # must be at least 200 on MSK
max.in.flight.requests.per.connection=5   # 5 or lower
# retries: do not set; the default (maximum integer) is our standard
```

Notes on each:

- **`acks=all`** must be set explicitly, whatever the client version, so the intent is visible in code review. (Current clients default to it; older clients did not.)
- **`enable.idempotence=true`** must be set explicitly. It makes the producer's own retries safe (it ensures exactly one copy of each message is written, where retries after a broker failure could otherwise write duplicates). It requires `acks=all`, `retries` greater than 0 and `max.in.flight.requests.per.connection` of at most 5. If you enable it explicitly and set a conflicting value, the client throws a `ConfigException` at startup.
- **`max.in.flight.requests.per.connection`** is the number of requests the producer may have outstanding (sent but not yet answered) on one connection. The default is 5, and our standard is **5 or lower**. A higher value allows more requests in parallel, but with idempotence on it is not allowed: the broker keeps only the last 5 batches of each producer to detect duplicates, and "if the value is more than 5, previous batches may be removed on broker side". The client therefore refuses an explicit idempotent configuration above 5. Ordering is no reason to lower it: the documentation says that with idempotence on, ordering is preserved. Without idempotence and with retries, a value above 1 risks reordering after a failed send, which is one more reason idempotence is mandatory. Leave it at the default unless you have a measured reason.
- **`retries`** is not set: the default is the maximum integer, and the Kafka documentation says to leave it unset and use `delivery.timeout.ms` to control retry behaviour.
- **`delivery.timeout.ms`** is the upper bound on the time between `send()` returning and the producer reporting success or failure. It covers batching delay, waiting for the broker, and retries. It must be at least `request.timeout.ms` plus `linger.ms`. After it expires you get a failure, and your code must handle it (section 3).
- **`request.timeout.ms`** is how long the producer waits for the answer to a single request before it treats the request as failed and, if time remains, sends it again. It must be at least 10 seconds on MSK (AWS recommendation); the client default of 30 seconds meets that. Keep it well below `delivery.timeout.ms`, which must be at least `request.timeout.ms` plus `linger.ms`.
- **`retry.backoff.ms`** is the pause between two retries of a failed request. It must be at least 200 ms on MSK (AWS recommendation), so that many producers do not hammer a broker that is restarting (a retry storm).
- **The send result must be handled** as described in section 3. That is part of the standard, not an option.
- **The connection rules** (bootstrap list with one broker per zone, one producer per application, jitter) are part of the standard as well; see "Connections (must)" below.
- **Durability is not configurable by operators.** If your service exposes producer settings, keep `acks`, `enable.idempotence` and the topic's `min.insync.replicas` out of that list. Our Ingest Service forces them in code (`KafkaPublisher`) and only lets batching and compression be configured.
- Put **at least one broker from each Availability Zone** in the bootstrap list, so a client can still connect while one broker is being updated.

### How the standard is enforced

1. **Topics** are always created from code with these settings; a topic without them does not pass review.
2. **Producers** set the durability settings in code or in a shared producer library, not through per-environment configuration that anyone can change. Prefer the shared library approach of the Ingest Service.
3. **Code review** uses the checklist in section 7. A producer that does not meet it is not merged.

### Exceptions

A deviation (for example a loss-tolerant metrics topic that uses `acks=1`) needs a written exception that states the topic, the setting, the reason and the data that may be lost, approved by <approver, to be named>. Exceptions are listed in one place and reviewed regularly. Without an exception, the section above applies.

### What the standard survives

With replication factor 3, `min.insync.replicas=2` and `acks=all`:

![Three panels showing a write with all brokers healthy, one broker down and two brokers down](diagrams/01-acks-min-insync-replicas.png)

*Figure 1: what the standard setup does when brokers fail. With two brokers down the write is rejected, not weakened.*

| Situation | In-sync replicas | Result for producers |
|---|---|---|
| All brokers healthy | 3 | Writes succeed. Every write is on 3 copies when acknowledged. |
| One broker down | 2 | Writes still succeed. Every acknowledged write is on 2 copies. |
| Two brokers down | 1 | Writes are **rejected** with `NotEnoughReplicas`. Nothing is acknowledged that is only on one copy. |

So the cost of the setup is availability, not durability: when two replicas are gone, producers get errors instead of silently writing to a single copy. That is the intended trade-off. Your application must be ready to handle those errors (section 3).

Note the arithmetic: `min.insync.replicas` must be lower than the replication factor, or a single broker outage blocks all writes.

## 3. Handle the result of every send

`send()` is asynchronous. It returns before Kafka has answered, so a call that returned without an exception proves nothing.

![Sequence diagram: message arrives, send returns at once, producer sends batch, callback reports success, only then the upstream is acknowledged](diagrams/01-ack-after-callback.png)

*Figure 2: the upstream acknowledgement belongs after the callback, never after send() returns.*

Rules:

1. **Always check the outcome** via the callback (or the returned future). A fire-and-forget `send()` silently discards `NotEnoughReplicas` errors and timeouts.
2. **Only report success after the callback says success.** If you acknowledge upstream (an HTTP response, a consumed message offset, a gRPC Ack), do it from the callback, not when `send()` returns.
3. **Decide what a failure means for your flow, and do not add your own retry loop.** The producer already retries internally (`retries` is the maximum, bounded by `delivery.timeout.ms`), so a failed callback means those retries are used up, or the error cannot be retried at all (for example a record that is too large, a serialization error or missing permission). Resending the same record straight away rarely helps. Also note that after a delivery timeout the outcome can be unknown: the record may have been written without the producer learning about it. Choose one, in this order of preference:
   - **Pass the failure on, with no success acknowledgement.** Fail the request, or leave the source offset uncommitted, so that the source resends or redelivers. This is what the Ingest Service does: it answers the message with an error Ack (`KAFKA_ERROR`) instead of `OK`, and the client decides whether to resend it with the same `message-id`.
   - **Park the record in a dead-letter store** when nobody upstream can resend and the record must not be lost. If Kafka itself is the problem, the store must be outside Kafka (a database or object storage), because a dead-letter topic on the same cluster is unavailable too.
   - **Resend at application level only as a documented exception** (section 2, "Exceptions"): bounded in number and time, only for errors that can succeed later (a broker outage longer than `delivery.timeout.ms`, not a serialization or authorization error), and always with the same stable message id. A resend is a new produce request, so idempotence does not cover it and a duplicate is possible (section 4).

   Do not drop the record in any case.
4. **Flush before you exit.** `send()` only puts a record into an in-memory batch, which is sent when it is full (`batch.size`) or after `linger.ms`. Call `flush()` and then `close()` on shutdown so these buffered records are sent and their callbacks run before the process ends. Wait for the callbacks of the records that were in flight. With ack-after-callback (rule 2) an unflushed record is not lost, because it was never acknowledged and the source redelivers it, but it costs a needless redelivery and a possible duplicate. Flushing does not help against a crash or `kill -9`; only rule 2 does.
5. **Keep callbacks short.** The `KafkaProducer` documentation notes that callbacks generally run on the producer's I/O thread and should be reasonably fast, or they delay sending for other threads. Hand heavy work to another thread.

## 4. Duplicates: idempotence has limits

Idempotence covers retries done *inside one producer instance* (its own resends after a broker error). It does not cover:

- your application resending a record after a failure it reported, or after a crash and restart (a new producer instance is a new producer);
- a consumer reprocessing records.

So "no loss" and "no duplicates" are different goals, and Kafka gives you the first much more easily than the second. Always plan for **at-least-once**: give every message a stable id (in a header called `message-id`) so consumers can detect a duplicate.

## 5. What silently weakens the guarantee

| Mistake | Effect |
|---|---|
| `acks=1` or `acks=0` | Records can be lost when a leader fails or moves. |
| `min.insync.replicas=1` | `acks=all` degrades to "the leader alone" when followers lag. |
| Replication factor 1 | One broker failure loses the data. |
| `min.insync.replicas` equal to the replication factor | One broker outage blocks all writes. |
| `unclean.leader.election.enable=true` | A stale replica can become leader and acknowledged records can vanish. |
| `max.in.flight.requests.per.connection` above 5 with idempotence | Idempotence cannot be enabled; the broker keeps only 5 batches per producer. |
| Ignoring the send result | Failures are invisible. |
| Acknowledging upstream before the callback | You report success for a record Kafka may not have. |
| Exiting without `flush()` | Records still in the producer's memory buffer (batches waiting for `linger.ms` or `batch.size`) are never sent. If you already acknowledged them upstream, they are lost; with ack-after-callback they are redelivered instead. |

## 6. Cost, and why it is acceptable

`acks=all` makes each request wait for the followers, so latency per request is higher than with `acks=1`. You win most of it back by batching: the producer groups records per partition (`linger.ms`, `batch.size`), so one round trip carries many records.

In a benchmark done on a local laptop with `acks=all` and idempotence on, the producer client sustained about 82,500 messages per second with batching (`linger.ms=5`, 64 KB batches) and about 6,500 messages per second with batching switched off (`linger.ms=0`, `batch.size=0`). The durable setting was never the bottleneck; sending one record per request was. Do not lower `acks` to gain speed; tune batching instead.

## 7. Checklist for code review

- [ ] No deviation from section 2 without a documented exception.
- [ ] Topic has replication factor 3 and `min.insync.replicas=2`.
- [ ] `unclean.leader.election.enable` is false for this topic.
- [ ] Producer sets `acks=all` and `enable.idempotence=true` explicitly.
- [ ] `request.timeout.ms` is at least 10 s and `retry.backoff.ms` at least 200 ms (MSK).
- [ ] Bootstrap list has a broker from each zone, and there is one producer per application.
- [ ] `retries` is left at its default; `delivery.timeout.ms` is set deliberately.
- [ ] Every `send()` has a callback or a checked future.
- [ ] Upstream acknowledgement happens only after a successful callback.
- [ ] There is a defined action for a failed send (report to the caller without acknowledging, or dead-letter store); no retry loop on top of the producer's own retries unless it is a documented exception.
- [ ] The producer is flushed and closed on shutdown.
- [ ] Messages carry a stable id so consumers can handle duplicates.
- [ ] The error path has been tested (for example with a broker stopped).
