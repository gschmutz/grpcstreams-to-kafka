# ATU Proxy: design

## Summary

The **ATU Proxy** is a Spring Boot client that reads the **Source topic** `atu-data` (JSON messages from the **ATU**s) and forwards every record over gRPC streams to the **Asset Hub Proxy**, which produces it to Kafka (`ingest-events`) and acks it. The ATU Proxy commits a source offset only after the corresponding Ack, so the chain is at-least-once from the Source topic to `ingest-events`. In production the Source topic lives on another Kafka cluster; for now it is a second topic on the same cluster. The decisions were made in a design interview (Q1 to Q16, answered in order below). Decisions 0006 and 0007 are recorded as ADRs.

```
ATUs -> [Source topic: atu-data, JSON] -> ATU Proxy --gRPC streams--> Asset Hub Proxy -> [ingest-events, Protobuf]
                                              |
                                              +--> [atu-data.dlq] (records that can never succeed)
```

## Terms

See `GLOSSARY.md`: **ATU**, **ATU Proxy**, **Source topic**, **Asset Hub Proxy**, **Ack**, **Message id**.

## Locked decisions

- **Delivery (Q1, ADR 0006)**: manual offset commit, only up to the contiguous watermark per source partition below which everything is acked OK or dead-lettered. At-least-once, duplicates possible after a crash or rebalance.
- **Message id (Q2, ADR 0006)**: `<source cluster name>/<topic>/<partition>/<offset>`, so a re-read record carries the same id.
- **Ordering (Q3, ADR 0007)**: one gRPC stream per source partition, in read order. The key of `ingest-events` stays `asset_uuid` (Q9); ADR 0003 and `TopicRouter` are unchanged.
- **Where offsets live (Q8)**: a normal consumer group on the source cluster (`__consumer_offsets`), manual commits. An own offsets topic only if the real source cluster does not allow group commits.
- **Poison records (Q10, ADR 0006)**: dead-letter topic `atu-data.dlq` on the Asset Hub cluster (1 partition, RF 3, `min.insync.replicas=2`, 7 days retention). Original key and value bytes, headers `message-id`, `dlq-source-cluster`, `dlq-source-topic`, `dlq-source-partition`, `dlq-source-offset`, `dlq-error`. The source offset is committed only after the dead-letter write is confirmed.
- **Retries (Q11)**: a broken stream or a `KAFKA_ERROR` Ack restarts the partition's stream with exponential backoff (100 ms to 30 s) and resends from the first un-acked record in order. `INVALID_REQUEST` goes to the dead-letter topic. Health is `DOWN` after 2 minutes with un-acked records and no progress.
- **Concurrency (Q12)**: one poll thread. Each assigned partition has a stream with an in-flight cap of 1000; at the cap the partition is paused and resumed as Acks arrive. Commits about every second. A rebalance waits up to 10 s for outstanding Acks of the revoked partitions, commits, and closes their streams. Scale out with more instances in the same group, up to the partition count.
- **Mapping (Q4)**: a hand-written Jackson mapper builds `DataItem` from the JSON: camelCase names as in the sample, a numeric `value` becomes a string, unknown fields (for example `resln`) are ignored. Required: `assetUuid` (a UUID), `idx`, `value`, `timestamp`. Optional: `ingestion`, `quality`, `state`, `cfgId`.
- **Module (Q5)**: Spring Boot module `atu-proxy`, plain `kafka-clients` consumer in a manual poll loop, generated stubs from `asset-hub-proxy-proto`. Actuator and Prometheus on port 8082.
- **Source topic (Q6)**: `atu-data`, 3 partitions, RF 3, `min.insync.replicas=2`, 2 hours retention, key `assetUuid` (text), JSON value; created through Jikkou. The source cluster has its own connection settings, and the consumer settings are a pass-through map (`atu.source.consumer.*`) so SASL or SSL can be added without code changes.

## Routine choices

- Offsets are committed with `commitSync` from the poll thread; Ack callbacks only record state.
- A single gRPC channel is shared by all partition streams of an instance.
- The consumer starts at `earliest` when the group has no committed offset.

## Testing

- Unit tests for the mapper and the offset watermark.
- Integration tests with Testcontainers Kafka and a fake Ingest server that can ack OK, answer `KAFKA_ERROR` or `INVALID_REQUEST`, hold Acks back, or break the stream: happy path, no commit before the Ack, invalid JSON to the dead-letter topic, `INVALID_REQUEST` to the dead-letter topic, resend after `KAFKA_ERROR`, resend after a broken stream.
- Drain load test (Q13), built into the load client as `atu-drain`: pre-fills `atu-data` with N JSON messages while no ATU Proxy runs, points a fresh consumer group at where the data starts, lets the ATU Proxy drain it into the Asset Hub Proxy, reports messages/s, and checks that every source record reached `ingest-events` (by the source-derived message ids). Results are in [archive/load-test-results-2026-12.md](archive/load-test-results-2026-12.md). The steady-rate test is `atu-latency`: a paced producer writes JSON to `atu-data` at a fixed rate (open loop, intended send times), an observer reads `ingest-events`, and the latency is the time from the intended send time to the record being stored; the pass criteria are p99 at or below the limit (default 200 ms), the target rate reached, and nothing lost.

## Risks

- A partition is capped at one stream's rate (ADR 0007).
- Duplicates reach `ingest-events` after a crash or rebalance; consumers deduplicate by message id (ADR 0004).
- Message ids depend on the source cluster name and offsets; recreating the Source topic reuses ids.
- The dead-letter topic must be watched, or poison records pile up unnoticed.

## Deferred (out of scope for now, Q16)

TLS and authentication between the proxies and to the source cluster; several Asset Hub Proxy instances behind a load balancer; JSON schema evolution and validation beyond the required fields; exactly-once delivery. Reopen when the real source cluster or production hardening is on the table.
