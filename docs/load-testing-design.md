# Load testing the Ingest Service: design

## Summary

A dedicated **Load client** (our own Java gRPC client, shipped as a runnable jar from a new `asset-hub-proxy-loadtest` Maven module) drives the Ingest Service through a stepped ramp and reports the **Sustainable rate**: the highest steady rate at which every message is acked OK and p99 Ack latency stays under 100 ms. A first closed-loop run finds the approximate ceiling, then open-loop stages (latency measured from the scheduled send time) measure honestly around it. After each run the topic is read back to prove every OK-acked message id is stored exactly once. Everything runs on the laptop against the platys stack (with Prometheus and Grafana added); the environment is recorded with every result. Results are one JSON file per run plus a console summary.

## Terms

- **Load client**: a real gRPC client built for load testing; it opens Ingest streams, sends messages with message ids and records every Ack. Avoid: benchmark script, smoke client.
- **Sustainable rate**: the highest steady message rate at which every message is acked OK and p99 Ack latency stays within the agreed limit. Avoid: max throughput, peak.
- Existing terms (Ingest Service, Ack, Message id) are defined in `GLOSSARY.md` and in `docs/grpc-to-kafka-design.md`.

## Why

"Can we do load testing with a real client and test how many messages we can send." A one-stream smoke run showed about 200,000 messages in 3 seconds, but that measured one stream on one machine with no per-message latency and no proof of no loss. The goal is a repeatable way to measure the maximum sustained throughput and Ack latency of the Ingest Service without losing messages, so that design values such as `assethub.max-in-flight` (default 1000, ADR 0005) and producer batching are backed by numbers.

## Locked decisions

Ratings are in the order UX / Correctness / Risk / Cost.

### Q2. What the measurement is
**Sustainable rate from a stepped ramp**: a fixed payload size and stream count per series; step the load up in stages; report the highest stage where every message is acked OK and p99 Ack latency stays under the limit (Q6: 100 ms).

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. Stepped ramp, sustainable rate** | good | good | good | mixed |
| B. Peak burst messages per second | good | poor | mixed | good |
| C. Soak at a fixed moderate rate | mixed | good | good | poor |

Rejected: B mostly measures client and buffering behaviour. C finds leaks but does not locate the ceiling; it can be added later. Cost of the choice: a ramp takes minutes per run instead of seconds.

### Q3. Proving nothing was lost
**After the run, consume the topic and check that every message acked OK appears exactly once by message id**, and report acked-but-missing and duplicated ids.

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. Per-id check against Kafka** | good | good | good | mixed |
| B. Totals only (OK Acks vs end offset growth) | good | mixed | mixed | good |
| C. No verification | good | poor | poor | good |

Rejected: B can hide a loss balanced by a duplicate. C makes any throughput number meaningless. Cost of the choice: reading millions of records back takes time (a compact id set or hash is enough); it runs after the measurement, so it does not affect the numbers.

### Q8. Where the Load client lives
**A multi-module Maven build** so the client ships as its own runnable jar (user's choice over the recommended test-sources main class).

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| A. Main class in the existing test sources | mixed | good | good | good |
| **B. Multi-module build, client as its own jar** | good | good | mixed | good |
| C. Separate repository with a published proto artifact | mixed | good | poor | good |

Rejected: A has no standalone jar and runs only through Maven. C needs a published proto artifact and cross-repo versioning. Cost of the choice: restructuring touches every path in the repo.

### Q10. Module layout
**Three modules under a parent pom**: `asset-hub-proxy-proto` (protos and generated stubs), `asset-hub-proxy` (the Spring Boot service and its tests), `asset-hub-proxy-loadtest` (the Load client, no Spring).

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. proto + service + loadtest** | good | good | good | good |
| B. Two modules, protos stay in the service | mixed | mixed | mixed | good |
| C. Shared proto and service, client as a second main class in the service | mixed | mixed | mixed | good |

Rejected: B makes the client depend on the service. C keeps Spring and the Kafka producer on the client's classpath and gives no separate jar. Cost of the choice: effort. README, docs, test infra paths and git history for moved files change (git tracks the moves as renames).

## Routine choices

- **Q1, tool**: our own Java Load client on the generated stubs, because generic tools (ghz, k6) measure per call or per stream, not per message inside a stream, and cannot feed the Q3 id check. Rejected: ghz; k6.
- **Q4, environment**: everything on the laptop (service JVM, Load client JVM, platys stack), with hardware, JVM settings and stack config written into every result. Absolute numbers are laptop-bound and noisy and must not be presented as a production capacity promise. Rejected: service in a container with CPU limits; dedicated hosts (the upgrade path when a real capacity number is needed).
- **Q5, settings varied**: number of concurrent streams, payload size, per-stream in-flight limit (`assethub.max-in-flight`) and producer batching (`linger.ms`, `batch.size`, compression), all four. The matrix is large, so the ramp must be automated; vary batching as a second round after the baseline.
- **Q6, latency limit**: p99 Ack latency under **100 ms** (user's final answer; an earlier pick of 1 second was replaced). Rejected: 500 ms; 1 second.
- **Q7, load generation**: both modes. A closed-loop run finds the approximate ceiling, then open-loop stages at fixed target rates measure latency from the scheduled send time, which avoids coordinated omission. Rejected: open loop alone (wastes stages far below the ceiling); closed loop alone (hides latency growth).
- **Q9, extra numbers**: Prometheus and Grafana added to the platys stack for live dashboards (user's choice over the recommended per-stage Actuator snapshot). The service already exposes `ingest.inflight`, `ingest.ack.latency` and Ack status counters. Rejected: client side only. The per-stage snapshot in the result file was not selected; consider adding it so each run stays self-contained.
- **Q11, scraping**: Prometheus scrapes `host.docker.internal:8080` through a platys custom scrape config; the service and the Load client stay native. Rejected: running the service as a container in the platys network.
- **Q12, stage timing**: 20 s warm-up, then 60 s measured per stage, configurable. Rejected: 5 s plus 15 s (unstable p99); 60 s plus 5 minutes (too slow for a matrix).
- **Q13, results**: one JSON file per run in a git-ignored results folder, plus a console summary table; a short markdown summary of notable runs is committed by hand. Rejected: console only; committing every run.

## Verified facts

- A one-stream smoke run with `IngestSmokeClient` acked 200,000 messages in about 3 seconds against the local platys stack; partition end offsets matched (200,005 with the earlier 5-message run).
- The service already exposes Actuator and Prometheus endpoints with `ingest.inflight`, `ingest.ack.latency` and Ack counters by status (`application.yml` exposes `health,info,metrics,prometheus`).
- The platys stack currently has Kafka (3 brokers), Schema Registry, Kafka UI and Jikkou; Prometheus and Grafana are not yet enabled (`config.yml`).
- Existing helpers to build on: `TestStream` and `KafkaAssertions` in the service's test sources, and `IngestSmokeClient`, now the seed of the `asset-hub-proxy-loadtest` module.

## Risks

- Laptop numbers are noisy and bound to one machine; the service, Load client and 3 brokers with replication factor 3 compete for CPU (Q4).
- The multi-module restructuring touches every path and breaks existing instructions until updated (Q8, Q10).
- Closed-loop runs hide latency growth if used alone; the ramp must use open-loop stages for latency (Q7).
- With four varied dimensions (Q5) the matrix is large; stages of 80 s each (Q12) can make a full matrix take hours.
- The loss check reads millions of records back; it must not run during the measured window (Q3).
- Reading Q6 at 100 ms: with a 5 ms linger it should pass at low load, but laptop CPU contention may make it fail early.

## Deferred

None.

## Open threads

- Q9: Prometheus and Grafana were chosen, but a per-stage snapshot of Actuator metrics written into each result file (the recommended option) would keep results self-contained. Decide whether to add it.
- Whether to write an ADR for the multi-module layout (Q8 and Q10).
