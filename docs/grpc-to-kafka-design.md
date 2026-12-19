# gRPC streaming ingest service to Kafka: design

> The **Ingest Service** described here is now called the **Asset Hub Proxy** (modules `asset-hub-proxy*`). A client that reads a Kafka topic and feeds it, the ATU Proxy, is described in [atu-proxy-design.md](atu-proxy-design.md).

## Summary

A Java 21 Spring Boot service (the **Ingest Service**) exposes a bidirectional gRPC stream. Clients stream typed Protobuf messages; the service produces each one to Kafka through a single shared idempotent producer (`acks=all`) using the Confluent Protobuf serializer and Schema Registry, and sends a per-message **Ack** back on the stream only after Kafka confirms it. In-flight messages per stream are bounded by gRPC manual flow control. Delivery is at-least-once: clients resend un-acked messages, and a client-generated **message id** (forwarded as a Kafka header) lets consumers deduplicate. A platys stack in `infra/` (Kafka, Schema Registry, a Kafka UI) is the realistic test environment; automated integration tests use Testcontainers. Security (TLS, client auth) is out of scope for v1.

## Terms

- **Ingest Service**: the Java gRPC server that receives messages from clients over a stream and produces them to Kafka. Avoid: bridge, gateway.
- **Ack**: a response on the stream confirming Kafka durably accepted a specific message, or reporting that it did not (error Ack). Avoid: receipt, confirmation.
- **Message id**: a client-generated identifier on every message that correlates it with its Ack and lets consumers deduplicate client retries. Avoid: request id, dedup key.

(Also kept in `GLOSSARY.md`.)

## Why

"I would like to create a service which can be invoked using gRPC streams and the message received should then be sent to a Kafka topic. It is important that it offers both reliability (no message loss, at least once guarantees) and high throughput. Implementation should be done using Java." Kafka messages must be schema-aware through Confluent Schema Registry. The Kafka stack for testing is a platys stack placed in `infra/`, created with `platys init` on the develop branch, with `config.yml` adapted to enable the necessary services.

## Locked decisions

Ratings are in the order UX / Correctness / Risk / Cost.

### Q1. Stream shape
**Bidirectional streaming**: the client streams messages and the server streams Acks back.

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. Bidirectional streaming** | good | good | good | good |
| B. Client streaming, one summary at close | mixed | poor | poor | good |
| C. Unary RPC per message | mixed | good | good | poor |

Rejected: B gives the client no feedback until the stream ends, so a crash leaves it not knowing what was lost. C is bounded by round trips and loses throughput. Cost of the choice: clients must track in-flight messages and handle redelivery.

### Q2. When an Ack is sent
**Per-message Ack from the Kafka producer send callback**, after `acks=all` with idempotence enabled.

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. Per-message Ack from producer callback** | good | good | good | mixed |
| B. Cumulative watermark Ack | mixed | good | mixed | good |
| C. Ack on receipt, before Kafka confirms | good | poor | poor | good |

Rejected: B needs contiguous sequence tracking because callbacks complete out of order across partitions (more complexity and subtle bugs). C breaks the no-loss guarantee. Weakest axis of A is cost (many small frames); Acks can be batched later without changing the contract.

### Q3. Payload and schema
**Typed Protobuf messages in the gRPC API**, serialized with Confluent's Protobuf serializer against the same Protobuf schema in Schema Registry.

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. Typed Protobuf end to end** | good | good | mixed | good |
| B. Generic envelope with client-serialized bytes | mixed | mixed | mixed | good |
| C. Protobuf in, Avro out | mixed | mixed | mixed | mixed |

Rejected: B makes the service schema-blind and lets bad bytes into Kafka. C adds conversion code and a drift risk. Weakest axis of A is risk: the service is coupled to its compiled message types, so a new type means a release (a DynamicMessage-based design could lift that later).

### Q4. Topic and key selection
**Topic from service configuration per message type; key from a designated field in the message.**

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. Config-mapped topic, key from message field** | good | good | good | good |
| B. Client names topic and key per request | good | mixed | poor | good |
| C. One fixed topic, client-supplied key | mixed | mixed | good | good |

Rejected: B makes the service an open write proxy. C cannot separate message types. Changing a key field later repartitions history, so the key per message type must be chosen carefully.

### Q5. Backpressure
**gRPC manual flow control**: the service requests the next message only while the per-stream in-flight count is under a limit.

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. gRPC manual flow control with in-flight limit** | good | good | good | good |
| B. Application-level window, reject or close beyond N | mixed | mixed | good | good |
| C. Unbounded internal queue, JVM heap as limit | good | poor | poor | mixed |

Rejected: B needs an extra protocol and trusts client behaviour. C risks memory exhaustion and loss on crash. Weakest axis of A is ux: naive clients that do not honor flow-control readiness can block.

### Q7. Producer tuning
**One shared idempotent producer; batching and compression (lz4 or zstd) in externalized config with tuned defaults (for example linger 5 ms, 64 KB batches); durability settings locked.**

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. Shared producer, tunable batching, locked durability** | good | good | good | good |
| B. Producer per stream | mixed | poor | mixed | poor |
| C. Fully hardcoded settings | mixed | mixed | mixed | good |

Rejected: B defeats cross-stream batching and multiplies connections. C prevents tuning latency against throughput. Residual risk of A: a producer-level fault affects all streams at once, reported per message through Acks.

### Q8. Duplicates from client retries
**Require a client-generated message id on each message and forward it as a Kafka header; the service does not deduplicate.**

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. Message id header, no service-side dedup** | good | good | mixed | good |
| B. Service-side dedup by (client id, sequence) | good | mixed | mixed | poor |
| C. Ignore duplicates | good | poor | poor | good |

Rejected: B needs shared state across instances and still is not exactly-once. C leaves consumers no way to detect duplicates. Weakest axis of A is risk: duplicates are possible and are part of the documented at-least-once contract that consumers must handle.

### Q13. Security
**Out of scope for v1**: plaintext locally; TLS and client authentication left to a proxy or later work, documented as a known gap.

| Option | UX | Correctness | Risk | Cost |
|---|---|---|---|---|
| **A. Out of scope for v1** | good | mixed | poor | good |
| B. Configurable TLS and Kafka/Registry security, no client auth | good | good | mixed | good |
| C. TLS plus mandatory client auth | mixed | good | good | mixed |

Rejected: B (my recommendation) and C were passed over by you in favour of keeping v1 minimal. Consequence: anyone who can reach the port can write to the mapped topics, so deploy only on a trusted network until this is revisited.

## Routine choices

- **Q6, Kafka failure**: per-message error Ack with a status code; the stream stays open and the client decides on retry. Stream termination is reserved for stream-level faults (shutdown, auth). Rejected: terminate the whole stream; retry forever internally.
- **Q9, Java stack**: Spring Boot with Maven (your pick, instead of the recommended plain Java 21 with grpc-java).
- **Q10, gRPC integration**: official Spring gRPC project (`spring-grpc-spring-boot-starter`), which still exposes the grpc-java service base class so Q5 flow control works. Rejected: the community grpc-server-spring-boot-starter; plain grpc-java server as a bean.
- **Q11, testing**: unit tests plus integration tests against Testcontainers Kafka and Schema Registry in the build; the platys stack is for manual and load testing. Rejected: tests requiring the platys stack; unit tests only.
- **Q12, shutdown**: graceful drain: stop reading, wait (bounded timeout) for pending Acks, flush the producer, close streams with UNAVAILABLE so clients reconnect and resend un-acked messages. Rejected: immediate close.
- **Q14, observability**: Spring Boot Actuator and Micrometer: received, acked and error-acked counts, in-flight gauge, Ack latency timer, Kafka producer metrics, health endpoint. Rejected: logs only.
- **Q15, platys services**: Kafka broker(s), Confluent Schema Registry, and a Kafka UI. Prometheus and Grafana were not selected; they can be added later in `config.yml`.

## Verified facts

- The project folder was empty at the start; there is no existing code, glossary or ADR to reconcile with.
- Nothing about current library or platys versions was verified. Check the current Spring gRPC release and its Spring Boot compatibility when scaffolding, and the available platys service names when editing `config.yml`.

## Risks

- No TLS or client authentication in v1 (Q13): the port must be on a trusted network.
- At-least-once means duplicates reach Kafka; consumers must deduplicate by message id (Q8).
- A shared producer fault affects every stream at once (Q7).
- The service is coupled to its compiled Protobuf message types (Q3); a new type needs a release.
- Changing a message type's key field later repartitions history (Q4).
- Spring gRPC is a newer project than the community starter (Q10), so verify maturity for bidirectional streaming with manual flow control.

## Deferred

None.

## Open threads

- Q9: your Spring Boot choice departs from the recommendation of plain Java. Q10 (explore table) and the Spring gRPC integration are where this matters most; reopen Q9 if manual flow control proves awkward in Spring gRPC.
- Whether to add Prometheus and Grafana to the platys stack once load testing starts.

## Implementation notes from the request

- Create `infra/` and run `platys init` on the develop branch inside it, then adapt `config.yml` to enable Kafka, Schema Registry and a Kafka UI.
