# Solution architecture: moving data between Kafka clusters reliably and at high throughput

Audience: technical architects and product owners.
Status: describes the implementation on `main`. Figures come from the load tests in [load-test-results.md](load-test-results.md).

## 1. At a glance (for product owners)

**What it does.** Records written by the ATUs to a Kafka topic on one cluster (the *Source topic* `atu-data`) are copied to a topic on another cluster (`ingest-events`), where the asset platform reads them. Two small services do the copying: the **ATU Proxy** reads the Source topic, the **Asset Hub Proxy** writes the target topic, and they talk to each other over gRPC.

**What you can rely on.**

| Promise | How it is kept | What it costs |
|---|---|---|
| No record is lost | A record is only marked as read on the source once the target cluster has stored it on several brokers | After a crash a few records can arrive twice (see [section 6](#6-failure-behaviour)) |
| Order is kept per source partition | One gRPC stream per partition, records sent in read order | Parallelism is limited to the number of source partitions |
| Bad records do not block good ones | Records that can never succeed go to a dead-letter topic | Someone has to look at the dead-letter topic |
| A stuck bridge is visible | Health turns DOWN after 2 minutes without progress | None |

**How fast.** At the default producer settings the bridge drained a 5,000,000-message backlog at about **183,000 messages/s** on one shared laptop and sustained **100,000 to 150,000 messages/s** end to end (p99 of 19 ms at 100,000; limit: 200 ms). On two AWS machines it sustained **100,000 messages/s** at a p99 of 18 ms. No record was lost in any drain or direct ingest test of the 42 runs. A capacity figure for production needs production-like hardware; treat these numbers as a lower bound.

**What is not covered yet.** TLS and authentication, a load-balanced Asset Hub Proxy, JSON schema evolution on the source, exactly-once delivery.

## 2. Context

```mermaid
flowchart LR
    ATU["ATUs"] --> SRC
    subgraph SC["Source Kafka cluster"]
        SRC[("atu-data<br/>JSON, 3 partitions")]
    end
    subgraph BR["The bridge"]
        AP["ATU Proxy<br/>Kafka consumer + gRPC client"]
        HP["Asset Hub Proxy<br/>gRPC server + Kafka producer"]
    end
    subgraph TC["Target Kafka cluster (Asset Hub)"]
        TGT[("ingest-events<br/>Protobuf DataItem")]
        DLQ[("atu-data.dlq<br/>dead letters")]
        SR["Schema Registry"]
    end
    SRC -- "poll" --> AP
    AP -- "gRPC bidirectional streams<br/>records out, Acks back" --> HP
    HP -- "produce, acks=all" --> TGT
    HP -. "schema" .-> SR
    AP -. "invalid records" .-> DLQ
    TGT --> CONS["Asset platform consumers"]
```

Why two services and not Kafka MirrorMaker or Kafka Connect: the source speaks JSON and the target wants typed Protobuf, so every record is validated and converted on the way; and the Asset Hub Proxy is also the single entry point for any other gRPC client that wants to write to the Asset Hub (see [ADR 0002](adr/0002-typed-protobuf-end-to-end.md) and [ADR 0003](adr/0003-topic-and-key-from-service-config.md)). The price is that the delivery guarantees have to be built, which is what the rest of this document is about.

## 3. Requirements and quality attributes

| Quality | Requirement | Where it is met |
|---|---|---|
| Durability | A record acknowledged to the source side is stored with replication factor 3 and min ISR 2 on the target | Decision 1 |
| Delivery | At-least-once, duplicates detectable | Decisions 1, 2 |
| Ordering | Per source partition, and per asset on the target | Decision 3 |
| Throughput | 100,000+ messages/s sustained | Decision 4 |
| Latency | p99 under 200 ms from source record to stored record | Decision 4 |
| Resilience | Survive broker, proxy, network and consumer-group changes without loss | Decision 5, [section 6](#6-failure-behaviour) |
| Operability | Visible health, metrics, a place for bad data | [section 8](#8-operations) |

## 4. Building blocks

```mermaid
flowchart TB
    subgraph ATUP["ATU Proxy (Spring Boot)"]
        POLL["Poll loop<br/>one thread, owns the consumer"]
        MAP["DataItemMapper<br/>JSON to DataItem"]
        PS0["PartitionStream 0"]
        PS1["PartitionStream 1"]
        PS2["PartitionStream 2"]
        WM["OffsetWatermark<br/>per partition"]
        DLP["DeadLetterPublisher"]
        POLL --> PS0 & PS1 & PS2
        PS0 --> MAP
        PS0 --- WM
    end
    subgraph HUB["Asset Hub Proxy (Spring Boot)"]
        GRPC["AssetHubProxyGrpcService<br/>manual flow control"]
        ROUTE["TopicRouter<br/>type to topic, key field"]
        PUB["KafkaPublisher<br/>schema-registry or plain"]
        GRPC --> ROUTE --> PUB
    end
    PS0 ==> GRPC
    PS1 ==> GRPC
    PS2 ==> GRPC
    PUB --> KT[("ingest-events")]
    DLP --> DL[("atu-data.dlq")]
    PS0 -.-> DLP
```

The thick arrows are the gRPC streams, one per source partition.

| Component | Responsibility | Source |
|---|---|---|
| `AtuProxy` | Single poll thread, back-pressure (pause/resume), periodic commit, rebalance handling | [AtuProxy.java](../atu-proxy/src/main/java/com/github/gschmutz/atu/AtuProxy.java) |
| `PartitionStream` | One gRPC stream for one source partition: sends in order, tracks open records, restarts with backoff, resends | [PartitionStream.java](../atu-proxy/src/main/java/com/github/gschmutz/atu/PartitionStream.java) |
| `OffsetWatermark` | Lowest offset that is not done yet, i.e. the safe commit position | [OffsetWatermark.java](../atu-proxy/src/main/java/com/github/gschmutz/atu/OffsetWatermark.java) |
| `AssetHubProxyGrpcService` | Receives records, produces them, sends one Ack per record after Kafka confirms | [AssetHubProxyGrpcService.java](../asset-hub-proxy/src/main/java/com/github/gschmutz/ingest/AssetHubProxyGrpcService.java) |
| `AbstractKafkaPublisher` | The shared producer: `acks=all`, idempotence, message-id header | [AbstractKafkaPublisher.java](../asset-hub-proxy/src/main/java/com/github/gschmutz/ingest/AbstractKafkaPublisher.java) |

## 5. The five decisions

Each decision names what it guarantees, how it is implemented, and what it costs. The numbering matches the architecture deck.

### 5.1 Decision 1: acknowledge only after Kafka confirms ([ADR 0001](adr/0001-per-message-ack-after-kafka-confirms.md))

The gRPC contract is a bidirectional stream: the client streams records, the server streams back **one Ack per record**. In this document, *Ack* always means this gRPC message from the Asset Hub Proxy to the ATU Proxy. The Kafka producer's own broker confirmation (`acks=all`) is a separate mechanism, and is always called the *Kafka confirmation* or `acks=all`.

```proto
service IngestService {
  rpc Ingest(stream IngestRequest) returns (stream IngestAck);
}

message IngestRequest {
  string message_id = 1;            // unique per message, correlates the Ack, becomes a Kafka header
  oneof payload { ceon.asset.v1.DataItem data_item = 2; }
}

message IngestAck {
  string message_id = 1;
  Status status = 2;                // OK, INVALID_REQUEST, KAFKA_ERROR
  string error = 3;
  int32 partition = 4;              // set when OK: where Kafka stored it
  int64 offset = 5;
  enum Status { STATUS_UNSPECIFIED = 0; OK = 1; INVALID_REQUEST = 2; KAFKA_ERROR = 3; }
}
```

The Ack is sent from the producer callback, which Kafka invokes only after the brokers confirmed the write:

```java
// AssetHubProxyGrpcService.Stream.onNext (abridged)
publisher.send(topic.get(), router.keyFor(message), message, id, (metadata, error) -> {
    if (error == null) {
        completed(IngestAck.newBuilder().setMessageId(id).setStatus(IngestAck.Status.OK)
                .setPartition(metadata.partition()).setOffset(metadata.offset()).build());
    } else {
        completed(kafkaError(id, error));   // status KAFKA_ERROR, the client will retry
    }
});
```

The durability settings are not tunable, so a configuration change cannot weaken the guarantee:

```java
// AbstractKafkaPublisher (abridged)
config.putAll(extraConfig);                                   // linger.ms, batch.size, compression.type
config.put(ProducerConfig.ACKS_CONFIG, "all");                // forced
config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);   // forced
```

Together with topics created with replication factor 3 and `min.insync.replicas=2`, an `OK` Ack means the record survives the loss of one broker.

**Cost:** a record's gRPC Ack cannot be sent until Kafka has confirmed the write, so every record waits for one round trip to the brokers (the producer's `acks=all` confirmation) before its Ack goes back to the client. If the client waited for each Ack before sending the next record, throughput would be limited to one round trip per record. Decision 4 avoids that by keeping many records in flight, so these waits overlap.

### 5.2 Decision 2: commit the source offset only after the Ack ([ADR 0006](adr/0006-atu-proxy-commits-after-ack.md))

The ATU Proxy never lets Kafka auto-commit. Every record read from the Source topic is tracked as *open* until it is acknowledged `OK` or its dead-letter write is confirmed. The commit position is the lowest open offset, so it can never skip a gap even when Acks arrive out of order.

```mermaid
stateDiagram-v2
    [*] --> Open: read from Source topic, sent on stream
    Open --> Done: Ack OK
    Open --> Open: stream broke or KAFKA_ERROR, resent in order
    Open --> DeadLettered: invalid JSON or INVALID_REQUEST
    DeadLettered --> Done: dead-letter write confirmed
    Done --> Committed: below the lowest open offset
    Committed --> [*]
```

```java
// OffsetWatermark.java
final class OffsetWatermark {
    private final TreeSet<Long> open = new TreeSet<>();
    private long next = -1;

    void opened(long offset) { open.add(offset); next = Math.max(next, offset + 1); }
    void done(long offset)   { open.remove(offset); }

    /** The offset to commit (the next one to read after a restart). */
    long commitOffset() {
        if (next < 0) return -1;
        return open.isEmpty() ? next : open.first();
    }
}
```

Example: offsets 5, 6, 8, 9 are acknowledged and 7 is still open. The commit position is 7. After a crash the ATU Proxy restarts at 7 and sends 8 and 9 again.

Each record carries a **message id derived from its source coordinates**, so a re-read record carries the same id as the first time:

```java
// MessageIds.java
static String of(String cluster, String topic, int partition, long offset) {
    return cluster + "/" + topic + "/" + partition + "/" + offset;   // e.g. src/atu-data/2/418233
}
```

The id travels as the Kafka header `message-id` on `ingest-events`. That is how duplicates are recognised and how the load test proves that every source record arrived exactly once or more and none is missing.

Commits are `commitSync` from the poll thread about once a second, not per record:

```java
// AtuProxy.commit (abridged)
long offset = stream.commitOffset();
if (offset >= 0 && offset > lastCommitted.getOrDefault(partition, -1L)) {
    offsets.put(partition, new OffsetAndMetadata(offset));
}
consumer.commitSync(offsets);
```

**Cost:** at-least-once, not exactly-once. After a crash, up to the records that were open at that moment arrive twice.

### 5.3 Decision 3: one stream per source partition ([ADR 0007](adr/0007-one-stream-per-source-partition.md))

```mermaid
flowchart LR
    P0["Source partition 0"] --> S0["gRPC stream 0"]
    P1["Source partition 1"] --> S1["gRPC stream 1"]
    P2["Source partition 2"] --> S2["gRPC stream 2"]
    S0 & S1 & S2 --> H["Asset Hub Proxy"]
    H --> T[("ingest-events<br/>key = asset_uuid")]
```

- **Order:** records of one partition leave in read order on one stream, and gRPC delivers a stream in order. A resend after a failure starts again from the first open record, also in order.
- **Parallelism:** the streams run side by side. Starting more ATU Proxy instances with the same consumer group `atu.source.group-id` shares the partitions between them; the useful maximum is the partition count.
- **Target key:** the key of `ingest-events` stays the asset UUID, taken from the field marked in the proto, so one asset always lands on one target partition:

```proto
message DataItem {
  string asset_uuid = 1 [(ingest.kafka_key) = true];   // Kafka key on the target, see ADR 0003
  int64 idx = 2;
  // ...
}
```

We considered adding the record index to the key to spread load further and rejected it: the asset UUID alone keeps per-asset order, which is what consumers need.

**Cost:** throughput per partition is bounded by one stream; scale-out stops at the partition count.

### 5.4 Decision 4: pipeline instead of waiting for each Ack ([ADR 0005](adr/0005-grpc-manual-flow-control-for-backpressure.md))

A bridge that waits for each Ack before sending the next record would run at one Kafka round trip per record. Instead each stream keeps up to **1,000 records in flight**, and Kafka batches the concurrent records on the target side.

*Server side:* inbound flow control is manual. The server asks the client for the next record only when an earlier one has been acknowledged, so memory per stream is bounded and a slow Kafka slows the sender instead of piling up records.

```java
// AssetHubProxyGrpcService (abridged)
call.disableAutoInboundFlowControl();
call.request(properties.maxInFlight());          // open the window: 1000 records

// ...and in completed(ack), after the Ack was sent:
if (!draining && !inputDone && !call.isCancelled()) {
    call.request(1);                             // one slot freed, ask for one more
}
```

*Client side:* when a stream holds 1,000 open records, the ATU Proxy pauses reading that partition and resumes it as Acks free slots:

```java
// AtuProxy.run, the poll loop (abridged)
for (ConsumerRecord<byte[], byte[]> record : consumer.poll(pollTimeout)) {
    streamFor(new TopicPartition(record.topic(), record.partition())).submit(record);
}
// A paused partition is only resumed here, so while one is paused poll briefly: waiting the full
// idle timeout would cap a stream at its in-flight cap per timeout (1000 per 100 ms = 10,000/s).
pollTimeout = applyBackpressure() ? PAUSED_POLL : IDLE_POLL;   // 2 ms : 100 ms
```

*Target producer:* a few milliseconds of linger let concurrent records share a batch per partition.

```yaml
# asset-hub-proxy application.yml
assethub:
  max-in-flight: 1000
  kafka:
    producer:
      "[linger.ms]": 5
      "[batch.size]": 65536
      "[compression.type]": lz4
```

| Setting | Effect measured in the load tests |
|---|---|
| Batching on (linger 5 ms, 64 KB) against no batching | direct ingest about 79,000 against 6,600 messages/s on the laptop, **12 times** (two AWS machines: 73,000 against 2,500) |
| `batch.size` 64 KB against 256 KB | indistinguishable: the 69-byte telemetry messages never fill a batch before the linger time ends |
| Linger 5, 20 and 50 ms | drain 183,000, 128,000 and 55,000 messages/s on the laptop (135,000, 121,000 and 58,000 on AWS); direct ingest unchanged at 77,000 to 79,000 |

**Cost:** memory for up to 1,000 records per stream and the linger time as added latency. A longer linger also lowers the rate through the ATU Proxy: each Ack waits for the batch, so one stream moves at most about 1,000 / linger records per second (a plausible cause that fits the measurements, not tested separately).

> **A lesson from the load test.** The first ATU drain run reached only 30,000 messages/s, almost exactly 3 streams times 10,000. A paused partition was only resumed on the next poll-loop iteration, which waited up to 100 ms while every partition was paused: 1,000 records per stream per 100 ms. Polling for 2 ms while any partition is paused took the drain to about 175,000 messages/s. The loss check was clean before and after, so it was a pure throughput bug, and `AtuProxyIT#aFullStreamResumesPromptlyWhenAcksFreeSlots` now guards against it.

### 5.5 Decision 5: retry what can recover, park what cannot ([ADR 0006](adr/0006-atu-proxy-commits-after-ack.md))

```mermaid
flowchart TD
    A["Ack or stream event"] --> B{"What happened?"}
    B -- "Ack OK" --> C["Mark done, reset backoff"]
    B -- "Ack KAFKA_ERROR<br/>stream error<br/>server completed stream" --> D["Restart stream with backoff<br/>100 ms doubling to 30 s,<br/>resend open records in order"]
    B -- "Ack INVALID_REQUEST<br/>or JSON cannot be mapped" --> E["Write original bytes + headers<br/>to atu-data.dlq"]
    E --> F{"Dead-letter write<br/>confirmed?"}
    F -- "yes" --> C
    F -- "no" --> G["Retry after 1 s"]
    G --> E
```

```java
// PartitionStream.handleAck (abridged)
switch (ack.getStatus()) {
    case OK -> { complete(offset); backoff = properties.target().backoffInitial(); }
    case INVALID_REQUEST -> deadLetter(entry, "INVALID_REQUEST: " + ack.getError());
    default -> restart(ackGeneration, "Ack " + ack.getStatus() + " ...");   // KAFKA_ERROR: retry
}
```

Only a record that can never succeed is parked, because skipping anything else would break the no-loss and order guarantees. Unlimited retries mean an outage of the Asset Hub stalls the partitions instead of dropping records; the health endpoint reports DOWN after 2 minutes without progress so that the stall is visible.

## 6. Failure behaviour

```mermaid
sequenceDiagram
    participant S as Source topic
    participant A as ATU Proxy
    participant H as Asset Hub Proxy
    participant T as ingest-events
    A->>S: poll
    S-->>A: records 7, 8, 9
    A->>H: stream: 7, 8, 9 (message ids src/atu-data/0/7 ...)
    H->>T: produce 7, 8, 9 (acks=all)
    T-->>H: confirmed 8, 9
    H-->>A: Ack OK 8, Ack OK 9
    Note over A: 7 still open, commit position stays 7
    H--xA: stream breaks
    A->>H: new stream (after backoff): resend 7, 8, 9 in order
    H->>T: produce 7, 8, 9
    T-->>H: confirmed
    H-->>A: Ack OK 7, 8, 9
    A->>S: commit offset 10
```

| Failure | What happens | Loss | Duplicates |
|---|---|---|---|
| ATU Proxy crashes or is restarted | Restarts at the committed offset; open records are read again | No | Yes, up to the records open at the time |
| Consumer-group rebalance | Revoked partitions are drained for up to 10 s, committed, then handed over | No | Only for records not acked within the drain time |
| gRPC stream breaks or the Asset Hub Proxy restarts | Stream restarts with backoff and resends every open record in order. The server drains its pending Acks on shutdown | No | Yes, for records that were stored but whose Ack was lost |
| Target broker fails or leaves the ISR | Producer retries (idempotent); if it gives up the record gets a `KAFKA_ERROR` Ack and the ATU Proxy resends | No | Possible, as above |
| Asset Hub Proxy unreachable for a long time | Retries every 30 s at most; reading pauses at the in-flight cap; health DOWN after 2 min without progress | No | No |
| Record is not valid JSON or fails validation | Dead-lettered with original bytes and headers, then the offset moves on | No (parked) | No |
| Source cluster unavailable | The consumer keeps trying; nothing is sent | No | No |

**Consequence for consumers of `ingest-events`.** A duplicate can appear after later records of the same asset (for example 5, 6, 5, 6, 7 after a resend). Consumers that need strict de-duplication use the `message-id` header: it is the same for every copy of a record. Consumers that merely upsert by asset and index are not affected.

## 7. Performance

All figures from [load-test-results.md](load-test-results.md): the median of 3 runs at the default settings (linger 5 ms, 64 KB, lz4), on one shared laptop (Kafka with 3 brokers, both proxies and the load client on the same machine) and on two AWS Lightsail machines (source cluster, ATU Proxy and load client on one; Asset Hub Proxy and target cluster on the other).

| Test | One laptop | Two AWS machines |
|---|---|---|
| Asset Hub Proxy alone, telemetry-sized message (69 B Protobuf), 16 streams | Sustainable 78,859 messages/s | Sustainable 73,080 messages/s |
| ATU Proxy drain, 5,000,000 pre-filled records, 3 streams | 183,460 messages/s steady rate, 0 lost | 134,584 messages/s steady rate, 0 lost |
| End-to-end latency, intended send time to record in `ingest-events` | Highest passing rate 150,000 messages/s in 2 of 3 runs (100,000 in the third) | Highest passing rate 100,000 messages/s in all 3 runs |

| Target (msg/s) | Laptop p50 ms | Laptop p99 ms | Laptop result | AWS p50 ms | AWS p99 ms | AWS result |
|---|---|---|---|---|---|---|
| 25,000 | 9.7 | 18.6 | pass | 9.7 | 14.8 | pass |
| 50,000 | 10.0 | 18.0 | pass | 10.1 | 15.6 | pass |
| 100,000 | 10.0 | 18.5 | pass | 11.3 | 17.9 | pass |
| 150,000 | 8.6 | 152.7 | pass in 2 of 3 runs | 8,040 | 12,763 | fail |

Pass means p99 at or below 200 ms, at least 95 % of the target rate produced, and every record delivered. At 150,000 messages/s a queue builds up on the two machines because the pipeline is close to its ceiling. In each of the six default-setting latency runs 13,000,600 records were produced and 13,000,600 distinct records arrived, with none missing.

How the latency is measured matters: the clock starts at the *intended* send time of each record (open-loop pacing), so a stalled pipeline cannot hide its delay (no coordinated omission), and the test reads `ingest-events` back and matches each record by its message id.

**Producer settings.** Seven configurations were run 3 times on both setups (linger 5, 20 and 50 ms, each with 64 KB and 256 KB, and no batching). The linger time sets the rate through the ATU Proxy: end to end 150,000, 100,000 and 50,000 messages/s on the laptop (100,000, 100,000 and 50,000 on AWS). The batch size makes no difference, and direct ingest stays at 77,000 to 79,000 messages/s on the laptop and 71,000 to 75,000 on AWS in every batching configuration. No batching reaches only 6,600 messages/s (laptop) and 2,500 (AWS) on direct ingest. The full matrix is in [load-test-results.md](load-test-results.md).

Caveats: the laptop ran with constant background load from security software, so its absolute figures are noisier than AWS; the direct-ingest figure is a property of that test setup (a second load client lifted its ceiling by only 13 %), not the capacity of the Asset Hub Proxy, and the drain test, which does not use the load client, is higher for a reason that is not resolved; all topics had 3 partitions, which caps the ATU Proxy at 3 streams; the 8-vCPU source machine and 4-vCPU target machine are one hardware combination.

## 8. Operations

**Configuration** (defaults in `application.yml` of each module):

| Setting | Default | Meaning |
|---|---|---|
| `atu.source.group-id` | | Consumer group; run several instances with the same id to share partitions |
| `atu.source.consumer.*` | | Pass-through map for the source consumer (security, fetch sizes) |
| `atu.target.max-in-flight` | 1000 | Open records per stream before the partition is paused |
| `atu.target.backoff-initial` / `backoff-max` | 100 ms / 30 s | Stream restart backoff |
| `atu.commit-interval` | 1 s | How often offsets are committed |
| `atu.drain-timeout` | 10 s | Wait for Acks on rebalance and shutdown |
| `atu.stall-threshold` | 2 min | Health DOWN after this long without progress |
| `assethub.max-in-flight` | 1000 | Server-side window per stream |
| `assethub.kafka.serialization` | `schema-registry` | `plain` writes bare Protobuf without Schema Registry |
| `assethub.kafka.producer.*` | linger 5 ms, batch 64 KB, lz4 | Tunable producer settings; `acks=all` and idempotence are fixed |

**Observability.** Actuator and Prometheus: ATU Proxy on port 8082 (`atu_forwarded_total`, `atu_deadlettered_total`, `atu_inflight`, `atu_ack_latency_seconds`, `atu_stream_restarts_total`, plus the Kafka consumer metrics); Asset Hub Proxy on port 8080 (`ingest.messages.received`, `ingest.acks` by status, `ingest.inflight`, `ingest.ack.latency`, plus the Kafka producer metrics such as batch size and compression rate). Alert on: health DOWN, rising `atu_stream_restarts_total`, any growth of `atu-data.dlq`, and consumer lag on `atu-data`.

**Topics** (created through Jikkou, see `infra/`): `atu-data` and `ingest-events` with 3 partitions, replication factor 3, `min.insync.replicas=2`, 2 hours retention; `atu-data.dlq` with 1 partition and 7 days retention.

**Scaling.** Vertical first: the drain test showed the bridge is limited by CPU, not by data volume (about 6 MB/s of values at the sustainable rate). Horizontal: more ATU Proxy instances in the same consumer group, at most one per source partition; to go beyond that, add source partitions. The Asset Hub Proxy is a single instance today.

## 9. Testing

| Level | What | Where |
|---|---|---|
| Unit | JSON mapping, offset watermark, topic routing | `atu-proxy`, `asset-hub-proxy` |
| Integration (Testcontainers Kafka) | Happy path; no commit before the Ack; invalid JSON and `INVALID_REQUEST` to the dead-letter topic; `KAFKA_ERROR` resend; broken stream resends in order; proxy down then catch-up; a full stream resumes promptly | `AtuProxyIT` (8 tests) |
| Integration | Per-message Ack after Kafka, Kafka failure, graceful shutdown, broker outage, plain serialization | `AssetHubProxyIT`, `KafkaFailureIT`, `GracefulShutdownIT`, `BrokerOutageIT`, `PlainSerializationIT` |
| Load | Closed-loop ceiling, open-loop sustainable rate, ATU drain (`atu-drain`), end-to-end latency (`atu-latency`), each with a loss check by message id | `asset-hub-proxy-loadtest` |

## 10. Risks and open points

| Risk or open point | Impact | Mitigation or next step |
|---|---|---|
| At-least-once, not exactly-once | Duplicates after crashes and stream resets | Consumers de-duplicate on `message-id`; exactly-once is out of scope |
| One Asset Hub Proxy instance | Single point of failure for the write path; the ATU Proxy retries, so an outage delays but does not lose data | A load-balanced Asset Hub Proxy is out of scope for now; the stream restart logic already tolerates reconnects |
| No TLS or authentication on gRPC or Kafka | Not production-ready outside a trusted network | Out of scope; the Kafka consumer and producer settings are pass-through maps |
| JSON schema evolution on the source | An unknown or changed field can send records to the dead-letter topic | The mapper ignores unknown fields and requires `assetUuid`, `idx`, `value`, `timestamp`; schema evolution is out of scope |
| Performance measured on a laptop and on two machines in one availability zone | The absolute figures will move on production hardware and network | Repeat the drain, latency and ingest tests on a production-like setup |
| Unlimited retries | A long target outage stalls the source partitions | Health DOWN after 2 minutes; retention on the Source topic (2 h in the test setup) must exceed the longest outage you want to survive |

## 11. Decision log

| # | Decision | Guarantee | Trade-off | ADR |
|---|---|---|---|---|
| 1 | Ack only after Kafka confirms (`acks=all`, idempotent, RF 3, min ISR 2) | An Ack means durable on the target | One round trip per record, hidden by decision 4 | [0001](adr/0001-per-message-ack-after-kafka-confirms.md) |
| 2 | Commit the source offset only after the Ack, message id from source coordinates | No loss on crash; duplicates detectable | At-least-once | [0004](adr/0004-at-least-once-with-client-message-id.md), [0006](adr/0006-atu-proxy-commits-after-ack.md) |
| 3 | One stream per source partition; key stays `asset_uuid` | Order per partition and per asset | Parallelism capped at the partition count | [0007](adr/0007-one-stream-per-source-partition.md), [0003](adr/0003-topic-and-key-from-service-config.md) |
| 4 | In-flight cap with manual flow control, plus Kafka batching | 12 times the throughput of unbatched sends; back-pressure | Memory per stream, a few ms linger | [0005](adr/0005-grpc-manual-flow-control-for-backpressure.md) |
| 5 | Retry recoverable failures forever, dead-letter the unrecoverable | Nothing dropped, bad data cannot block | Outages stall partitions; someone watches the dead-letter topic | [0006](adr/0006-atu-proxy-commits-after-ack.md) |

Further reading: [ATU Proxy design](atu-proxy-design.md), [Asset Hub Proxy design](grpc-to-kafka-design.md), [flow diagrams](grpc-kafka-flow.md), [glossary](../GLOSSARY.md).
