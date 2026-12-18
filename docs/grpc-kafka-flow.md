# How gRPC streaming and Kafka batching work together

High-level view of one Ingest stream. Details: [ADR 0001](adr/0001-per-message-ack-after-kafka-confirms.md) (Ack only after Kafka confirms), [ADR 0005](adr/0005-grpc-manual-flow-control-for-backpressure.md) (flow control), and the producer settings in [load-test-results.md](load-test-results.md).

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (ATU / Load client)
    participant S as Ingest Service (gRPC handler)
    participant P as Kafka producer (shared)
    participant B as Broker (partition leader + replicas)

    C->>S: open Ingest stream (bidirectional)
    S-->>C: request(n): allow up to 1000 un-acked messages per stream

    loop many messages, without waiting for Acks
        C->>S: IngestRequest (message_id, DataItem)
        S->>S: route (topic from config, key = asset_uuid), serialize Protobuf (schema id from cache)
        S->>P: send(record) and return immediately
        P->>P: append to the batch of the record's partition
    end

    Note over P: A batch is sent when it reaches batch.size (64 KB) or linger.ms (5 ms) has passed,<br/>one batch per partition, many records per request
    P->>P: compress the whole batch (lz4)
    P->>B: produce request (batch, acks=all, idempotent)
    B->>B: write to the log, replicate to the in-sync replicas (min.insync.replicas=2)
    B-->>P: batch acknowledged (partition, base offset)

    loop for every record of the batch
        P-->>S: callback(partition, offset)
        S-->>C: IngestAck (message_id, OK, partition, offset)
        S->>S: free one in-flight slot and request(1) more from the client
    end

    Note over C,S: If Kafka fails the batch, the callback carries the error and the client gets<br/>an Ack with status KAFKA_ERROR for each of its messages. It resends with the same message_id (at-least-once).
```

Reading the diagram:

- **Streaming makes batching possible.** The client keeps sending while earlier messages are still in flight, so the producer always has records to put into the same batch. One request/response per message would leave each batch with a single record (the no-batching result: about 12 times lower throughput).
- **The Ack is the guarantee.** It leaves the service only from the producer callback, after the broker has stored the batch on the in-sync replicas. A client that has an OK Ack knows the message is safe.
- **Flow control closes the loop.** The service asks the client for more messages only as Acks go out (1000 in flight per stream), so a slow Kafka slows the client down and memory stays bounded.
- **Latency cost.** A message may wait up to `linger.ms` for its batch to fill, which is why p50 is 4 to 5 ms with batching and 0.5 to 0.8 ms without.
