# How gRPC streaming and Kafka batching work together

High-level view of one Ingest stream. Details: [ADR 0001](adr/0001-per-message-ack-after-kafka-confirms.md) (Ack only after Kafka confirms), [ADR 0005](adr/0005-grpc-manual-flow-control-for-backpressure.md) (flow control), and the producer settings in [load-test-results.md](load-test-results.md).

![Sequence diagram](grpc-kafka-flow.png)

Source of the image (Mermaid; re-render with `npx @mermaid-js/mermaid-cli -i flow.mmd -o grpc-kafka-flow.png -s 2 -b white`):

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant S as Ingest Service
    participant P as Kafka producer
    participant B as Broker

    C->>S: open Ingest stream (bidirectional)
    S-->>C: request(n): up to 1000 un-acked per stream

    loop many messages, without waiting for Acks
        C->>S: IngestRequest (message_id, DataItem)
        S->>S: route (topic, key = asset_uuid), serialize Protobuf
        S->>P: send(record) and return immediately
        P->>P: append to the batch of the record's partition
    end

    Note over P: A batch is sent at batch.size (64 KB) or after linger.ms (5 ms).<br/>One batch per partition, many records per request
    P->>P: compress the whole batch (lz4)
    P->>B: produce request (acks=all, idempotent)
    B->>B: write and replicate (min ISR 2)
    B-->>P: batch acknowledged (partition, base offset)

    loop for every record of the batch
        P-->>S: callback(partition, offset)
        S-->>C: IngestAck (message_id, OK, partition, offset)
        S->>S: free one slot, request(1) more
    end

    Note over C,S: If Kafka fails the batch, each callback carries the error.<br/>The client gets KAFKA_ERROR Acks and resends with the same message_id.
```

Reading the diagram:

- **Streaming makes batching possible.** The client keeps sending while earlier messages are still in flight, so the producer always has records to put into the same batch. One request/response per message would leave each batch with a single record (the no-batching result: about 12 times lower throughput).
- **The Ack is the guarantee.** It leaves the service only from the producer callback, after the broker has stored the batch on the in-sync replicas. A client that has an OK Ack knows the message is safe.
- **Flow control closes the loop.** The service asks the client for more messages only as Acks go out (1000 in flight per stream), so a slow Kafka slows the client down and memory stays bounded.
- **Latency cost.** A message may wait up to `linger.ms` for its batch to fill, which is why p50 is 4 to 5 ms with batching and 0.5 to 0.8 ms without.
