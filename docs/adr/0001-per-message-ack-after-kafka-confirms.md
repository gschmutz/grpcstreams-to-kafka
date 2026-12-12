# Per-message Acks over a bidirectional stream, sent only after Kafka confirms

The Ingest Service uses a bidirectional gRPC stream and sends an Ack for each message from the Kafka producer's send callback, with `acks=all` and idempotence on. Nothing is acked before Kafka has durably accepted it, so a client can resend exactly the messages that were never acked and no message is lost.

## Considered Options

- **Client streaming with one summary at close**: no feedback until the stream ends, so a crash leaves the client not knowing what was lost.
- **Unary RPC per message**: correct, but throughput is bounded by round trips.
- **Cumulative watermark Acks**: fewer frames, but Kafka callbacks complete out of order across partitions, so it needs contiguous-sequence tracking that is easy to get subtly wrong.
- **Ack on receipt**: breaks the no-loss guarantee.

## Consequences

Clients must track in-flight messages and handle redelivery and error Acks. Acks can be batched later without changing the contract.
