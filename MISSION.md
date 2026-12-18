# Mission: gRPC streaming, to build and own the Ingest Service

## Why
Build and maintain the Ingest Service in this repo: a Java gRPC bidirectional stream that produces to Kafka with per-message Acks, at-least-once delivery and high throughput. To make good design calls (Acks, backpressure, shutdown, retries) the learner needs to know how gRPC streams actually behave, not just the API.

## Success looks like
- Explain, from memory, what happens on the wire and in the server when a client streams messages and receives Acks.
- Read `ingest.proto` and the ADRs (0001, 0005) and say why each stream-related decision was made.
- Implement and debug manual flow control (`disableAutoInboundFlowControl`, `isReady`, `request(n)`) in the service.
- Write a client that tracks in-flight messages and resends un-acked ones after a stream failure.

## Constraints
- Short lessons; Java / Spring gRPC context (grpc-java under the hood).
- Mission inferred from the repo (`docs/grpc-to-kafka-design.md`); not yet confirmed by the learner.

## Out of scope
- Security (TLS, client auth): deferred in the design (Q13).
- Non-Java gRPC stacks, gRPC-Web, service meshes.
