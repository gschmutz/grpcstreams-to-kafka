# Backpressure through gRPC manual flow control with a per-stream in-flight limit

The service requests the next message from a stream only while that stream's un-acked count is under a limit. The bound is enforced by the service, not trusted from the client, and no extra windowing protocol is needed.

## Considered Options

- **Application-level window (reject or close beyond N)**: needs its own protocol and relies on client behaviour.
- **Unbounded internal queue**: risks memory exhaustion and loss of buffered messages on a crash.

## Consequences

The chosen Spring gRPC integration must expose the raw grpc-java server call observer so `request(n)` can be used. Clients that ignore flow-control readiness can block.
