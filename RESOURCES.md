# gRPC Streaming Resources

## Knowledge

- [gRPC docs: Core concepts, architecture and lifecycle](https://grpc.io/docs/what-is-grpc/core-concepts/)
  Official definition of the four RPC types, call lifecycle, deadlines, cancellation, metadata. Use for: what a stream is, ordering guarantees, termination semantics.
- [gRPC docs: Flow Control](https://grpc.io/docs/guides/flow-control/)
  Official explanation of how writes block when the receiver is slow, and the deadlock warning. Use for: backpressure (ADR 0005).
- [gRPC over HTTP/2 (protocol spec)](https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-HTTP2.md)
  Normative wire format: HEADERS, length-prefixed messages in DATA frames, trailers carrying grpc-status. Use for: what is physically sent.
- [grpc-java ManualFlowControlServer example](https://github.com/grpc/grpc-java/blob/master/examples/src/main/java/io/grpc/examples/manualflowcontrol/ManualFlowControlServer.java)
  Reference implementation of `disableAutoRequest`, `setOnReadyHandler`, `request(1)`. Use for: implementing ADR 0005.
- [Apache Kafka ProducerConfig source (batch.size, linger.ms docs)](https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java)
  Authoritative text of every producer setting. Use for: tuning `linger.ms`, `batch.size`, `compression.type` in `application.yml`.
- [grpc-java ServerCallStreamObserver source](https://github.com/grpc/grpc-java/blob/master/stub/src/main/java/io/grpc/stub/ServerCallStreamObserver.java)
  Javadoc for `request(n)` (thread-safe) and manual flow control (must be set before returning the observer). Use for: reading `AssetHubProxyGrpcService.ingest()`.
- [RFC 9113: HTTP/2, section 5.2 Flow Control](https://www.rfc-editor.org/rfc/rfc9113.html#name-flow-control)
  Normative definition of credit-based WINDOW_UPDATE flow control (initial window 65,535 octets). Use for: what happens below gRPC.
- [grpc-java ManualFlowControlClient example](https://github.com/grpc/grpc-java/blob/master/examples/src/main/java/io/grpc/examples/manualflowcontrol/ManualFlowControlClient.java)
  Sender-side pattern: `setOnReadyHandler` + `while (isReady())`. Use for: writing a client that honours backpressure.
- [grpc-java CallStreamObserver source](https://github.com/grpc/grpc-java/blob/master/stub/src/main/java/io/grpc/stub/CallStreamObserver.java)
  Javadoc of `isReady()`: a suggestion; ignoring it may cause excessive buffering. Use for: sender-side semantics.
- [Spring gRPC reference](https://docs.spring.io/spring-grpc/reference/)
  Not yet read in depth. Use for: how the starter exposes the grpc-java service base class (design Q10 risk).

## Wisdom (Communities)

- [grpc-java GitHub issues/discussions](https://github.com/grpc/grpc-java/issues)
  Maintainers answer flow-control and threading questions. Use for: edge cases in manual flow control.
- [grpc.io community page](https://grpc.io/community/)
  Mailing list and channels. Use for: general questions.

## Gaps
- A trusted deep-dive on at-least-once client resend patterns over gRPC streams.
- Spring gRPC page on raw `ServerCallStreamObserver` access still to be verified.
