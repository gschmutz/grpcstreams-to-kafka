# At-least-once delivery; duplicates are tolerated and identified by a client message id

Every message carries a client-generated message id that is forwarded as a Kafka header. The service does not deduplicate, so it stays stateless and scales horizontally, and consumers deduplicate by message id. The idempotent producer only removes duplicates from its own internal retries, not from clients resending after a lost Ack.

## Considered Options

- **Service-side dedup by (client id, sequence)**: needs state shared across instances and is still not exactly-once.
- **Ignore duplicates**: gives consumers no way to detect them.

## Consequences

The at-least-once contract, including possible duplicates, must be documented for every consumer.
