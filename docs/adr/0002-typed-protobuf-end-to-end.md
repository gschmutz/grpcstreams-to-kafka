# Typed Protobuf messages end to end, no generic envelope

The gRPC API carries typed Protobuf messages, and the service serializes them with Confluent's Protobuf serializer against the same Protobuf schema in Schema Registry. The gRPC contract and the registered schema cannot drift, and bad payloads are rejected at the edge instead of reaching Kafka.

## Considered Options

- **Generic envelope with client-serialized bytes**: the service becomes schema-blind and forwards whatever it is given.
- **Protobuf in, Avro out**: needs conversion code and invites drift between the two schemas.

## Consequences

The service is coupled to its compiled message types, so a new message type needs a release. A DynamicMessage-based design could lift this later.
