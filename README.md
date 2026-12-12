# grpcstreams-to-kafka

Ingest Service: clients stream Protobuf messages over a bidirectional gRPC stream; each message is produced to Kafka
(schema-aware via Confluent Schema Registry) and acknowledged on the stream only after Kafka confirmed it.
See [docs/grpc-to-kafka-design.md](docs/grpc-to-kafka-design.md) and [docs/adr/](docs/adr/).

## Modules

- `ingest-proto`: the contract (Protobuf messages and generated gRPC stubs), shared by the service and its clients.
- `ingest-service`: the Spring Boot Ingest Service and its tests.
- `ingest-loadtest`: the Load client, a plain Java gRPC client (no Spring) built as a runnable jar.

## Run

```sh
# Kafka (3 brokers), Schema Registry, Kafka UI (http://localhost:28179), topics via Jikkou
cd infra && export DATAPLATFORM_HOME=$(pwd) && docker compose up -d && cd ..

# Java 21 required
mvn package
java -jar ingest-service/target/ingest-service-0.1.0-SNAPSHOT.jar        # gRPC on :9090, actuator on :8080
```

Tests: `mvn test` runs the unit tests; `mvn verify` also runs the integration tests (`*IT`) against Testcontainers
Kafka and Schema Registry (Docker required).

Smoke test against a running service: `java -jar ingest-loadtest/target/ingest-loadtest-0.1.0-SNAPSHOT.jar [host:port] [count]`.

## Adding a message type

1. Add the message to `ingest-proto/src/main/proto/ingest/events.proto` (mark the Kafka key field with `[(ingest.kafka_key) = true]`)
   and to the `payload` oneof in `ingest.proto`.
2. Map its full name to a topic in `ingest.topics` (`ingest-service/src/main/resources/application.yml`).
3. Add the topic to `infra/scripts/jikkou/topics-spec.yml`.
