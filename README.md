# grpcstreams-to-kafka

Ingest Service: clients stream Protobuf messages over a bidirectional gRPC stream; each message is produced to Kafka
(schema-aware via Confluent Schema Registry) and acknowledged on the stream only after Kafka confirmed it.
See [docs/grpc-to-kafka-design.md](docs/grpc-to-kafka-design.md) and [docs/adr/](docs/adr/).

## Modules

- `asset-hub-proxy-proto`: the contract (Protobuf messages and generated gRPC stubs), shared by the service and its clients.
- `asset-hub-proxy`: the Spring Boot Ingest Service and its tests.
- `asset-hub-proxy-loadtest`: the Load client, a plain Java gRPC client (no Spring) built as a runnable jar.

## Run

```sh
# Kafka (3 brokers), Schema Registry, Kafka UI (http://localhost:28179), topics via Jikkou
cd infra && export DATAPLATFORM_HOME=$(pwd) && docker compose up -d && cd ..

# Java 21 required
mvn package
java -jar asset-hub-proxy/target/asset-hub-proxy-0.1.0-SNAPSHOT.jar        # gRPC on :9090, actuator on :8080
```

Tests: `mvn test` runs the unit tests; `mvn verify` also runs the integration tests (`*IT`) against Testcontainers
Kafka and Schema Registry (Docker required).

## Load test

Needs the stack and the service running. The Load client finds the ceiling with one closed-loop stage, then runs
open-loop stages at fixed rates and reports the sustainable rate (every message acked OK, p99 Ack latency within
`--p99-limit-ms`). With `--bootstrap-servers` it reads the topic back and checks that every OK-acked message id is
stored exactly once. One JSON file per run goes to `loadtest-results/` (git-ignored).

```sh
mvn package -DskipTests
java -jar asset-hub-proxy-loadtest/target/asset-hub-proxy-loadtest-0.1.0-SNAPSHOT.jar \
  --streams 16 --payload-bytes 1024 --bootstrap-servers localhost:9092
# quick run:   --warmup 2s --measure 5s --ceiling-measure 5s
# fixed rates: --rates 20000,40000,80000        all options: --help
```

After the ramp the client bisects between the highest passing and the lowest failing rate (`--refine-steps`, default 3).
The payload is random text per key; `--compressible-payload` repeats one character instead. Notable results and what
they mean are in [docs/load-test-results.md](docs/load-test-results.md).

Results depend on the machine: the service, the client and the 3-broker stack share one laptop here, so compare runs
with each other, not with a production capacity.

## Serialization: with or without Schema Registry

`ingest.kafka.serialization` selects how the Protobuf message becomes the Kafka record value:

| Value | Record value | Needs Schema Registry |
|---|---|---|
| `schema-registry` (default) | Confluent wire format (6 bytes of magic byte, schema id and message index, then the Protobuf bytes); the schema is registered and compatibility-checked | yes |
| `plain` | the bare Protobuf bytes | no |

```bash
java -jar asset-hub-proxy/target/asset-hub-proxy-0.1.0-SNAPSHOT.jar --ingest.kafka.serialization=plain
```

`plain` gives smaller records and removes the registry dependency, but consumers must know the schema out of band and nothing checks schema compatibility. Everything else (Acks, batching, durability, metrics) is identical. The two publishers are `SchemaRegistryKafkaPublisher` and `PlainProtobufKafkaPublisher`, both built on `AbstractKafkaPublisher`.

## Producer metrics

The Kafka producer's metrics are bound to Micrometer and exposed on the actuator port, for example the real batch sizes behind a load test:

```bash
curl -s localhost:8080/actuator/prometheus | grep -E 'kafka_producer_(batch_size_avg|records_per_request_avg|compression_rate_avg)'
```

## Adding a message type

1. Add the message to a new `.proto` file in `asset-hub-proxy-proto/src/main/proto/ingest/`, imported by `ingest.proto` (mark the Kafka key field with `[(ingest.kafka_key) = true]`)
   and to the `payload` oneof in `ingest.proto`.
2. Map its full name to a topic in `ingest.topics` (`asset-hub-proxy/src/main/resources/application.yml`).
3. Add the topic to `infra/scripts/jikkou/topics-spec.yml`.
