# grpcstreams-to-kafka

Ingest Service: clients stream Protobuf messages over a bidirectional gRPC stream; each message is produced to Kafka
(schema-aware via Confluent Schema Registry) and acknowledged on the stream only after Kafka confirmed it.
See [docs/grpc-to-kafka-design.md](docs/grpc-to-kafka-design.md) and [docs/adr/](docs/adr/).

## Modules

- `asset-hub-proxy-proto`: the contract (Protobuf messages and generated gRPC stubs), shared by the service and its clients.
- `asset-hub-proxy`: the Spring Boot Ingest Service and its tests.
- `atu-proxy`: the ATU Proxy, a Spring Boot client that reads the Source topic (JSON) and forwards it to the Asset Hub Proxy over gRPC streams (see [docs/atu-proxy-design.md](docs/atu-proxy-design.md)).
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
they mean are in [docs/archive/load-test-results-2026-12.md](docs/archive/load-test-results-2026-12.md).

Results depend on the machine: the service, the client and the 3-broker stack share one laptop here, so compare runs
with each other, not with a production capacity.

## ATU Proxy

Reads the Source topic `atu-data` (JSON, key `assetUuid`) and forwards each record to the Asset Hub Proxy; records that can never succeed go to `atu-data.dlq`. Both topics are created by Jikkou (`infra/scripts/jikkou/topics-spec.yml`).

```bash
java -jar asset-hub-proxy/target/asset-hub-proxy-0.1.0-SNAPSHOT.jar      # the Asset Hub Proxy first
java -jar atu-proxy/target/atu-proxy-0.1.0-SNAPSHOT.jar                  # actuator on :8082
```

Try it (the key is the asset UUID; `value` may be a number or a string):

```bash
docker exec -i kafka-1 kafka-console-producer --bootstrap-server kafka-1:19092 --topic atu-data \
  --property parse.key=true --property 'key.separator=|' <<'EOF'
a1c3e602-ef3a-41a9-bf74-d5ffdf054ee4|{"assetUuid":"a1c3e602-ef3a-41a9-bf74-d5ffdf054ee4","idx":260,"value":32.767,"timestamp":1794565707019,"quality":1,"state":1}
EOF
```

Settings are under `atu.*` in `atu-proxy/src/main/resources/application.yml`: `atu.source.*` (source cluster, topic, consumer group, a pass-through `consumer` map), `atu.target.*` (Asset Hub Proxy address, in-flight cap per stream, backoff), `atu.dead-letter.*`. Run several instances with the same `atu.source.group-id` to share the partitions (at most one instance per partition). Metrics: `atu_forwarded_total`, `atu_deadlettered_total`, `atu_inflight`, `atu_ack_latency_seconds`, `atu_stream_restarts_total` and the Kafka consumer metrics.

### Drain test of the ATU Proxy

```bash
java -jar asset-hub-proxy-loadtest/target/asset-hub-proxy-loadtest-0.1.0-SNAPSHOT.jar atu-drain \
  --messages 5000000 --atu-proxy-jar atu-proxy/target/atu-proxy-0.1.0-SNAPSHOT.jar
```

With the Asset Hub Proxy running, this pre-fills `atu-data`, starts the ATU Proxy on a fresh consumer group, reports how fast it drains the backlog, and checks that every record reached `ingest-events`. Without `--atu-proxy-jar` it asks you to start the ATU Proxy yourself with the printed group id. Results: [docs/archive/load-test-results-2026-12.md](docs/archive/load-test-results-2026-12.md).

### End-to-end latency test of the ATU Proxy

```bash
java -jar asset-hub-proxy-loadtest/target/asset-hub-proxy-loadtest-0.1.0-SNAPSHOT.jar atu-latency \
  --atu-proxy-jar atu-proxy/target/atu-proxy-0.1.0-SNAPSHOT.jar --rates 25000,50000,100000,150000
```

With the Asset Hub Proxy running, each stage writes JSON to `atu-data` at a fixed rate (warm-up 10 s, measured 30 s, cool-down 5 s by default) and reads `ingest-events` back. The latency runs from the intended send time of a record to its arrival in `ingest-events`, and a stage passes with p99 at or below `--p99-limit-ms` (default 200), at least 95 % of the target rate produced, and every record delivered. The run ends with a loss check by message id.

### Across two machines

`atu-drain` and `atu-latency` take `--target-bootstrap-servers` (the Asset Hub cluster, defaults to `--bootstrap-servers`) and `--atu-proxy-target` (the Asset Hub Proxy as host:port), so the source cluster and the target cluster can be different. [infra/cloud/](infra/cloud/README.md) provisions two AWS Lightsail instances and runs the tests across them.

## Serialization: with or without Schema Registry

`assethub.kafka.serialization` selects how the Protobuf message becomes the Kafka record value:

| Value | Record value | Needs Schema Registry |
|---|---|---|
| `schema-registry` (default) | Confluent wire format (6 bytes of magic byte, schema id and message index, then the Protobuf bytes); the schema is registered and compatibility-checked | yes |
| `plain` | the bare Protobuf bytes | no |

```bash
java -jar asset-hub-proxy/target/asset-hub-proxy-0.1.0-SNAPSHOT.jar --assethub.kafka.serialization=plain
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
2. Map its full name to a topic in `assethub.topics` (`asset-hub-proxy/src/main/resources/application.yml`).
3. Add the topic to `infra/scripts/jikkou/topics-spec.yml`.
