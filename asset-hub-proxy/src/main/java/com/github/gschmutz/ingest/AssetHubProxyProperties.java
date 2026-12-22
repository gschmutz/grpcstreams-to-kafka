package com.github.gschmutz.ingest;

import java.time.Duration;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

@ConfigurationProperties("assethub")
public record AssetHubProxyProperties(
        /** Per-stream bound on un-acked messages (ADR 0005). */
        @DefaultValue("1000") int maxInFlight,
        /** How long a graceful shutdown waits for pending Acks. */
        @DefaultValue("15s") Duration drainTimeout,
        /** Protobuf message full name to Kafka topic (ADR 0003). */
        Map<String, String> topics,
        Kafka kafka) {

    public AssetHubProxyProperties {
        topics = topics == null ? Map.of() : Map.copyOf(topics);
    }

    public record Kafka(
            @DefaultValue("localhost:9092") String bootstrapServers,
            @DefaultValue("http://localhost:8081") String schemaRegistryUrl,
            /** {@code schema-registry} (Confluent wire format, the default) or {@code plain} (bare Protobuf bytes). */
            @DefaultValue("schema-registry") String serialization,
            /** Tunable producer settings (batching, compression). Durability settings are forced. */
            Map<String, String> producer) {

        public Kafka {
            producer = producer == null ? Map.of() : Map.copyOf(producer);
        }
    }
}
