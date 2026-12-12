package com.github.gschmutz.ingest;

import java.io.IOException;
import java.net.ServerSocket;
import java.time.Duration;

import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.ConfluentKafkaContainer;

/** Kafka and Schema Registry shared by all integration tests of the build (started once per JVM). */
final class TestInfra {

    private static final String VERSION = "8.4.1";

    static final Network NETWORK = Network.newNetwork();

    static final ConfluentKafkaContainer KAFKA = new ConfluentKafkaContainer("confluentinc/cp-kafka:" + VERSION)
            .withNetwork(NETWORK)
            .withNetworkAliases("kafka");

    static final GenericContainer<?> SCHEMA_REGISTRY = new GenericContainer<>(
            "confluentinc/cp-schema-registry:" + VERSION)
            .withNetwork(NETWORK)
            .withNetworkAliases("schema-registry")
            .withExposedPorts(8081)
            .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
            .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
            .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "kafka:9093")
            .waitingFor(Wait.forHttp("/subjects").forStatusCode(200).withStartupTimeout(Duration.ofMinutes(2)));

    static {
        KAFKA.start();
        SCHEMA_REGISTRY.start();
    }

    private TestInfra() {
    }

    static String bootstrapServers() {
        return KAFKA.getBootstrapServers();
    }

    static String schemaRegistryUrl() {
        return "http://" + SCHEMA_REGISTRY.getHost() + ":" + SCHEMA_REGISTRY.getMappedPort(8081);
    }

    static int freePort() {
        try (var socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
