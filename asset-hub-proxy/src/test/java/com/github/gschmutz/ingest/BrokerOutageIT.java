package com.github.gschmutz.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.github.gschmutz.ingest.proto.IngestAck;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.ConfluentKafkaContainer;

/**
 * The broker becomes unreachable while the stream is open (a paused container, which keeps its address and data,
 * unlike a restart that would remap the test ports). Nothing may be acked while Kafka cannot confirm, and once
 * the broker is back every message is acked exactly once and stored exactly once (ADR 0001, idempotent producer).
 * It has its own Kafka and Schema Registry so the shared ones stay untouched.
 */
@SpringBootTest(properties = {
        "assethub.kafka.producer.\"[request.timeout.ms]\"=10000",
        "assethub.kafka.producer.\"[delivery.timeout.ms]\"=90000"})
class BrokerOutageIT {

    private static final int PORT = TestInfra.freePort();
    private static final Network NETWORK = Network.newNetwork();
    private static final ConfluentKafkaContainer KAFKA = new ConfluentKafkaContainer("confluentinc/cp-kafka:8.4.1")
            .withNetwork(NETWORK).withNetworkAliases("kafka");
    private static final GenericContainer<?> SCHEMA_REGISTRY = new GenericContainer<>(
            "confluentinc/cp-schema-registry:8.4.1")
            .withNetwork(NETWORK).withNetworkAliases("schema-registry").withExposedPorts(8081)
            .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
            .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
            .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "kafka:9093")
            .waitingFor(Wait.forHttp("/subjects").forStatusCode(200).withStartupTimeout(Duration.ofMinutes(2)));
    private static ManagedChannel channel;

    static {
        KAFKA.start();
        SCHEMA_REGISTRY.start();
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.grpc.server.port", () -> PORT);
        registry.add("assethub.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("assethub.kafka.schema-registry-url",
                () -> "http://" + SCHEMA_REGISTRY.getHost() + ":" + SCHEMA_REGISTRY.getMappedPort(8081));
    }

    @BeforeAll
    static void connect() {
        channel = ManagedChannelBuilder.forAddress("localhost", PORT).usePlaintext().build();
    }

    @AfterAll
    static void disconnect() throws InterruptedException {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        SCHEMA_REGISTRY.stop();
        KAFKA.stop();
        NETWORK.close();
    }

    @Test
    void nothingIsAckedWhileKafkaIsUnreachableAndEverythingIsStoredOnceAfterwards() throws Exception {
        var stream = new TestStream(channel);
        Set<String> ids = new HashSet<>();
        // Warm up: topic created, schema registered, metadata cached.
        for (int i = 0; i < 20; i++) {
            ids.add(send(stream, i));
        }
        assertThat(stream.await(20)).extracting(IngestAck::getStatus).containsOnly(IngestAck.Status.OK);

        var docker = KAFKA.getDockerClient();
        docker.pauseContainerCmd(KAFKA.getContainerId()).exec();
        try {
            for (int i = 20; i < 120; i++) {
                ids.add(send(stream, i));
            }
            Thread.sleep(4000);
            assertThat(stream.acks).as("no Ack may be sent while Kafka cannot confirm").isEmpty();
            assertThat(stream.closed).isNotDone();
        } finally {
            docker.unpauseContainerCmd(KAFKA.getContainerId()).exec();
        }

        List<IngestAck> acks = stream.await(100);
        assertThat(acks).extracting(IngestAck::getStatus).containsOnly(IngestAck.Status.OK);

        // The stream is still usable and the stored data has no gaps and no duplicates.
        ids.add(send(stream, 120));
        assertThat(stream.await(1)).extracting(IngestAck::getStatus).containsOnly(IngestAck.Status.OK);
        stream.halfClose();
        stream.closed.get(10, TimeUnit.SECONDS);

        var counts = KafkaAssertions.recordCountsByMessageId(KAFKA.getBootstrapServers(), "ingest-events");
        assertThat(counts.keySet()).containsExactlyInAnyOrderElementsOf(ids);
        assertThat(counts.values()).containsOnly(1);
    }

    private static String send(TestStream stream, int i) {
        String id = UUID.randomUUID().toString();
        stream.send(id, TestStream.asset(i % 10), "payload " + i);
        return id;
    }
}
