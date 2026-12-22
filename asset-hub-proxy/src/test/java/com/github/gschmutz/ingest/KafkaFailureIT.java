package com.github.gschmutz.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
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

/** A message Kafka cannot store gets an error Ack; it does not kill the stream or the messages around it (Q6). */
@SpringBootTest(properties = "assethub.kafka.producer.\"[max.request.size]\"=5000")
class KafkaFailureIT {

    private static final int PORT = TestInfra.freePort();
    private static ManagedChannel channel;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.grpc.server.port", () -> PORT);
        registry.add("assethub.kafka.bootstrap-servers", TestInfra::bootstrapServers);
        registry.add("assethub.kafka.schema-registry-url", TestInfra::schemaRegistryUrl);
    }

    @BeforeAll
    static void connect() {
        channel = ManagedChannelBuilder.forAddress("localhost", PORT).usePlaintext().build();
    }

    @AfterAll
    static void disconnect() throws InterruptedException {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    @Test
    void oversizedMessageGetsKafkaErrorAckAndNeighboursAreStillStored() throws Exception {
        var stream = new TestStream(channel);
        String before = "before-" + UUID.randomUUID();
        String tooBig = "too-big-" + UUID.randomUUID();
        String after = "after-" + UUID.randomUUID();

        stream.send(before, TestStream.asset(1), "small");
        stream.send(tooBig, TestStream.asset(1), "x".repeat(20_000));
        stream.send(after, TestStream.asset(1), "small");

        List<IngestAck> acks = stream.await(3);
        assertThat(acks).filteredOn(a -> a.getMessageId().equals(tooBig)).singleElement().satisfies(ack -> {
            assertThat(ack.getStatus()).isEqualTo(IngestAck.Status.KAFKA_ERROR);
            assertThat(ack.getError()).isNotBlank();
        });
        assertThat(acks).filteredOn(a -> !a.getMessageId().equals(tooBig))
                .extracting(IngestAck::getStatus).containsOnly(IngestAck.Status.OK);
        assertThat(stream.closed).isNotDone();

        var stored = KafkaAssertions.recordsByMessageId("ingest-events", java.util.Set.of(before, after));
        assertThat(stored).containsKeys(before, after);

        stream.halfClose();
        stream.closed.get(10, TimeUnit.SECONDS);
    }
}
