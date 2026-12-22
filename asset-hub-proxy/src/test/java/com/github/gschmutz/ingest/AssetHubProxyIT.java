package com.github.gschmutz.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.github.gschmutz.ingest.proto.IngestAck;
import com.github.gschmutz.ingest.proto.IngestRequest;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/** Happy path and validation against a real Kafka and Schema Registry. The in-flight limit is deliberately tiny. */
@SpringBootTest(properties = "assethub.max-in-flight=10")
class AssetHubProxyIT {

    private static final int PORT = TestInfra.freePort();
    private static ManagedChannel channel;

    @Autowired
    MeterRegistry meters;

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
    void everyMessageIsAckedAfterKafkaStoredItWithKeyHeaderAndRegisteredSchema() throws Exception {
        var stream = new TestStream(channel);
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < 100; i++) {
            String id = UUID.randomUUID().toString();
            ids.add(id);
            stream.send(id, TestStream.asset(i % 7), "payload " + i);
        }
        stream.halfClose();

        List<IngestAck> acks = stream.await(100);

        assertThat(acks).allSatisfy(ack -> assertThat(ack.getStatus()).isEqualTo(IngestAck.Status.OK));
        assertThat(acks).extracting(IngestAck::getMessageId).containsExactlyInAnyOrderElementsOf(ids);
        // The server completes the stream once the client half-closed and every Ack was sent.
        stream.closed.get(10, TimeUnit.SECONDS);

        var records = KafkaAssertions.recordsByMessageId("ingest-events", ids);
        assertThat(records).hasSize(100);
        for (IngestAck ack : acks) {
            var record = records.get(ack.getMessageId());
            assertThat(record.partition()).isEqualTo(ack.getPartition());
            assertThat(record.offset()).isEqualTo(ack.getOffset());
            assertThat(UUID.fromString(record.key())).isNotNull();
        }
        assertThat(subjects()).contains("ingest-events-value");
    }

    @Test
    void producerBatchingMetricsAreExposed() throws Exception {
        var stream = new TestStream(channel);
        for (int i = 0; i < 200; i++) {
            stream.send("metrics-" + UUID.randomUUID(), TestStream.asset(i % 5), "x");
        }
        stream.halfClose();
        stream.await(200);
        stream.closed.get(10, TimeUnit.SECONDS);

        // Micrometer's Kafka binder publishes the producer's own metrics, which show how well records are batched.
        assertThat(meters.find("kafka.producer.batch.size.avg").gauge()).isNotNull();
        assertThat(meters.find("kafka.producer.records.per.request.avg").gauge()).isNotNull();
        assertThat(meters.find("kafka.producer.compression.rate.avg").gauge()).isNotNull();
        assertThat(meters.find("kafka.producer.batch.size.avg").gauge().value()).isGreaterThan(0);
    }

    @Test
    void messagesKeepFlowingWhenFarMoreThanTheInFlightLimitAreSent() throws Exception {
        var stream = new TestStream(channel);
        int count = 3000;
        for (int i = 0; i < count; i++) {
            stream.send("bulk-" + UUID.randomUUID(), TestStream.asset(i % 20), "x");
        }
        stream.halfClose();

        assertThat(stream.await(count)).allSatisfy(
                ack -> assertThat(ack.getStatus()).isEqualTo(IngestAck.Status.OK));
        stream.closed.get(10, TimeUnit.SECONDS);
    }

    @Test
    void invalidMessagesGetAnErrorAckAndTheStreamStaysOpen() throws Exception {
        var stream = new TestStream(channel);

        stream.sendRaw(IngestRequest.newBuilder().setMessageId("").build());
        stream.sendRaw(IngestRequest.newBuilder().setMessageId("no-payload").build());
        stream.send("valid-" + UUID.randomUUID(), TestStream.asset(1), "ok");

        List<IngestAck> acks = stream.await(3);
        assertThat(acks).extracting(IngestAck::getStatus).containsExactlyInAnyOrder(
                IngestAck.Status.INVALID_REQUEST, IngestAck.Status.INVALID_REQUEST, IngestAck.Status.OK);
        assertThat(stream.closed).isNotDone();

        stream.halfClose();
        stream.closed.get(10, TimeUnit.SECONDS);
    }

    private static String subjects() throws Exception {
        var request = HttpRequest.newBuilder(URI.create(TestInfra.schemaRegistryUrl() + "/subjects")).build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString()).body();
    }
}
