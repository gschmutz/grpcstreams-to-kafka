package com.github.gschmutz.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.ceon.asset.v1.DataItem;
import com.github.gschmutz.ingest.proto.IngestAck;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

/**
 * {@code assethub.kafka.serialization=plain}: the stored value is the bare Protobuf encoding and Schema Registry is
 * not used at all (its URL points nowhere, so any use would fail the send).
 */
@SpringBootTest(properties = { "assethub.max-in-flight=10", "assethub.kafka.serialization=plain",
        "assethub.kafka.schema-registry-url=http://localhost:1" })
class PlainSerializationIT {

    private static final int PORT = TestInfra.freePort();
    private static ManagedChannel channel;

    @Autowired
    AbstractKafkaPublisher publisher;

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.grpc.server.port", () -> PORT);
        registry.add("assethub.kafka.bootstrap-servers", TestInfra::bootstrapServers);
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
    void valueIsTheBareProtobufEncodingAndNeedsNoSchemaRegistry() throws Exception {
        assertThat(publisher).isInstanceOf(PlainProtobufKafkaPublisher.class);

        var stream = new TestStream(channel);
        Set<String> ids = new HashSet<>();
        for (int i = 0; i < 50; i++) {
            String id = UUID.randomUUID().toString();
            ids.add(id);
            stream.send(id, TestStream.asset(i % 5), "value " + i);
        }
        var acks = stream.await(50);
        assertThat(acks).allSatisfy(ack -> assertThat(ack.getStatus()).isEqualTo(IngestAck.Status.OK));
        stream.halfClose();
        stream.closed.get(10, TimeUnit.SECONDS);

        var records = KafkaAssertions.recordsByMessageId("ingest-events", ids);
        assertThat(records).hasSize(50);
        for (var record : records.values()) {
            // parseFrom would fail or give another message if a Confluent header (magic byte, schema id) was in front.
            var item = DataItem.parseFrom(record.value());
            assertThat(item.getAssetUuid()).isEqualTo(record.key());
            assertThat(item.getValue()).startsWith("value ");
            assertThat(record.value()).hasSize(item.getSerializedSize());
        }
    }
}
