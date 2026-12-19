package com.github.gschmutz.atu;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

import com.github.gschmutz.atu.FakeIngestServer.Reaction;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.ConfluentKafkaContainer;

/**
 * The ATU Proxy against a real Kafka and a fake Asset Hub Proxy that answers as the test decides. Every test uses
 * its own topics and consumer group.
 */
class AtuProxyIT {

    private static final ConfluentKafkaContainer KAFKA = new ConfluentKafkaContainer("confluentinc/cp-kafka:8.4.1");

    static {
        KAFKA.start();
    }

    private final String name = "t" + System.nanoTime();
    private final String sourceTopic = "atu-" + name;
    private final String dlqTopic = "dlq-" + name;
    private final String group = "g-" + name;

    private static String asset(int n) {
        return UUID.nameUUIDFromBytes(("asset-" + n).getBytes(StandardCharsets.UTF_8)).toString();
    }

    private static String json(int asset, int idx) {
        return "{\"assetUuid\":\"" + asset(asset) + "\",\"idx\":" + idx + ",\"value\":32.767,\"timestamp\":"
                + System.currentTimeMillis() + ",\"resln\":0}";
    }

    private AtuProxyProperties properties(int port) {
        return properties(port, 1000, Map.of());
    }

    private AtuProxyProperties properties(int port, int maxInFlight, Map<String, String> consumerSettings) {
        return new AtuProxyProperties(
                new AtuProxyProperties.Source("src", KAFKA.getBootstrapServers(), sourceTopic, group,
                        consumerSettings),
                new AtuProxyProperties.Target("localhost:" + port, maxInFlight, Duration.ofMillis(50),
                        Duration.ofMillis(500)),
                new AtuProxyProperties.DeadLetter(KAFKA.getBootstrapServers(), dlqTopic, Map.of()),
                Duration.ofMillis(100), Duration.ofSeconds(5), Duration.ofMinutes(2));
    }

    private void createTopics(int sourcePartitions) throws Exception {
        try (var admin = Admin.create(Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(sourceTopic, sourcePartitions, (short) 1),
                    new NewTopic(dlqTopic, 1, (short) 1))).all().get();
        }
    }

    /** Produces the values (key = the asset part of the value) and returns the message id of each. */
    private List<String> produce(String... values) throws Exception {
        List<String> ids = new ArrayList<>();
        Map<String, Object> config = Map.of(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        try (var producer = new KafkaProducer<String, String>(config)) {
            for (String value : values) {
                String key = value.contains("assetUuid") ? value.substring(value.indexOf("assetUuid") + 12,
                        value.indexOf("assetUuid") + 48) : "bad";
                var metadata = producer.send(new ProducerRecord<>(sourceTopic, key, value)).get();
                ids.add("src/" + sourceTopic + "/" + metadata.partition() + "/" + metadata.offset());
            }
        }
        return ids;
    }

    private Map<TopicPartition, Long> endOffsets() {
        try (var consumer = consumer()) {
            var partitions = consumer.partitionsFor(sourceTopic).stream()
                    .map(p -> new TopicPartition(sourceTopic, p.partition())).toList();
            return consumer.endOffsets(partitions);
        }
    }

    private Map<TopicPartition, Long> committed() throws Exception {
        try (var admin = Admin.create(Map.<String, Object>of("bootstrap.servers", KAFKA.getBootstrapServers()))) {
            Map<TopicPartition, Long> result = new HashMap<>();
            admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get()
                    .forEach((tp, offset) -> result.put(tp, offset.offset()));
            return result;
        }
    }

    private boolean fullyCommitted() {
        try {
            var committed = committed();
            return endOffsets().entrySet().stream()
                    .allMatch(e -> e.getValue() == 0 || committed.getOrDefault(e.getKey(), 0L).equals(e.getValue()));
        } catch (Exception e) {
            return false;
        }
    }

    private KafkaConsumer<byte[], byte[]> consumer() {
        return new KafkaConsumer<>(Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.GROUP_ID_CONFIG, "reader-" + System.nanoTime(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"));
    }

    private List<ConsumerRecord<byte[], byte[]>> deadLetters(int expected) {
        List<ConsumerRecord<byte[], byte[]>> found = new ArrayList<>();
        try (var consumer = consumer()) {
            var partition = new TopicPartition(dlqTopic, 0);
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
            while (found.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(300)).forEach(found::add);
            }
        }
        return found;
    }

    private static String header(ConsumerRecord<byte[], byte[]> record, String key) {
        return new String(record.headers().lastHeader(key).value(), StandardCharsets.UTF_8);
    }

    @Test
    void forwardsEveryRecordWithASourceDerivedIdAndCommitsAfterTheAcks() throws Exception {
        createTopics(3);
        List<String> values = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            values.add(json(i % 5, i));
        }
        List<String> ids = produce(values.toArray(String[]::new));
        try (var server = new FakeIngestServer(); var proxy = new AtuProxy(properties(server.port()),
                new SimpleMeterRegistry())) {
            proxy.start();
            await().atMost(Duration.ofSeconds(60)).until(() -> server.received.size() >= 60);
            assertThat(server.receivedIds()).containsExactlyInAnyOrderElementsOf(ids);
            var any = server.received.get(0).getDataItem();
            assertThat(any.getValue()).isEqualTo("32.767");
            assertThat(any.getAssetUuid()).hasSize(36);
            await().atMost(Duration.ofSeconds(30)).until(this::fullyCommitted);
            await().atMost(Duration.ofSeconds(5)).until(() -> proxy.inFlight() == 0);
            assertThat(proxy.healthy()).isTrue();
        }
    }

    @Test
    void doesNotCommitAnythingBeforeTheAck() throws Exception {
        createTopics(3);
        List<String> values = new ArrayList<>();
        for (int i = 0; i < 30; i++) {
            values.add(json(i % 5, i));
        }
        produce(values.toArray(String[]::new));
        try (var server = new FakeIngestServer(); var proxy = new AtuProxy(properties(server.port()),
                new SimpleMeterRegistry())) {
            server.behave((request, stream) -> Reaction.HOLD);
            proxy.start();
            await().atMost(Duration.ofSeconds(60)).until(() -> server.received.size() >= 30);
            Thread.sleep(1500); // several commit intervals
            assertThat(committed().values()).allMatch(offset -> offset <= 0);
            assertThat(proxy.inFlight()).isEqualTo(30);

            server.releaseHeld();
            await().atMost(Duration.ofSeconds(30)).until(this::fullyCommitted);
        }
    }

    @Test
    void invalidJsonGoesToTheDeadLetterTopicAndDoesNotBlockThePartition() throws Exception {
        createTopics(1);
        String missingValue = "{\"assetUuid\":\"" + asset(1) + "\",\"idx\":2,\"timestamp\":5}";
        List<String> ids = produce(json(1, 1), "this is not json", json(1, 3), missingValue, json(1, 5));
        try (var server = new FakeIngestServer(); var proxy = new AtuProxy(properties(server.port()),
                new SimpleMeterRegistry())) {
            proxy.start();
            var dead = deadLetters(2);
            assertThat(dead).hasSize(2);
            assertThat(new String(dead.get(0).value(), StandardCharsets.UTF_8)).isEqualTo("this is not json");
            assertThat(header(dead.get(0), "dlq-error")).contains("not valid JSON");
            assertThat(header(dead.get(0), "message-id")).isEqualTo(ids.get(1));
            assertThat(header(dead.get(0), "dlq-source-topic")).isEqualTo(sourceTopic);
            assertThat(header(dead.get(0), "dlq-source-offset")).isEqualTo("1");
            assertThat(header(dead.get(1), "dlq-error")).contains("missing required field 'value'");

            await().atMost(Duration.ofSeconds(30)).until(() -> server.received.size() >= 3);
            assertThat(server.receivedIds()).containsExactlyInAnyOrder(ids.get(0), ids.get(2), ids.get(4));
            await().atMost(Duration.ofSeconds(30)).until(this::fullyCommitted); // committed past the bad records
        }
    }

    @Test
    void anInvalidRequestAckGoesToTheDeadLetterTopic() throws Exception {
        createTopics(1);
        List<String> ids = produce(json(1, 1), json(1, 13), json(1, 2));
        try (var server = new FakeIngestServer(); var proxy = new AtuProxy(properties(server.port()),
                new SimpleMeterRegistry())) {
            server.behave((request, stream) -> request.getDataItem().getIdx() == 13 ? Reaction.INVALID_REQUEST
                    : Reaction.OK);
            proxy.start();
            var dead = deadLetters(1);
            assertThat(dead).hasSize(1);
            assertThat(header(dead.get(0), "message-id")).isEqualTo(ids.get(1));
            assertThat(header(dead.get(0), "dlq-error")).contains("INVALID_REQUEST");
            await().atMost(Duration.ofSeconds(30)).until(this::fullyCommitted);
            assertThat(server.receivedIds().stream().filter(ids.get(1)::equals).count()).isEqualTo(1);
        }
    }

    @Test
    void aKafkaErrorAckRestartsTheStreamAndResendsFromThatRecord() throws Exception {
        createTopics(1);
        List<String> values = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            values.add(json(1, i));
        }
        List<String> ids = produce(values.toArray(String[]::new));
        var failedOnce = new AtomicBoolean();
        try (var server = new FakeIngestServer(); var proxy = new AtuProxy(properties(server.port()),
                new SimpleMeterRegistry())) {
            server.behave((request, stream) -> request.getDataItem().getIdx() == 5 && failedOnce.compareAndSet(false,
                    true) ? Reaction.KAFKA_ERROR : Reaction.OK);
            proxy.start();
            await().atMost(Duration.ofSeconds(60)).until(this::fullyCommitted);
            assertThat(server.streamsOpened.get()).isGreaterThanOrEqualTo(2);
            assertThat(server.receivedIds().stream().filter(ids.get(5)::equals).count()).isEqualTo(2);
            assertThat(new HashSet<>(server.receivedIds())).containsAll(ids);
        }
    }

    @Test
    void aBrokenStreamIsReopenedAndTheUnackedRecordsAreResentInOrder() throws Exception {
        createTopics(1);
        List<String> values = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            values.add(json(1, i));
        }
        List<String> ids = produce(values.toArray(String[]::new));
        try (var server = new FakeIngestServer(); var proxy = new AtuProxy(properties(server.port()),
                new SimpleMeterRegistry())) {
            server.behave((request, stream) -> stream == 1 && request.getDataItem().getIdx() == 3 ? Reaction.BREAK
                    : Reaction.OK);
            proxy.start();
            await().atMost(Duration.ofSeconds(60)).until(this::fullyCommitted);
            assertThat(server.streamsOpened.get()).isGreaterThanOrEqualTo(2);
            assertThat(new HashSet<>(server.receivedIds())).containsAll(ids);
            // After the break, the records from idx 3 on come again, in their original order.
            var all = server.receivedIds();
            int firstResend = all.lastIndexOf(ids.get(3));
            assertThat(all.subList(firstResend, firstResend + 7)).containsExactlyElementsOf(ids.subList(3, 10));
        }
    }

    /**
     * A full stream pauses its partition and resumes it as Acks arrive. If the resume only happened every poll
     * timeout (100 ms), a stream would be capped at its in-flight limit per 100 ms: with 2 per poll and 2 in flight,
     * 300 records would need 15 s. The drain test found this as 10,000 messages/s per stream.
     */
    @Test
    void aFullStreamResumesPromptlyWhenAcksFreeSlots() throws Exception {
        createTopics(1);
        List<String> values = new ArrayList<>();
        for (int i = 0; i < 300; i++) {
            values.add(json(1, i));
        }
        produce(values.toArray(String[]::new));
        try (var server = new FakeIngestServer(); var proxy = new AtuProxy(properties(server.port(), 2,
                Map.of("max.poll.records", "2")),
                new SimpleMeterRegistry())) {
            proxy.start();
            await().atMost(Duration.ofSeconds(8)).until(() -> server.received.size() >= 300);
            await().atMost(Duration.ofSeconds(30)).until(this::fullyCommitted);
        }
    }

    @Test
    void startsFineWhileTheAssetHubProxyIsDownAndCatchesUpWhenItComesBack() throws Exception {
        createTopics(1);
        List<String> ids = produce(json(1, 1), json(1, 2), json(1, 3));
        int port;
        try (var server = new FakeIngestServer()) {
            port = server.port();
        } // nothing listens on the port any more
        try (var proxy = new AtuProxy(properties(port), new SimpleMeterRegistry())) {
            proxy.start();
            Thread.sleep(1500);
            assertThat(committed().values()).allMatch(offset -> offset <= 0);
            assertThat(proxy.inFlight()).isEqualTo(3);

            try (var back = new FakeIngestServer(port)) {
                await().atMost(Duration.ofSeconds(60)).until(this::fullyCommitted);
                assertThat(new HashSet<>(back.receivedIds())).containsExactlyInAnyOrderElementsOf(ids);
            }
        }
    }
}
