package com.github.gschmutz.ingest.loadtest;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;

/** What the ATU Proxy load tests (drain and latency) share: Kafka helpers, the ATU Proxy process, test data. */
final class AtuChain {

    /** The source cluster: the Source topic lives here, and the ATU Proxy reads it. */
    final String bootstrapServers;
    /** The target cluster (Asset Hub): the target topic and the dead-letter topic. The source cluster by default. */
    final String targetBootstrapServers;
    /** The Asset Hub Proxy as host:port for the ATU Proxy started by this test, or null for the ATU Proxy default. */
    final String atuProxyTarget;
    final String clusterName;
    final String sourceTopic;
    final String group;
    final Path resultsDir;
    final Path atuProxyJar;
    final List<String> atuProxyArgs;

    AtuChain(String bootstrapServers, String targetBootstrapServers, String atuProxyTarget, String clusterName,
            String sourceTopic, String group, Path resultsDir, Path atuProxyJar, List<String> atuProxyArgs) {
        this.bootstrapServers = bootstrapServers;
        this.targetBootstrapServers = targetBootstrapServers == null ? bootstrapServers : targetBootstrapServers;
        this.atuProxyTarget = atuProxyTarget;
        this.clusterName = clusterName;
        this.sourceTopic = sourceTopic;
        this.group = group;
        this.resultsDir = resultsDir;
        this.atuProxyJar = atuProxyJar;
        this.atuProxyArgs = atuProxyArgs;
    }

    /** The id the ATU Proxy gives a source record, up to the partition and offset (ADR 0006). */
    String idPrefix() {
        return clusterName + "/" + sourceTopic + "/";
    }

    /**
     * Parses {@code <cluster>/<topic>/<partition>/<offset>} into {@code out[0]} (partition) and {@code out[1]}
     * (offset).
     *
     * @return false when the id is not one of this chain's source records
     */
    boolean parse(String messageId, long[] out) {
        String prefix = idPrefix();
        if (messageId == null || !messageId.startsWith(prefix)) {
            return false;
        }
        int slash = messageId.indexOf('/', prefix.length());
        if (slash < 0) {
            return false;
        }
        try {
            out[0] = Long.parseLong(messageId, prefix.length(), slash, 10);
            out[1] = Long.parseLong(messageId, slash + 1, messageId.length(), 10);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    String[] assets(int keys) {
        String[] assets = new String[keys];
        for (int i = 0; i < keys; i++) {
            assets[i] = UUID.nameUUIDFromBytes(("asset-" + i).getBytes(StandardCharsets.UTF_8)).toString();
        }
        return assets;
    }

    /** A telemetry-like message: the numeric value, idx, timestamp and ingestion change per message. */
    static String json(String asset, ThreadLocalRandom random) {
        long now = System.currentTimeMillis();
        int fraction = random.nextInt(1000);
        return "{\"assetUuid\":\"" + asset + "\",\"idx\":" + random.nextInt(1, 1000) + ",\"value\":"
                + random.nextInt(100) + "." + (fraction < 10 ? "00" : fraction < 100 ? "0" : "") + fraction
                + ",\"timestamp\":" + (now - random.nextInt(50)) + ",\"ingestion\":" + (now + random.nextInt(50))
                + ",\"quality\":1,\"cfgId\":23,\"state\":1}";
    }

    // --- Kafka helpers ------------------------------------------------------------------------------------

    Map<TopicPartition, Long> endOffsets(String topic) {
        return endOffsets(topic, consumer());
    }

    /** The end offsets of a topic on the target cluster. */
    Map<TopicPartition, Long> targetEndOffsets(String topic) {
        return endOffsets(topic, targetConsumer());
    }

    private static Map<TopicPartition, Long> endOffsets(String topic, KafkaConsumer<String, byte[]> consumer) {
        try (consumer) {
            return new HashMap<>(consumer.endOffsets(partitions(consumer, topic)));
        }
    }

    static List<TopicPartition> partitions(KafkaConsumer<String, byte[]> consumer, String topic) {
        return consumer.partitionsFor(topic).stream().map(p -> new TopicPartition(topic, p.partition())).toList();
    }

    /** A reader for the source cluster. */
    KafkaConsumer<String, byte[]> consumer() {
        return consumer(bootstrapServers);
    }

    /** A reader for the target cluster. */
    KafkaConsumer<String, byte[]> targetConsumer() {
        return consumer(targetBootstrapServers);
    }

    private static KafkaConsumer<String, byte[]> consumer(String bootstrapServers) {
        return new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.GROUP_ID_CONFIG, "atu-load-reader-" + System.nanoTime(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5000,
                ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 20));
    }

    /** Waits until the ATU Proxy's consumer group is stable with a member (it is subscribed and assigned). */
    void awaitGroupReady(Admin admin, Duration timeout) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            var description = admin.describeConsumerGroups(List.of(group)).describedGroups().get(group).get();
            if (description.state() == ConsumerGroupState.STABLE && !description.members().isEmpty()) {
                return;
            }
            Thread.sleep(300);
        }
        throw new IllegalStateException("the ATU Proxy did not join group " + group + " within " + timeout);
    }

    // --- the ATU Proxy process ----------------------------------------------------------------------------

    Process startAtuProxy(String runId) throws IOException {
        Files.createDirectories(resultsDir);
        Path log = resultsDir.resolve("atu-proxy-" + runId + ".log");
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-jar", atuProxyJar.toString(),
                "--atu.source.group-id=" + group, "--atu.source.cluster-name=" + clusterName,
                "--atu.source.topic=" + sourceTopic, "--atu.source.bootstrap-servers=" + bootstrapServers,
                "--atu.dead-letter.bootstrap-servers=" + targetBootstrapServers));
        if (atuProxyTarget != null) {
            command.add("--atu.target.address=" + atuProxyTarget);
        }
        command.addAll(atuProxyArgs);
        System.out.println("starting the ATU Proxy: " + String.join(" ", command) + "  (log: " + log + ")");
        return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }

    static void stop(Process process) throws InterruptedException {
        process.destroy();
        if (!process.waitFor(30, TimeUnit.SECONDS)) {
            process.destroyForcibly();
        }
    }
}
