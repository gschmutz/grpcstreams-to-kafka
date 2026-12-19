package com.github.gschmutz.ingest.loadtest;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

/**
 * Drain test of the ATU Proxy (Q13): writes N JSON messages to the Source topic while no ATU Proxy runs, then lets
 * the ATU Proxy drain that backlog into the Asset Hub Proxy and reports how fast, and finally proves that every
 * source record reached the target topic (message ids are the source coordinates, ADR 0006).
 */
@Command(name = "atu-drain", mixinStandardHelpOptions = true, version = "0.1.0",
        description = "Drain test of the ATU Proxy: pre-fill the Source topic, drain it, check nothing was lost.")
public class AtuDrainLoad implements Callable<Integer> {

    @Option(names = "--bootstrap-servers", defaultValue = "localhost:9092",
            description = "Kafka bootstrap servers (default: ${DEFAULT-VALUE})")
    String bootstrapServers;

    @Option(names = "--source-topic", defaultValue = "atu-data", description = "Source topic (default: ${DEFAULT-VALUE})")
    String sourceTopic;

    @Option(names = "--target-topic", defaultValue = "ingest-events",
            description = "Topic the Asset Hub Proxy writes (default: ${DEFAULT-VALUE})")
    String targetTopic;

    @Option(names = "--messages", defaultValue = "5000000", description = "Messages to pre-fill (default: ${DEFAULT-VALUE})")
    long messages;

    @Option(names = "--keys", defaultValue = "1000",
            description = "Distinct assets, which become the Kafka keys (default: ${DEFAULT-VALUE})")
    int keys;

    @Option(names = "--cluster-name", defaultValue = "source",
            description = "Source cluster name of the ATU Proxy, part of every message id (default: ${DEFAULT-VALUE})")
    String clusterName;

    @Option(names = "--group", description = "Consumer group of the ATU Proxy (default: a fresh atu-drain-<run id>)")
    String group;

    @Option(names = "--atu-proxy-jar",
            description = "Start this ATU Proxy jar for the drain and stop it afterwards. Without it, start the ATU "
                    + "Proxy yourself when asked, with --atu.source.group-id=<group>")
    Path atuProxyJar;

    @Option(names = "--atu-proxy-arg", description = "Extra argument for the ATU Proxy started with --atu-proxy-jar")
    List<String> atuProxyArgs = new ArrayList<>();

    @Option(names = "--timeout", defaultValue = "PT30M", description = "Give up waiting for the drain (ISO-8601, default: ${DEFAULT-VALUE})")
    Duration timeout;

    @Option(names = "--results-dir", defaultValue = "loadtest-results",
            description = "Where the JSON result is written (default: ${DEFAULT-VALUE})")
    Path resultsDir;

    private record Sample(double seconds, long done) {
    }

    public static void main(String[] args) {
        System.exit(new CommandLine(new AtuDrainLoad()).execute(args));
    }

    @Override
    public Integer call() throws Exception {
        String runId = UUID.randomUUID().toString().substring(0, 8);
        if (group == null) {
            group = "atu-drain-" + runId;
        }
        System.out.printf("atu-drain run %s: %,d messages, %s -> ATU Proxy (group %s) -> %s%n", runId, messages,
                sourceTopic, group, targetTopic);

        try (var admin = Admin.create(Map.<String, Object>of("bootstrap.servers", bootstrapServers))) {
            Map<TopicPartition, Long> begin = endOffsets(sourceTopic);

            // 1. Pre-fill the Source topic
            long fillStart = System.nanoTime();
            fill();
            double fillSeconds = (System.nanoTime() - fillStart) / 1e9;
            Map<TopicPartition, Long> end = endOffsets(sourceTopic);
            long total = 0;
            var ledger = new DrainLedger(clusterName, sourceTopic);
            for (var entry : end.entrySet()) {
                long from = begin.getOrDefault(entry.getKey(), 0L);
                total += entry.getValue() - from;
                ledger.expect(entry.getKey().partition(), from, entry.getValue());
            }
            System.out.printf("pre-filled %,d messages in %.1f s (%,.0f msg/s)%n", total, fillSeconds,
                    total / fillSeconds);
            if (total != messages) {
                System.out.printf("warning: the topic grew by %,d, not %,d; another writer is active%n", total,
                        messages);
            }

            // 2. Point the (new) group at where this run's data starts, so the drain reads nothing older
            Map<TopicPartition, OffsetAndMetadata> start = new HashMap<>();
            begin.forEach((tp, offset) -> start.put(tp, new OffsetAndMetadata(offset)));
            admin.alterConsumerGroupOffsets(group, start).all().get();
            Map<TopicPartition, Long> targetStart = endOffsets(targetTopic);

            // 3. Drain
            Process proxy = null;
            if (atuProxyJar != null) {
                proxy = startAtuProxy(runId);
            } else {
                System.out.printf("%nstart the ATU Proxy now, with --atu.source.group-id=%s --atu.source.cluster-name=%s%n%n",
                        group, clusterName);
            }
            List<Sample> samples;
            try {
                samples = monitor(admin, begin, end, total);
            } finally {
                if (proxy != null) {
                    stop(proxy);
                }
            }

            // 4. Did everything arrive?
            System.out.println("reading the target topic back for the loss check ...");
            var foreign = readTarget(targetStart, ledger);
            var report = ledger.report();
            System.out.printf("loss check: %,d expected, %,d stored (distinct), %,d missing, %,d duplicate deliveries, "
                    + "%,d outside the run, %,d records of other origin%n", report.expected(), report.distinctStored(),
                    report.missing(), report.duplicates(), report.unexpected(), foreign);

            Result result = summarize(samples, total);
            System.out.printf("%ndrain: %,d messages in %.1f s%n", total, result.drainSeconds);
            System.out.printf("  overall (after the first commit): %,.0f messages/s%n", result.overallRate);
            System.out.printf("  steady (10%% to 90%% of the backlog): %,.0f messages/s%n", result.steadyRate);
            Path file = write(runId, total, fillSeconds, result, report);
            System.out.println("result written to " + file);
            return report.clean() ? 0 : 1;
        }
    }

    // --- pre-fill -----------------------------------------------------------------------------------------

    private void fill() {
        String[] assets = new String[keys];
        for (int i = 0; i < keys; i++) {
            assets[i] = UUID.nameUUIDFromBytes(("asset-" + i).getBytes(StandardCharsets.UTF_8)).toString();
        }
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, 131072);
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        var failures = new AtomicLong();
        try (var producer = new KafkaProducer<String, String>(config)) {
            var random = ThreadLocalRandom.current();
            for (long i = 0; i < messages; i++) {
                String asset = assets[random.nextInt(keys)];
                producer.send(new ProducerRecord<>(sourceTopic, asset, json(asset, random)), (metadata, error) -> {
                    if (error != null) {
                        failures.incrementAndGet();
                    }
                });
                if ((i + 1) % 1_000_000 == 0) {
                    System.out.printf("  produced %,d%n", i + 1);
                }
            }
            producer.flush();
        }
        if (failures.get() > 0) {
            throw new IllegalStateException(failures.get() + " messages could not be written to " + sourceTopic);
        }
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

    // --- drain --------------------------------------------------------------------------------------------

    private List<Sample> monitor(Admin admin, Map<TopicPartition, Long> begin, Map<TopicPartition, Long> end,
            long total) throws Exception {
        List<Sample> samples = new ArrayList<>();
        long startNanos = System.nanoTime();
        long deadline = startNanos + timeout.toNanos();
        long lastPrint = 0;
        boolean warned = false;
        while (true) {
            var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get();
            long done = 0;
            for (var entry : begin.entrySet()) {
                var offset = committed.get(entry.getKey());
                if (offset != null) {
                    done += Math.max(0, Math.min(offset.offset(), end.get(entry.getKey())) - entry.getValue());
                }
            }
            double seconds = (System.nanoTime() - startNanos) / 1e9;
            samples.add(new Sample(seconds, done));
            if (seconds - lastPrint >= 5) {
                System.out.printf("  %5.0f s: %,d of %,d forwarded (%.0f%%)%n", seconds, done, total,
                        100.0 * done / total);
                lastPrint = (long) seconds;
            }
            if (done >= total) {
                return samples;
            }
            if (done == 0 && seconds > 60 && !warned) {
                System.out.println("  no progress after 60 s: is the ATU Proxy running, and the Asset Hub Proxy it sends to?");
                warned = true;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("the drain did not finish within " + timeout);
            }
            Thread.sleep(500);
        }
    }

    private Process startAtuProxy(String runId) throws IOException {
        Files.createDirectories(resultsDir);
        Path log = resultsDir.resolve("atu-proxy-" + runId + ".log");
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(), "-jar", atuProxyJar.toString(),
                "--atu.source.group-id=" + group, "--atu.source.cluster-name=" + clusterName,
                "--atu.source.topic=" + sourceTopic, "--atu.source.bootstrap-servers=" + bootstrapServers,
                "--atu.dead-letter.bootstrap-servers=" + bootstrapServers));
        command.addAll(atuProxyArgs);
        System.out.println("starting the ATU Proxy: " + String.join(" ", command) + "  (log: " + log + ")");
        return new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    }

    private static void stop(Process process) throws InterruptedException {
        process.destroy();
        if (!process.waitFor(30, TimeUnit.SECONDS)) {
            process.destroyForcibly();
        }
    }

    /** Reads what the Asset Hub Proxy added to the target topic since the drain began. Returns records of other origin. */
    private long readTarget(Map<TopicPartition, Long> startOffsets, DrainLedger ledger) {
        long foreign = 0;
        try (var consumer = consumer()) {
            List<TopicPartition> partitions = partitions(consumer, targetTopic);
            consumer.assign(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            for (TopicPartition p : partitions) {
                consumer.seek(p, startOffsets.getOrDefault(p, 0L));
            }
            long deadline = System.nanoTime() + Duration.ofMinutes(15).toNanos();
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))
                    && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    var header = record.headers().lastHeader("message-id");
                    String id = header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
                    if (!ledger.record(id)) {
                        foreign++;
                    }
                }
            }
        }
        return foreign;
    }

    // --- results ------------------------------------------------------------------------------------------

    private record Result(double drainSeconds, double overallRate, double steadyRate) {
    }

    private static Result summarize(List<Sample> samples, long total) {
        Sample first = samples.stream().filter(s -> s.done() > 0).findFirst().orElse(samples.get(0));
        Sample last = samples.get(samples.size() - 1);
        double overall = last.seconds() > first.seconds()
                ? (last.done() - first.done()) / (last.seconds() - first.seconds()) : 0;
        Sample from = samples.stream().filter(s -> s.done() >= total * 0.10).findFirst().orElse(first);
        Sample to = samples.stream().filter(s -> s.done() >= total * 0.90).findFirst().orElse(last);
        double steady = to.seconds() > from.seconds() ? (to.done() - from.done()) / (to.seconds() - from.seconds())
                : overall;
        return new Result(last.seconds() - first.seconds(), overall, steady);
    }

    private Path write(String runId, long total, double fillSeconds, Result result, DrainLedger.Report report)
            throws IOException {
        Files.createDirectories(resultsDir);
        Map<String, Object> json = new TreeMap<>();
        json.put("runId", runId);
        json.put("startedAt", Instant.now().toString());
        json.put("messages", total);
        json.put("keys", keys);
        json.put("group", group);
        json.put("fillSeconds", round(fillSeconds));
        json.put("drainSeconds", round(result.drainSeconds));
        json.put("overallMessagesPerSecond", Math.round(result.overallRate));
        json.put("steadyMessagesPerSecond", Math.round(result.steadyRate));
        json.put("expected", report.expected());
        json.put("distinctStored", report.distinctStored());
        json.put("missing", report.missing());
        json.put("duplicateDeliveries", report.duplicates());
        StringBuilder out = new StringBuilder("{\n");
        var entries = new ArrayList<>(json.entrySet());
        for (int i = 0; i < entries.size(); i++) {
            var e = entries.get(i);
            out.append("  \"").append(e.getKey()).append("\": ")
                    .append(e.getValue() instanceof String s ? "\"" + s + "\"" : e.getValue())
                    .append(i < entries.size() - 1 ? ",\n" : "\n");
        }
        out.append("}\n");
        Path file = resultsDir.resolve("atu-drain-" + runId + ".json");
        Files.writeString(file, out.toString());
        return file;
    }

    private static double round(double value) {
        return Math.round(value * 10) / 10.0;
    }

    // --- Kafka helpers ------------------------------------------------------------------------------------

    private Map<TopicPartition, Long> endOffsets(String topic) {
        try (var consumer = consumer()) {
            return new HashMap<>(consumer.endOffsets(partitions(consumer, topic)));
        }
    }

    private static List<TopicPartition> partitions(KafkaConsumer<String, byte[]> consumer, String topic) {
        return consumer.partitionsFor(topic).stream().map(p -> new TopicPartition(topic, p.partition())).toList();
    }

    private KafkaConsumer<String, byte[]> consumer() {
        return new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.GROUP_ID_CONFIG, "atu-drain-reader-" + System.nanoTime(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5000));
    }
}
