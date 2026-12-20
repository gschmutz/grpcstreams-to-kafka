package com.github.gschmutz.ingest.loadtest;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;

import org.HdrHistogram.Histogram;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

/**
 * Steady-rate end-to-end latency test of the ATU Proxy chain (Q13): writes JSON to the Source topic at fixed rates
 * while the ATU Proxy and the Asset Hub Proxy run, and measures for every message the time from its intended send
 * time to the moment it shows up in the target topic. Like the other load tests it measures from the intended
 * send time, so a producer that falls behind counts as latency. Producer and observer run in this one JVM, so both
 * ends use the same clock.
 */
@Command(name = "atu-latency", mixinStandardHelpOptions = true, version = "0.1.0",
        description = "Steady-rate end-to-end latency test: Source topic -> ATU Proxy -> Asset Hub Proxy -> target topic.")
public class AtuLatencyLoad implements Callable<Integer> {

    @Option(names = "--bootstrap-servers", defaultValue = "localhost:9092",
            description = "Kafka bootstrap servers (default: ${DEFAULT-VALUE})")
    String bootstrapServers;

    @Option(names = "--target-bootstrap-servers",
            description = "Kafka bootstrap servers of the target cluster (the target topic and the dead-letter topic). "
                    + "Default: the same as --bootstrap-servers")
    String targetBootstrapServers;

    @Option(names = "--atu-proxy-target",
            description = "host:port of the Asset Hub Proxy for the ATU Proxy started with --atu-proxy-jar "
                    + "(default: the ATU Proxy's own default)")
    String atuProxyTarget;

    @Option(names = "--source-topic", defaultValue = "atu-data", description = "Source topic (default: ${DEFAULT-VALUE})")
    String sourceTopic;

    @Option(names = "--target-topic", defaultValue = "ingest-events",
            description = "Topic the Asset Hub Proxy writes (default: ${DEFAULT-VALUE})")
    String targetTopic;

    @Option(names = "--rates", split = ",", defaultValue = "25000,50000,100000,150000",
            description = "Messages per second, one stage each (default: ${DEFAULT-VALUE})")
    List<Integer> rates;

    @Option(names = "--warmup", defaultValue = "PT10S", description = "Per stage, not measured (default: ${DEFAULT-VALUE})")
    Duration warmup;

    @Option(names = "--measure", defaultValue = "PT30S", description = "Per stage, measured (default: ${DEFAULT-VALUE})")
    Duration measure;

    @Option(names = "--cooldown", defaultValue = "PT5S",
            description = "Pause after a stage has fully drained (default: ${DEFAULT-VALUE})")
    Duration cooldown;

    @Option(names = "--drain-timeout", defaultValue = "PT60S",
            description = "How long after a stage the chain may take to deliver the rest (default: ${DEFAULT-VALUE})")
    Duration drainTimeout;

    @Option(names = "--p99-limit-ms", defaultValue = "200",
            description = "A stage passes only if the end-to-end p99 is within this (default: ${DEFAULT-VALUE})")
    long p99LimitMs;

    @Option(names = "--keys", defaultValue = "1000",
            description = "Distinct assets, which become the Kafka keys (default: ${DEFAULT-VALUE})")
    int keys;

    @Option(names = "--source-linger-ms", defaultValue = "5",
            description = "linger.ms of the producer writing the Source topic (default: ${DEFAULT-VALUE})")
    int sourceLingerMs;

    @Option(names = "--cluster-name", defaultValue = "source",
            description = "Source cluster name of the ATU Proxy, part of every message id (default: ${DEFAULT-VALUE})")
    String clusterName;

    @Option(names = "--group", description = "Consumer group of the ATU Proxy (default: a fresh atu-latency-<run id>)")
    String group;

    @Option(names = "--atu-proxy-jar",
            description = "Start this ATU Proxy jar for the test and stop it afterwards. Without it, start the ATU "
                    + "Proxy yourself when asked, with --atu.source.group-id=<group>")
    Path atuProxyJar;

    @Option(names = "--atu-proxy-arg", description = "Extra argument for the ATU Proxy started with --atu-proxy-jar")
    List<String> atuProxyArgs = new ArrayList<>();

    @Option(names = "--results-dir", defaultValue = "loadtest-results",
            description = "Where the JSON result is written (default: ${DEFAULT-VALUE})")
    Path resultsDir;

    /** One fixed-rate stage. Times are nanoseconds since the start of the run. */
    private static final class Stage {
        final int rate;
        final long startRel;
        final long measureStartRel;
        final long endRel;
        final Histogram latency = new Histogram(Duration.ofMinutes(10).toNanos() / 1000, 3); // microseconds
        final AtomicLong produced = new AtomicLong();
        final AtomicLong producedInMeasure = new AtomicLong();
        long arrived; // observer thread only
        long arrivedInMeasure; // observer thread only
        boolean drained;

        Stage(int rate, long startRel, long measureStartRel, long endRel) {
            this.rate = rate;
            this.startRel = startRel;
            this.measureStartRel = measureStartRel;
            this.endRel = endRel;
        }
    }

    // State shared between the producer (main thread), its callbacks and the observer thread.
    private AtuChain chain;
    private long anchor;
    private final List<Stage> stages = new CopyOnWriteArrayList<>();
    private AtomicLongArray[] intended; // per source partition, indexed by offset - begin; 0 = not written yet
    private Map<TopicPartition, Long> sourceBegin;
    private final AtomicLong distinctArrived = new AtomicLong();
    private final AtomicLong duplicates = new AtomicLong();
    private final AtomicLong totalProduced = new AtomicLong();
    private final AtomicLong produceFailures = new AtomicLong();
    private volatile boolean observing = true;

    public static void main(String[] args) {
        System.exit(new CommandLine(new AtuLatencyLoad()).execute(args));
    }

    @Override
    public Integer call() throws Exception {
        String runId = UUID.randomUUID().toString().substring(0, 8);
        if (group == null) {
            group = "atu-latency-" + runId;
        }
        chain = new AtuChain(bootstrapServers, targetBootstrapServers, atuProxyTarget, clusterName, sourceTopic, group,
                resultsDir, atuProxyJar, atuProxyArgs);
        long planned = rates.stream().mapToLong(r -> (long) r * (warmup.toSeconds() + measure.toSeconds() + 5)).sum();
        if (planned > 100_000_000L) {
            throw new CommandLine.ParameterException(new CommandLine(this), "that many messages do not fit in memory");
        }
        System.out.printf("atu-latency run %s: rates %s, %d s warm-up + %d s measured each, group %s%n", runId, rates,
                warmup.toSeconds(), measure.toSeconds(), group);

        try (var admin = Admin.create(Map.<String, Object>of("bootstrap.servers", bootstrapServers))) {
            // The ATU Proxy starts at the end of the Source topic: this test only reads what it writes itself.
            sourceBegin = chain.endOffsets(sourceTopic);
            Map<TopicPartition, OffsetAndMetadata> start = new HashMap<>();
            sourceBegin.forEach((tp, offset) -> start.put(tp, new OffsetAndMetadata(offset)));
            admin.alterConsumerGroupOffsets(group, start).all().get();
            Map<TopicPartition, Long> targetStart = chain.targetEndOffsets(targetTopic);
            intended = new AtomicLongArray[sourceBegin.size()];
            // Keys spread over the partitions about evenly; allow for skew.
            int capacity = (int) (planned / intended.length * 3 / 2 + 1000);
            for (int i = 0; i < intended.length; i++) {
                intended[i] = new AtomicLongArray(capacity);
            }

            Process proxy = null;
            if (atuProxyJar != null) {
                proxy = chain.startAtuProxy(runId);
            } else {
                System.out.printf("%nstart the ATU Proxy now, with --atu.source.group-id=%s --atu.source.cluster-name=%s%n%n",
                        group, clusterName);
            }
            try {
                chain.awaitGroupReady(admin, Duration.ofMinutes(2));
                anchor = System.nanoTime();
                var observer = new Thread(() -> observe(targetStart), "atu-latency-observer");
                observer.start();
                try {
                    runStages();
                } finally {
                    observing = false;
                    observer.join(30_000);
                }
            } finally {
                if (proxy != null) {
                    AtuChain.stop(proxy);
                }
            }
        }
        return report(runId);
    }

    // --- producer -----------------------------------------------------------------------------------------

    private void runStages() throws InterruptedException {
        String[] assets = chain.assets(keys);
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.LINGER_MS_CONFIG, sourceLingerMs);
        config.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        try (var producer = new KafkaProducer<String, String>(config)) {
            for (int rate : rates) {
                long startRel = System.nanoTime() - anchor + Duration.ofMillis(200).toNanos();
                var stage = new Stage(rate, startRel, startRel + warmup.toNanos(),
                        startRel + warmup.toNanos() + measure.toNanos());
                stages.add(stage);
                produce(producer, stage, assets);
                producer.flush();
                waitForDrain(stage);
                System.out.printf("stage %,d msg/s: produced %,d, %s%n", rate, stage.produced.get(),
                        stage.drained ? "all delivered" : "NOT everything arrived within " + drainTimeout.toSeconds() + " s");
                Thread.sleep(cooldown.toMillis());
            }
        }
    }

    private void produce(KafkaProducer<String, String> producer, Stage stage, String[] assets)
            throws InterruptedException {
        var random = ThreadLocalRandom.current();
        long intervalNanos = 1_000_000_000L / stage.rate;
        long count = (stage.endRel - stage.startRel) / intervalNanos;
        for (long i = 0; i < count; i++) {
            long intendedRel = stage.startRel + i * intervalNanos; // nanoseconds since the anchor
            while (System.nanoTime() - anchor < intendedRel) {
                LockSupport.parkNanos(50_000);
            }
            String asset = assets[random.nextInt(assets.length)];
            long stamp = intendedRel + 1; // 0 means "not written yet"
            producer.send(new ProducerRecord<>(sourceTopic, asset, AtuChain.json(asset, random)),
                    (metadata, error) -> {
                        if (error != null) {
                            produceFailures.incrementAndGet();
                            return;
                        }
                        long begin = sourceBegin.get(new TopicPartition(sourceTopic, metadata.partition()));
                        long index = metadata.offset() - begin;
                        if (index < 0 || index >= intended[metadata.partition()].length()) {
                            produceFailures.incrementAndGet(); // more skew than planned for: cannot be timed
                            return;
                        }
                        intended[metadata.partition()].set((int) index, stamp);
                    });
            stage.produced.incrementAndGet();
            totalProduced.incrementAndGet();
            if (intendedRel >= stage.measureStartRel) {
                stage.producedInMeasure.incrementAndGet();
            }
        }
    }

    /** Waits until everything produced so far is in the target topic (or the drain timeout passes). */
    private void waitForDrain(Stage stage) throws InterruptedException {
        long deadline = System.nanoTime() + drainTimeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (distinctArrived.get() >= totalProduced.get() - produceFailures.get()) {
                stage.drained = true;
                return;
            }
            Thread.sleep(200);
        }
    }

    // --- observer -----------------------------------------------------------------------------------------

    private void observe(Map<TopicPartition, Long> targetStart) {
        BitSet[] seen = new BitSet[intended.length];
        for (int i = 0; i < seen.length; i++) {
            seen[i] = new BitSet();
        }
        // Records whose intended time was not written yet when they arrived (the produce callback is still to run).
        ArrayDeque<long[]> waiting = new ArrayDeque<>(); // partition, index, observedRel
        long[] id = new long[2];
        try (var consumer = chain.targetConsumer()) {
            List<TopicPartition> partitions = AtuChain.partitions(consumer, targetTopic);
            consumer.assign(partitions);
            for (TopicPartition p : partitions) {
                consumer.seek(p, targetStart.getOrDefault(p, 0L));
            }
            long giveUp = Long.MAX_VALUE;
            while (observing || (!waiting.isEmpty() && System.nanoTime() < giveUp)) {
                if (!observing && giveUp == Long.MAX_VALUE) {
                    giveUp = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                }
                var records = consumer.poll(Duration.ofMillis(20));
                long observedRel = System.nanoTime() - anchor;
                for (var record : records) {
                    var header = record.headers().lastHeader("message-id");
                    if (header == null
                            || !chain.parse(new String(header.value(), StandardCharsets.UTF_8), id)) {
                        continue;
                    }
                    int partition = (int) id[0];
                    if (partition < 0 || partition >= intended.length) {
                        continue;
                    }
                    int index = (int) (id[1] - sourceBegin.get(new TopicPartition(sourceTopic, partition)));
                    if (index < 0 || index >= intended[partition].length()) {
                        continue;
                    }
                    if (seen[partition].get(index)) {
                        duplicates.incrementAndGet();
                        continue;
                    }
                    seen[partition].set(index);
                    distinctArrived.incrementAndGet();
                    waiting.add(new long[] { partition, index, observedRel });
                }
                resolve(waiting);
                if (!observing && records.isEmpty() && waiting.isEmpty()) {
                    break;
                }
            }
        }
    }

    private void resolve(ArrayDeque<long[]> waiting) {
        int size = waiting.size();
        for (int i = 0; i < size; i++) {
            long[] item = waiting.poll();
            long stamp = intended[(int) item[0]].get((int) item[1]);
            if (stamp == 0) {
                waiting.add(item); // the produce callback has not run yet
                continue;
            }
            long intendedRel = stamp - 1;
            Stage stage = stageOf(intendedRel);
            if (stage == null) {
                continue;
            }
            stage.arrived++;
            if (intendedRel >= stage.measureStartRel) {
                stage.arrivedInMeasure++;
                stage.latency.recordValue(Math.max(0, (item[2] - intendedRel) / 1000));
            }
        }
    }

    private Stage stageOf(long intendedRel) {
        for (int i = stages.size() - 1; i >= 0; i--) {
            if (intendedRel >= stages.get(i).startRel) {
                return stages.get(i);
            }
        }
        return null;
    }

    // --- report -------------------------------------------------------------------------------------------

    private int report(String runId) throws IOException {
        System.out.printf("%nend-to-end latency, from the intended send time to the record in %s (limit p99 <= %d ms):%n",
                targetTopic, p99LimitMs);
        System.out.printf("%12s %10s %10s %8s %8s %8s %9s %9s  %s%n", "rate (msg/s)", "produced/s", "arrived", "p50 ms",
                "p90 ms", "p99 ms", "p99.9 ms", "max ms", "result");
        long missing = totalProduced.get() - produceFailures.get() - distinctArrived.get();
        List<String> json = new ArrayList<>();
        Integer sustainable = null;
        boolean clean = missing == 0 && produceFailures.get() == 0;
        for (Stage stage : stages) {
            double seconds = measure.toMillis() / 1000.0;
            double producedPerSecond = stage.producedInMeasure.get() / seconds;
            var h = stage.latency;
            boolean pass = stage.drained && h.getTotalCount() > 0 && h.getValueAtPercentile(99) <= p99LimitMs * 1000
                    && producedPerSecond >= 0.95 * stage.rate && stage.arrivedInMeasure >= 0.999 * stage.producedInMeasure.get();
            if (pass) {
                sustainable = stage.rate;
            }
            System.out.printf("%,12d %,10.0f %,10d %8.1f %8.1f %8.1f %9.1f %9.1f  %s%n", stage.rate, producedPerSecond,
                    stage.arrivedInMeasure, ms(h, 50), ms(h, 90), ms(h, 99), ms(h, 99.9), h.getMaxValue() / 1000.0,
                    pass ? "PASS" : "FAIL");
            json.add(String.format("    {\"rate\": %d, \"producedPerSecond\": %.0f, \"producedInMeasure\": %d, "
                            + "\"arrivedInMeasure\": %d, \"drained\": %b, \"p50Ms\": %.1f, \"p90Ms\": %.1f, "
                            + "\"p99Ms\": %.1f, \"p999Ms\": %.1f, \"maxMs\": %.1f, \"pass\": %b}",
                    stage.rate, producedPerSecond, stage.producedInMeasure.get(), stage.arrivedInMeasure,
                    stage.drained, ms(h, 50), ms(h, 90), ms(h, 99), ms(h, 99.9), h.getMaxValue() / 1000.0, pass));
        }
        System.out.printf("%nloss check: %,d produced, %,d distinct arrived, %,d missing, %,d duplicate deliveries, "
                + "%,d produce failures%n", totalProduced.get(), distinctArrived.get(), missing, duplicates.get(),
                produceFailures.get());
        System.out.println(sustainable == null ? "no stage was sustainable" : "highest sustainable rate end to end: "
                + String.format("%,d", sustainable) + " messages/s");
        Files.createDirectories(resultsDir);
        Path file = resultsDir.resolve("atu-latency-" + runId + ".json");
        Files.writeString(file, "{\n  \"runId\": \"" + runId + "\",\n  \"startedAt\": \"" + Instant.now()
                + "\",\n  \"sourceBootstrapServers\": \"" + chain.bootstrapServers
                + "\",\n  \"targetBootstrapServers\": \"" + chain.targetBootstrapServers
                + "\",\n  \"p99LimitMs\": " + p99LimitMs + ",\n  \"sustainableRate\": " + sustainable
                + ",\n  \"produced\": " + totalProduced.get() + ",\n  \"distinctArrived\": " + distinctArrived.get()
                + ",\n  \"missing\": " + missing + ",\n  \"duplicateDeliveries\": " + duplicates.get()
                + ",\n  \"stages\": [\n" + String.join(",\n", json) + "\n  ]\n}\n");
        System.out.println("result written to " + file);
        return clean ? 0 : 1;
    }

    private static double ms(Histogram h, double percentile) {
        return h.getValueAtPercentile(percentile) / 1000.0;
    }
}
