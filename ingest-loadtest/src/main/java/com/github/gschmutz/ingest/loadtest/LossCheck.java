package com.github.gschmutz.ingest.loadtest;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;

/**
 * Proves the no-loss claim after a run: reads back what the run added to the topic and checks, by message id,
 * that every message acked OK is stored exactly once. Only the headers are read (values stay opaque bytes), so the
 * Schema Registry is not needed.
 */
final class LossCheck {

    /** The outcome, in message counts over all stages. */
    record Report(long ackedOk, long storedForRun, long ackedButMissing, long duplicated, long storedButNotAcked) {
        boolean clean() {
            return ackedButMissing == 0 && duplicated == 0;
        }
    }

    private final String bootstrapServers;
    private final String topic;
    private Map<TopicPartition, Long> startOffsets;

    LossCheck(String bootstrapServers, String topic) {
        this.bootstrapServers = bootstrapServers;
        this.topic = topic;
    }

    /** Remembers where the topic ends now, so the check only reads what the run wrote. */
    void snapshotStart() {
        try (var consumer = consumer()) {
            List<TopicPartition> partitions = partitions(consumer);
            startOffsets = new HashMap<>(consumer.endOffsets(partitions));
        }
    }

    Report verify(String runId, List<StageResult> stages) {
        Map<String, BitSet> acked = new HashMap<>();
        Map<String, Long> sentCounts = new HashMap<>();
        for (StageResult stage : stages) {
            for (var ledger : stage.ledgers()) {
                acked.put(ledger.idPrefix(), ledger.okAcked());
                sentCounts.put(ledger.idPrefix(), ledger.sent());
            }
        }
        Map<String, BitSet> seen = new HashMap<>();
        Map<String, BitSet> duplicated = new HashMap<>();
        long stored = 0;

        try (var consumer = consumer()) {
            List<TopicPartition> partitions = partitions(consumer);
            consumer.assign(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            for (TopicPartition p : partitions) {
                consumer.seek(p, startOffsets.getOrDefault(p, 0L));
            }
            long deadline = System.nanoTime() + Duration.ofMinutes(10).toNanos();
            while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))
                    && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    var header = record.headers().lastHeader("message-id");
                    if (header == null) {
                        continue;
                    }
                    String id = new String(header.value(), StandardCharsets.UTF_8);
                    if (!id.startsWith(runId + "-")) {
                        continue;
                    }
                    int cut = id.lastIndexOf('-') + 1;
                    String prefix = id.substring(0, cut);
                    int seq = Integer.parseInt(id.substring(cut));
                    stored++;
                    if (seen.computeIfAbsent(prefix, k -> new BitSet()).get(seq)) {
                        duplicated.computeIfAbsent(prefix, k -> new BitSet()).set(seq);
                    }
                    seen.get(prefix).set(seq);
                }
            }
        }

        long ackedOk = 0;
        long missing = 0;
        long storedNotAcked = 0;
        for (var entry : acked.entrySet()) {
            BitSet ok = entry.getValue();
            BitSet stream = seen.getOrDefault(entry.getKey(), new BitSet());
            ackedOk += ok.cardinality();
            BitSet lost = (BitSet) ok.clone();
            lost.andNot(stream);
            missing += lost.cardinality();
            BitSet extra = (BitSet) stream.clone();
            extra.andNot(ok);
            storedNotAcked += extra.cardinality();
        }
        long dups = duplicated.values().stream().mapToLong(BitSet::cardinality).sum();
        return new Report(ackedOk, stored, missing, dups, storedNotAcked);
    }

    private KafkaConsumer<String, byte[]> consumer() {
        return new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.GROUP_ID_CONFIG, "loadtest-" + System.nanoTime(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5000));
    }

    private List<TopicPartition> partitions(KafkaConsumer<String, byte[]> consumer) {
        return consumer.partitionsFor(topic).stream().map(p -> new TopicPartition(topic, p.partition())).toList();
    }
}
