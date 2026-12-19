package com.github.gschmutz.atu;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.kafka.KafkaClientMetrics;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads the Source topic and forwards every record to the Asset Hub Proxy: one poll thread, one gRPC stream per
 * assigned partition (ADR 0007). Offsets are committed only up to what is acked or dead-lettered (ADR 0006).
 */
public final class AtuProxy implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(AtuProxy.class);

    private static final Duration IDLE_POLL = Duration.ofMillis(100);
    private static final Duration PAUSED_POLL = Duration.ofMillis(2);

    private final AtuProxyProperties properties;
    private final KafkaConsumer<byte[], byte[]> consumer;
    private final KafkaClientMetrics consumerMetrics;
    private final ManagedChannel channel;
    private final DeadLetterPublisher deadLetters;
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2, runnable -> {
        var thread = new Thread(runnable, "atu-proxy-retry");
        thread.setDaemon(true);
        return thread;
    });
    private final PartitionStream.Shared shared;
    private final DataItemMapper mapper = new DataItemMapper();

    // Only the poll thread touches these.
    private final Map<TopicPartition, PartitionStream> streams = new ConcurrentHashMap<>();
    private final Map<TopicPartition, Long> lastCommitted = new HashMap<>();

    private final Thread pollThread = new Thread(this::run, "atu-proxy-poll");
    private volatile boolean running;
    private volatile Throwable failure;

    public AtuProxy(AtuProxyProperties properties, MeterRegistry meters) {
        this.properties = properties;
        this.shared = new PartitionStream.Shared(meters);
        this.channel = ManagedChannelBuilder.forTarget(properties.target().address()).usePlaintext().build();
        this.deadLetters = new DeadLetterPublisher(properties);

        Map<String, Object> config = new HashMap<>(properties.source().consumer());
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.source().bootstrapServers());
        config.put(ConsumerConfig.GROUP_ID_CONFIG, properties.source().groupId());
        config.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        // Offsets are committed by this class after the Acks, never automatically (ADR 0006).
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        this.consumer = new KafkaConsumer<>(config);
        this.consumerMetrics = new KafkaClientMetrics(consumer);
        this.consumerMetrics.bindTo(meters);
    }

    public void start() {
        running = true;
        pollThread.start();
    }

    /** Records read but not yet acked or dead-lettered, over all partitions of this instance. */
    public int inFlight() {
        return shared.totalOpen.get();
    }

    /** False when the poll loop died, or records are un-acked and nothing completed for the stall threshold. */
    public boolean healthy() {
        if (failure != null || (running && !pollThread.isAlive())) {
            return false;
        }
        if (shared.totalOpen.get() == 0) {
            return true;
        }
        long idle = System.nanoTime() - shared.lastProgressNanos.get();
        return idle < properties.stallThreshold().toNanos();
    }

    public Throwable failure() {
        return failure;
    }

    // --- poll loop (the only thread that touches the consumer) -------------------------------------------

    private void run() {
        try {
            consumer.subscribe(List.of(properties.source().topic()), new RebalanceHandler());
            long nextCommit = System.nanoTime() + properties.commitInterval().toNanos();
            Duration pollTimeout = IDLE_POLL;
            while (running) {
                for (ConsumerRecord<byte[], byte[]> record : consumer.poll(pollTimeout)) {
                    streamFor(new TopicPartition(record.topic(), record.partition())).submit(record);
                }
                // A paused partition is only resumed here, so while one is paused poll briefly: waiting the full
                // idle timeout would cap a stream at its in-flight cap per timeout (1000 per 100 ms = 10,000/s).
                pollTimeout = applyBackpressure() ? PAUSED_POLL : IDLE_POLL;
                if (System.nanoTime() >= nextCommit) {
                    commit(new HashSet<>(streams.keySet()));
                    nextCommit = System.nanoTime() + properties.commitInterval().toNanos();
                }
            }
        } catch (Throwable t) {
            failure = t;
            log.error("The poll loop failed; the ATU Proxy is stopping", t);
        } finally {
            shutdown();
        }
    }

    private PartitionStream streamFor(TopicPartition partition) {
        return streams.computeIfAbsent(partition, tp -> new PartitionStream(tp, properties, channel, mapper,
                deadLetters, scheduler, shared));
    }

    /**
     * Stops reading a partition whose stream is full (the per-stream in-flight cap) until Acks free slots.
     *
     * @return whether any partition is paused afterwards
     */
    private boolean applyBackpressure() {
        Set<TopicPartition> paused = consumer.paused();
        List<TopicPartition> toPause = new ArrayList<>();
        List<TopicPartition> toResume = new ArrayList<>();
        for (var entry : streams.entrySet()) {
            boolean full = entry.getValue().inFlight() >= properties.target().maxInFlight();
            boolean isPaused = paused.contains(entry.getKey());
            if (full && !isPaused) {
                toPause.add(entry.getKey());
            } else if (!full && isPaused) {
                toResume.add(entry.getKey());
            }
        }
        if (!toPause.isEmpty()) {
            consumer.pause(toPause);
        }
        if (!toResume.isEmpty()) {
            consumer.resume(toResume);
        }
        return paused.size() + toPause.size() - toResume.size() > 0;
    }

    private void commit(Set<TopicPartition> partitions) {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (TopicPartition partition : partitions) {
            PartitionStream stream = streams.get(partition);
            if (stream == null) {
                continue;
            }
            long offset = stream.commitOffset();
            if (offset >= 0 && offset > lastCommitted.getOrDefault(partition, -1L)) {
                offsets.put(partition, new OffsetAndMetadata(offset));
            }
        }
        if (offsets.isEmpty()) {
            return;
        }
        try {
            consumer.commitSync(offsets);
            offsets.forEach((partition, offset) -> lastCommitted.put(partition, offset.offset()));
        } catch (RebalanceInProgressException | CommitFailedException e) {
            log.warn("Commit skipped, the next one will cover it: {}", e.toString());
        }
    }

    private final class RebalanceHandler implements ConsumerRebalanceListener {

        @Override
        public void onPartitionsAssigned(java.util.Collection<TopicPartition> partitions) {
            partitions.forEach(AtuProxy.this::streamFor);
        }

        @Override
        public void onPartitionsRevoked(java.util.Collection<TopicPartition> partitions) {
            release(partitions, true);
        }

        @Override
        public void onPartitionsLost(java.util.Collection<TopicPartition> partitions) {
            release(partitions, false);
        }
    }

    /**
     * Gives up partitions: waits (bounded) for their outstanding Acks, commits what is done, closes the streams.
     * What is still open is read again by the next owner, so duplicates are possible (ADR 0006).
     */
    private void release(java.util.Collection<TopicPartition> partitions, boolean graceful) {
        long deadline = System.nanoTime() + properties.drainTimeout().toNanos();
        Set<TopicPartition> released = new HashSet<>();
        for (TopicPartition partition : partitions) {
            PartitionStream stream = streams.get(partition);
            if (stream == null) {
                continue;
            }
            if (graceful) {
                try {
                    if (!stream.drain(Duration.ofNanos(Math.max(0, deadline - System.nanoTime())))) {
                        log.warn("{} still has {} un-acked records; they will be read again", partition,
                                stream.inFlight());
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            released.add(partition);
        }
        if (graceful) {
            commit(released);
        }
        for (TopicPartition partition : released) {
            streams.remove(partition).close();
            lastCommitted.remove(partition);
        }
    }

    private void shutdown() {
        try {
            if (failure == null) {
                release(new HashSet<>(streams.keySet()), true);
            } else {
                streams.values().forEach(PartitionStream::close);
                streams.clear();
            }
        } catch (RuntimeException e) {
            log.warn("Error while draining: {}", e.toString());
        } finally {
            consumerMetrics.close();
            consumer.close();
            deadLetters.close();
            scheduler.shutdownNow();
            channel.shutdown();
            try {
                channel.awaitTermination(2, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            channel.shutdownNow();
        }
    }

    /** Stops reading, drains outstanding Acks (bounded), commits, and releases every resource. */
    @Override
    public void close() {
        if (!running && !pollThread.isAlive()) {
            return;
        }
        running = false;
        try {
            pollThread.join(properties.drainTimeout().toMillis() + 15_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
