package com.github.gschmutz.atu;

import java.time.Duration;
import java.util.TreeMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.github.gschmutz.ingest.proto.IngestAck;
import com.github.gschmutz.ingest.proto.IngestRequest;
import com.github.gschmutz.ingest.proto.IngestServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The records of one source partition, sent over one Ingest stream in read order (ADR 0007). Every record stays
 * open until the Asset Hub Proxy acked it OK or it was written to the dead-letter topic; {@link #commitOffset()}
 * is the offset below which everything is done (ADR 0006). A broken stream or a KAFKA_ERROR Ack restarts the stream
 * with backoff and resends every open record in its original order.
 */
final class PartitionStream {

    /** State shared by all streams of one ATU Proxy. */
    static final class Shared {
        final MeterRegistry meters;
        final AtomicInteger totalOpen = new AtomicInteger();
        final AtomicLong lastProgressNanos = new AtomicLong(System.nanoTime());
        final Timer ackLatency;

        Shared(MeterRegistry meters) {
            this.meters = meters;
            this.ackLatency = Timer.builder("atu.ack.latency").description("Read from the source topic to OK Ack")
                    .publishPercentileHistogram().register(meters);
            meters.gauge("atu.inflight", totalOpen);
        }

        void progress() {
            lastProgressNanos.set(System.nanoTime());
        }
    }

    private static final Logger log = LoggerFactory.getLogger(PartitionStream.class);

    private static final class Entry {
        final ConsumerRecord<byte[], byte[]> record;
        final String id;
        final long startNanos = System.nanoTime();
        /** Null once the record goes to the dead-letter topic: it is no longer sent to the Asset Hub Proxy. */
        volatile IngestRequest request;

        Entry(ConsumerRecord<byte[], byte[]> record, String id, IngestRequest request) {
            this.record = record;
            this.id = id;
            this.request = request;
        }
    }

    private final TopicPartition partition;
    private final AtuProxyProperties properties;
    private final ManagedChannel channel;
    private final DataItemMapper mapper;
    private final DeadLetterPublisher deadLetters;
    private final ScheduledExecutorService scheduler;
    private final Shared shared;

    private final Object lock = new Object();
    private final TreeMap<Long, Entry> entries = new TreeMap<>(); // guarded by lock
    private final OffsetWatermark watermark = new OffsetWatermark(); // guarded by lock
    private StreamObserver<IngestRequest> requests; // guarded by lock; null while disconnected
    private int generation; // guarded by lock
    private boolean closed; // guarded by lock
    private boolean reconnectScheduled; // guarded by lock
    private Duration backoff; // guarded by lock

    PartitionStream(TopicPartition partition, AtuProxyProperties properties, ManagedChannel channel,
            DataItemMapper mapper, DeadLetterPublisher deadLetters, ScheduledExecutorService scheduler,
            Shared shared) {
        this.partition = partition;
        this.properties = properties;
        this.channel = channel;
        this.mapper = mapper;
        this.deadLetters = deadLetters;
        this.scheduler = scheduler;
        this.shared = shared;
        this.backoff = properties.target().backoffInitial();
        synchronized (lock) {
            connect();
        }
    }

    /** Called from the poll thread, in offset order. */
    void submit(ConsumerRecord<byte[], byte[]> record) {
        String id = MessageIds.of(properties.source().clusterName(), record.topic(), record.partition(),
                record.offset());
        IngestRequest request = null;
        String problem = null;
        try {
            request = IngestRequest.newBuilder().setMessageId(id).setDataItem(mapper.map(record.value())).build();
        } catch (InvalidMessageException e) {
            problem = e.getMessage();
        }
        var entry = new Entry(record, id, request);
        synchronized (lock) {
            if (shared.totalOpen.getAndIncrement() == 0) {
                shared.progress();
            }
            entries.put(record.offset(), entry);
            watermark.opened(record.offset());
            if (request != null && requests != null) {
                requests.onNext(request); // otherwise it is sent when the stream (re)connects
            }
        }
        if (problem != null) {
            deadLetter(entry, problem);
        }
    }

    /** The offset to commit for this partition (everything below it is done), or -1 when nothing was read yet. */
    long commitOffset() {
        synchronized (lock) {
            return watermark.commitOffset();
        }
    }

    int inFlight() {
        synchronized (lock) {
            return watermark.openCount();
        }
    }

    /** Waits until every open record is done; false when the timeout passed first. */
    boolean drain(Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        synchronized (lock) {
            while (!entries.isEmpty()) {
                long left = deadline - System.nanoTime();
                if (left <= 0) {
                    return false;
                }
                TimeUnit.NANOSECONDS.timedWait(lock, left);
            }
            return true;
        }
    }

    /** Closes the stream. Records still open are not committed and are read again by whoever owns the partition. */
    void close() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            if (requests != null) {
                if (entries.isEmpty()) {
                    requests.onCompleted();
                } else {
                    cancel(requests, "closing");
                }
                requests = null;
            }
            shared.totalOpen.addAndGet(-entries.size());
            entries.clear();
        }
    }

    // --- stream handling --------------------------------------------------------------------------------

    /** Opens a stream and resends every open record in order. Call with the lock held. */
    private void connect() {
        generation++;
        requests = IngestServiceGrpc.newStub(channel).ingest(new AckObserver(generation));
        for (Entry entry : entries.values()) {
            if (entry.request != null) {
                requests.onNext(entry.request);
            }
        }
    }

    private void restart(int failedGeneration, String reason) {
        Duration delay;
        synchronized (lock) {
            if (closed || failedGeneration != generation || reconnectScheduled || requests == null) {
                return;
            }
            cancel(requests, "restarting");
            requests = null;
            reconnectScheduled = true;
            delay = backoff;
            backoff = backoff.multipliedBy(2).compareTo(properties.target().backoffMax()) > 0
                    ? properties.target().backoffMax() : backoff.multipliedBy(2);
        }
        shared.meters.counter("atu.stream.restarts").increment();
        log.warn("Stream for {} restarts in {} ms: {}", partition, delay.toMillis(), reason);
        try {
            scheduler.schedule(this::reconnect, delay.toMillis(), TimeUnit.MILLISECONDS);
        } catch (RuntimeException e) {
            log.debug("Not reconnecting {}: {}", partition, e.toString());
        }
    }

    private void reconnect() {
        synchronized (lock) {
            reconnectScheduled = false;
            if (!closed) {
                connect();
            }
        }
    }

    private static void cancel(StreamObserver<IngestRequest> requests, String why) {
        ((ClientCallStreamObserver<IngestRequest>) requests).cancel(why, null);
    }

    private final class AckObserver implements StreamObserver<IngestAck> {

        private final int streamGeneration;

        AckObserver(int streamGeneration) {
            this.streamGeneration = streamGeneration;
        }

        @Override
        public void onNext(IngestAck ack) {
            handleAck(streamGeneration, ack);
        }

        @Override
        public void onError(Throwable t) {
            restart(streamGeneration, t.toString());
        }

        @Override
        public void onCompleted() {
            restart(streamGeneration, "the server completed the stream");
        }
    }

    private void handleAck(int ackGeneration, IngestAck ack) {
        long offset;
        try {
            offset = MessageIds.offsetOf(ack.getMessageId());
        } catch (RuntimeException e) {
            log.warn("Ack for an unknown message id '{}' ignored", ack.getMessageId());
            return;
        }
        switch (ack.getStatus()) {
            case OK -> {
                Entry entry = complete(offset);
                if (entry != null) {
                    shared.ackLatency.record(System.nanoTime() - entry.startNanos, TimeUnit.NANOSECONDS);
                    shared.meters.counter("atu.forwarded").increment();
                }
                synchronized (lock) {
                    backoff = properties.target().backoffInitial();
                }
            }
            case INVALID_REQUEST -> {
                Entry entry;
                synchronized (lock) {
                    entry = entries.get(offset);
                    if (entry == null || entry.request == null) {
                        return;
                    }
                    entry.request = null;
                }
                deadLetter(entry, "INVALID_REQUEST: " + ack.getError());
            }
            default -> restart(ackGeneration, "Ack " + ack.getStatus() + " for " + ack.getMessageId() + ": "
                    + ack.getError());
        }
    }

    /** A record is done (acked OK or dead-lettered): it no longer holds back the commit. */
    private Entry complete(long offset) {
        synchronized (lock) {
            Entry entry = entries.remove(offset);
            if (entry != null) {
                watermark.done(offset);
                shared.totalOpen.decrementAndGet();
                shared.progress();
                lock.notifyAll();
            }
            return entry;
        }
    }

    private void deadLetter(Entry entry, String reason) {
        log.warn("Dead-lettering {}: {}", entry.id, reason);
        deadLetters.send(entry.record, entry.id, reason).whenComplete((ok, error) -> {
            if (error == null) {
                shared.meters.counter("atu.deadlettered").increment();
                complete(entry.record.offset());
                return;
            }
            log.error("Dead-letter write for {} failed, retrying: {}", entry.id, error.toString());
            synchronized (lock) {
                if (closed) {
                    return; // not committed, so the record is read again
                }
            }
            try {
                scheduler.schedule(() -> deadLetter(entry, reason), 1, TimeUnit.SECONDS);
            } catch (RuntimeException e) {
                log.debug("Not retrying the dead-letter write of {}: {}", entry.id, e.toString());
            }
        });
    }
}
