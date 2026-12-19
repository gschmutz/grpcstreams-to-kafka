package com.github.gschmutz.ingest.loadtest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;

import com.github.gschmutz.ingest.proto.IngestAck;
import com.github.gschmutz.ingest.proto.IngestRequest;
import com.github.gschmutz.ingest.proto.IngestServiceGrpc;
import com.ceon.asset.v1.DataItem;
import io.grpc.ManagedChannel;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import org.HdrHistogram.Histogram;
import org.HdrHistogram.Recorder;

/**
 * Runs one stage on fresh streams. Latency is measured from the <em>intended</em> send time, so a service that
 * falls behind shows up as latency even when the client could not send on schedule (no coordinated omission).
 */
final class StageRunner {

    private static final long HIGHEST_TRACKABLE_MICROS = Duration.ofMinutes(10).toNanos() / 1000;

    private final List<ManagedChannel> channels;
    private final int streams;
    private final int window;
    private final DataItem[] events;
    private final String runId;
    private final boolean telemetry;

    StageRunner(List<ManagedChannel> channels, int streams, int window, int payloadBytes, int keys, String runId,
            boolean compressiblePayload, boolean telemetry) {
        this.telemetry = telemetry;
        this.channels = channels;
        this.streams = streams;
        this.window = window;
        this.runId = runId;
        this.events = new DataItem[keys];
        var random = new java.util.Random(42);
        String repeated = "x".repeat(payloadBytes);
        for (int i = 0; i < keys; i++) {
            // Random text per key, so compression cannot collapse it (the value field is a UTF-8 string).
            String payload = compressiblePayload ? repeated : randomText(random, payloadBytes);
            String asset = java.util.UUID.nameUUIDFromBytes(("asset-" + i).getBytes(java.nio.charset.StandardCharsets.UTF_8))
                    .toString();
            events[i] = DataItem.newBuilder().setAssetUuid(asset).setIdx(1).setTimestamp(0).setValue(payload)
                    .setQuality(1).setState(1).build();
        }
    }

    private static final String ALPHABET =
            "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/";

    private static String randomText(java.util.Random random, int length) {
        var text = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            text.append(ALPHABET.charAt(random.nextInt(ALPHABET.length())));
        }
        return text.toString();
    }

    /** A telemetry-like item for the asset of {@code template}: a few fields change with every message. */
    static DataItem telemetryItem(DataItem template) {
        var random = java.util.concurrent.ThreadLocalRandom.current();
        long now = System.currentTimeMillis();
        return DataItem.newBuilder().setAssetUuid(template.getAssetUuid()).setIdx(random.nextInt(1, 1000))
                .setValue(String.format(java.util.Locale.ROOT, "%.3f", random.nextDouble(0, 100)))
                .setTimestamp(now - random.nextInt(0, 50)).setIngestion(now + random.nextInt(0, 50))
                .setQuality(1).setState(1).setCfgId(23).build();
    }

    StageResult run(StageSpec spec) throws InterruptedException {
        long start = System.nanoTime() + Duration.ofMillis(300).toNanos();
        long measureStart = start + spec.warmup().toNanos();
        long end = measureStart + spec.measure().toNanos();
        var shared = new Shared(spec, measureStart, end);

        List<LoadStream> all = new ArrayList<>();
        for (int i = 0; i < streams; i++) {
            all.add(new LoadStream(shared, i, start));
        }
        List<Thread> senders = new ArrayList<>();
        for (LoadStream stream : all) {
            Thread t = Thread.ofPlatform().name("sender-" + stream.index).start(stream::sendLoop);
            senders.add(t);
        }
        for (Thread t : senders) {
            t.join();
        }
        long drainDeadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        for (LoadStream stream : all) {
            stream.finish(drainDeadline);
        }

        long sent = 0;
        long unacked = 0;
        List<StageResult.StreamLedger> ledgers = new ArrayList<>();
        for (LoadStream stream : all) {
            sent += stream.sent;
            unacked += stream.sent - stream.ok - stream.error;
            ledgers.add(new StageResult.StreamLedger(stream.prefix, stream.sent, stream.okAcked));
        }
        Histogram latency = shared.latency.getIntervalHistogram();
        double seconds = spec.measure().toNanos() / 1e9;
        return new StageResult(spec, sent, shared.okAcks.sum(), shared.errorAcks.sum(), shared.streamErrors.sum(),
                unacked, shared.measuredAcks.sum(), shared.measuredAcks.sum() / seconds,
                latency.getTotalCount() == 0 ? 0 : latency.getValueAtPercentile(50),
                latency.getTotalCount() == 0 ? 0 : latency.getValueAtPercentile(99),
                latency.getTotalCount() == 0 ? 0 : latency.getValueAtPercentile(99.9),
                latency.getTotalCount() == 0 ? 0 : latency.getMaxValue(),
                List.copyOf(shared.errorSamples), ledgers);
    }

    private static final class Shared {
        final StageSpec spec;
        final long measureStart;
        final long end;
        final Recorder latency = new Recorder(HIGHEST_TRACKABLE_MICROS, 3);
        final LongAdder okAcks = new LongAdder();
        final LongAdder errorAcks = new LongAdder();
        final LongAdder streamErrors = new LongAdder();
        final LongAdder measuredAcks = new LongAdder();
        final List<String> errorSamples = java.util.Collections.synchronizedList(new ArrayList<>());

        Shared(StageSpec spec, long measureStart, long end) {
            this.spec = spec;
            this.measureStart = measureStart;
            this.end = end;
        }
    }

    private final class LoadStream implements ClientResponseObserver<IngestRequest, IngestAck> {

        final Shared shared;
        final int index;
        final String prefix;
        final long start;
        final long intervalNanos;
        final BitSet okAcked = new BitSet();
        final CountDownLatch finished = new CountDownLatch(1);
        final Semaphore inFlight = new Semaphore(window);
        final AtomicLongArray sendTimes = new AtomicLongArray(window);
        volatile ClientCallStreamObserver<IngestRequest> requests;
        volatile boolean failed;
        volatile long sent; // written by the sender thread only
        volatile long ok;
        volatile long error;

        LoadStream(Shared shared, int index, long start) {
            this.shared = shared;
            this.index = index;
            this.prefix = runId + "-" + shared.spec.number() + "-" + index + "-";
            this.intervalNanos = shared.spec.mode() == StageSpec.Mode.OPEN
                    ? (long) (1e9 * streams / shared.spec.targetRate()) : 0;
            // Stagger the streams so they do not all fire in the same instant.
            this.start = start + (intervalNanos == 0 ? 0 : index * intervalNanos / streams);
            ManagedChannel channel = channels.get(index % channels.size());
            IngestServiceGrpc.newStub(channel).ingest(this);
        }

        @Override
        public void beforeStart(ClientCallStreamObserver<IngestRequest> requestStream) {
            this.requests = requestStream;
        }

        void sendLoop() {
            // beforeStart ran inside newStub(...).ingest(this) in the constructor, so requests is set.
            if (shared.spec.mode() == StageSpec.Mode.OPEN) {
                for (long seq = 0; !failed; seq++) {
                    long intended = start + seq * intervalNanos;
                    if (intended >= shared.end) {
                        break;
                    }
                    long now;
                    while ((now = System.nanoTime()) < intended) {
                        long wait = intended - now;
                        if (wait > 200_000) {
                            LockSupport.parkNanos(wait - 100_000);
                        } else {
                            Thread.onSpinWait();
                        }
                    }
                    if (!awaitReady()) {
                        break;
                    }
                    send(seq);
                }
            } else {
                while (!failed && System.nanoTime() < shared.end) {
                    try {
                        if (!inFlight.tryAcquire(100, TimeUnit.MILLISECONDS)) {
                            continue;
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (!awaitReady()) {
                        break;
                    }
                    long seq = sent;
                    sendTimes.set((int) (seq % window), System.nanoTime());
                    send(seq);
                }
            }
        }

        /** Waits for gRPC flow control to let us write; gives up when the service has stalled for too long. */
        private boolean awaitReady() {
            long giveUp = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            while (!requests.isReady()) {
                if (failed || System.nanoTime() > giveUp) {
                    return false;
                }
                LockSupport.parkNanos(20_000);
            }
            return true;
        }

        private void send(long seq) {
            var request = IngestRequest.newBuilder()
                    .setMessageId(prefix + seq)
                    .setDataItem(telemetry ? telemetryItem(events[(int) ((seq + index) % events.length)])
                            : events[(int) ((seq + index) % events.length)])
                    .build();
            requests.onNext(request);
            sent = seq + 1;
        }

        /** Half-closes and waits for the remaining Acks; cancels the stream if they do not arrive in time. */
        void finish(long deadlineNanos) throws InterruptedException {
            if (!failed) {
                requests.onCompleted();
            }
            long left = Math.max(0, deadlineNanos - System.nanoTime());
            if (!finished.await(left, TimeUnit.NANOSECONDS)) {
                requests.cancel("load client gave up waiting for Acks", null);
                finished.await(5, TimeUnit.SECONDS);
            }
        }

        @Override
        public void onNext(IngestAck ack) {
            long now = System.nanoTime();
            long seq = Long.parseLong(ack.getMessageId().substring(prefix.length()));
            long intended = shared.spec.mode() == StageSpec.Mode.OPEN
                    ? start + seq * intervalNanos : sendTimes.get((int) (seq % window));
            if (shared.spec.mode() == StageSpec.Mode.CLOSED) {
                inFlight.release();
            }
            if (ack.getStatus() == IngestAck.Status.OK) {
                ok++;
                shared.okAcks.increment();
                synchronized (okAcked) {
                    okAcked.set((int) seq);
                }
                if (intended >= shared.measureStart && intended < shared.end) {
                    shared.latency.recordValue(Math.min(HIGHEST_TRACKABLE_MICROS, Math.max(1, (now - intended) / 1000)));
                    shared.measuredAcks.increment();
                }
            } else {
                error++;
                shared.errorAcks.increment();
                if (shared.errorSamples.size() < 5) {
                    shared.errorSamples.add(ack.getStatus() + ": " + ack.getError());
                }
            }
        }

        @Override
        public void onError(Throwable t) {
            failed = true;
            shared.streamErrors.increment();
            if (shared.errorSamples.size() < 5) {
                shared.errorSamples.add("stream " + index + " failed: " + t);
            }
            finished.countDown();
        }

        @Override
        public void onCompleted() {
            finished.countDown();
        }
    }
}
