package com.github.gschmutz.ingest;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import com.ceon.asset.v1.DataItem;
import com.ceon.asset.v1.Quality;
import com.github.gschmutz.ingest.proto.IngestAck;
import com.github.gschmutz.ingest.proto.IngestRequest;
import com.github.gschmutz.ingest.proto.IngestServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;

/** A client side Ingest stream that records every Ack and how the stream ended. */
final class TestStream implements StreamObserver<IngestAck> {

    final BlockingQueue<IngestAck> acks = new LinkedBlockingQueue<>();
    /** Completes normally when the server completes the stream, exceptionally when it fails it. */
    final CompletableFuture<Void> closed = new CompletableFuture<>();
    private final StreamObserver<IngestRequest> requests;

    TestStream(ManagedChannel channel) {
        this.requests = IngestServiceGrpc.newStub(channel).ingest(this);
    }

    /** A stable asset UUID for the n-th test asset. */
    static String asset(int n) {
        return UUID.nameUUIDFromBytes(("asset-" + n).getBytes(StandardCharsets.UTF_8)).toString();
    }

    void send(String messageId, String assetUuid, String value) {
        requests.onNext(IngestRequest.newBuilder().setMessageId(messageId)
                .setDataItem(DataItem.newBuilder().setAssetUuid(assetUuid).setIdx(1)
                        .setTimestamp(System.currentTimeMillis()).setValue(value).setQuality(Quality.QUALITY_GOOD)
                        .setState(1))
                .build());
    }

    void sendRaw(IngestRequest request) {
        requests.onNext(request);
    }

    void halfClose() {
        requests.onCompleted();
    }

    /** Waits for exactly {@code count} more Acks. */
    List<IngestAck> await(int count) throws InterruptedException {
        List<IngestAck> result = new ArrayList<>();
        long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
        while (result.size() < count) {
            long left = deadline - System.nanoTime();
            IngestAck ack = left <= 0 ? null : acks.poll(left, TimeUnit.NANOSECONDS);
            if (ack == null) {
                throw new AssertionError("Timed out after " + result.size() + " of " + count + " Acks");
            }
            result.add(ack);
        }
        return result;
    }

    @Override
    public void onNext(IngestAck ack) {
        acks.add(ack);
    }

    @Override
    public void onError(Throwable t) {
        closed.completeExceptionally(t);
    }

    @Override
    public void onCompleted() {
        closed.complete(null);
    }
}
