package com.github.gschmutz.atu;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;

import com.github.gschmutz.ingest.proto.IngestAck;
import com.github.gschmutz.ingest.proto.IngestRequest;
import com.github.gschmutz.ingest.proto.IngestServiceGrpc;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;

/** A stand-in for the Asset Hub Proxy whose answers the test decides. */
final class FakeIngestServer implements AutoCloseable {

    enum Reaction { OK, KAFKA_ERROR, INVALID_REQUEST, HOLD, BREAK }

    /** Every request seen, over all streams, in arrival order. */
    final List<IngestRequest> received = new CopyOnWriteArrayList<>();
    final AtomicInteger streamsOpened = new AtomicInteger();

    private final AtomicLong offsets = new AtomicLong();
    private final List<Held> held = new ArrayList<>();
    private final Server server;
    private volatile BiFunction<IngestRequest, Integer, Reaction> behavior = (request, stream) -> Reaction.OK;

    private record Held(StreamObserver<IngestAck> out, String id) {
    }

    FakeIngestServer() throws IOException {
        this(0);
    }

    /** Listens on the given port (0 for any free one), so a test can bring "the Asset Hub Proxy" back. */
    FakeIngestServer(int port) throws IOException {
        this.server = ServerBuilder.forPort(port).addService(new IngestServiceGrpc.IngestServiceImplBase() {
            @Override
            public StreamObserver<IngestRequest> ingest(StreamObserver<IngestAck> out) {
                int stream = streamsOpened.incrementAndGet();
                return new StreamObserver<>() {
                    private boolean broken;

                    @Override
                    public void onNext(IngestRequest request) {
                        if (broken) {
                            return;
                        }
                        received.add(request);
                        switch (behavior.apply(request, stream)) {
                            case OK -> send(out, request.getMessageId(), IngestAck.Status.OK, "");
                            case KAFKA_ERROR -> send(out, request.getMessageId(), IngestAck.Status.KAFKA_ERROR,
                                    "broker unavailable");
                            case INVALID_REQUEST -> send(out, request.getMessageId(),
                                    IngestAck.Status.INVALID_REQUEST, "no topic mapped");
                            case HOLD -> {
                                synchronized (held) {
                                    held.add(new Held(out, request.getMessageId()));
                                }
                            }
                            case BREAK -> {
                                broken = true;
                                out.onError(Status.UNAVAILABLE.withDescription("test: stream broken")
                                        .asRuntimeException());
                            }
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                    }

                    @Override
                    public void onCompleted() {
                        synchronized (out) {
                            if (!broken) {
                                out.onCompleted();
                            }
                        }
                    }
                };
            }
        }).build().start();
    }

    /** Decides, per request and stream number (1 is the first stream), what the server answers. */
    void behave(BiFunction<IngestRequest, Integer, Reaction> behavior) {
        this.behavior = behavior;
    }

    /** Acks OK every request that was held back. */
    void releaseHeld() {
        List<Held> toRelease;
        synchronized (held) {
            toRelease = new ArrayList<>(held);
            held.clear();
        }
        toRelease.forEach(h -> send(h.out, h.id, IngestAck.Status.OK, ""));
    }

    int port() {
        return server.getPort();
    }

    List<String> receivedIds() {
        return received.stream().map(IngestRequest::getMessageId).toList();
    }

    private void send(StreamObserver<IngestAck> out, String id, IngestAck.Status status, String error) {
        var ack = IngestAck.newBuilder().setMessageId(id).setStatus(status).setError(error)
                .setPartition(0).setOffset(offsets.getAndIncrement()).build();
        synchronized (out) {
            try {
                out.onNext(ack);
            } catch (RuntimeException e) {
                // the client already went away
            }
        }
    }

    @Override
    public void close() {
        server.shutdownNow();
    }
}
