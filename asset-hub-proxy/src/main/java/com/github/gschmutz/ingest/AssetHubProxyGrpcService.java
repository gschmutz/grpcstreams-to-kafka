package com.github.gschmutz.ingest;

import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.github.gschmutz.ingest.proto.IngestAck;
import com.github.gschmutz.ingest.proto.IngestRequest;
import com.github.gschmutz.ingest.proto.IngestServiceGrpc;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

/**
 * The Ingest Service. Every message gets exactly one Ack, sent only after Kafka confirmed it (ADR 0001).
 * Inbound flow control is manual: a stream is asked for the next message only while its number of
 * un-acked messages is under the limit (ADR 0005).
 */
@Service
public class AssetHubProxyGrpcService extends IngestServiceGrpc.IngestServiceImplBase {

    private static final Logger log = LoggerFactory.getLogger(AssetHubProxyGrpcService.class);

    private final AbstractKafkaPublisher publisher;
    private final TopicRouter router;
    private final AssetHubProxyProperties properties;
    private final MeterRegistry meters;
    private final Timer ackLatency;
    private final AtomicInteger totalInFlight = new AtomicInteger();
    private final Set<Stream> streams = ConcurrentHashMap.newKeySet();
    private volatile boolean draining;

    public AssetHubProxyGrpcService(AbstractKafkaPublisher publisher, TopicRouter router, AssetHubProxyProperties properties,
            MeterRegistry meters) {
        this.publisher = publisher;
        this.router = router;
        this.properties = properties;
        this.meters = meters;
        this.ackLatency = Timer.builder("ingest.ack.latency").description("Receive to Kafka-confirmed Ack")
                .publishPercentileHistogram().register(meters);
        meters.gauge("ingest.inflight", totalInFlight);
        meters.gauge("ingest.streams.active", streams, Set::size);
    }

    @Override
    public StreamObserver<IngestRequest> ingest(StreamObserver<IngestAck> responseObserver) {
        var call = (ServerCallStreamObserver<IngestAck>) responseObserver;
        if (draining) {
            call.onError(Status.UNAVAILABLE.withDescription("Service is shutting down").asRuntimeException());
            return new StreamObserver<>() {
                public void onNext(IngestRequest value) { }
                public void onError(Throwable t) { }
                public void onCompleted() { }
            };
        }
        call.disableAutoInboundFlowControl();
        var stream = new Stream(call);
        streams.add(stream);
        call.setOnCancelHandler(stream::cancelled);
        call.request(properties.maxInFlight());
        return stream;
    }

    private final class Stream implements StreamObserver<IngestRequest> {

        private final ServerCallStreamObserver<IngestAck> call;
        private final AtomicInteger inFlight = new AtomicInteger();
        private volatile boolean inputDone;
        private boolean finished; // guarded by this

        Stream(ServerCallStreamObserver<IngestAck> call) {
            this.call = call;
        }

        @Override
        public void onNext(IngestRequest request) {
            meters.counter("ingest.messages.received").increment();
            String id = request.getMessageId();
            if (id.isEmpty()) {
                reject(id, "message_id is required");
                return;
            }
            var field = payloadField(request);
            if (field == null) {
                reject(id, "no payload set");
                return;
            }
            var message = (Message) request.getField(field);
            Optional<String> topic = router.topicFor(message);
            if (topic.isEmpty()) {
                reject(id, "no topic mapped for " + message.getDescriptorForType().getFullName());
                return;
            }
            inFlight.incrementAndGet();
            totalInFlight.incrementAndGet();
            long start = System.nanoTime();
            try {
                publisher.send(topic.get(), router.keyFor(message), message, id, (metadata, error) -> {
                    ackLatency.record(System.nanoTime() - start, TimeUnit.NANOSECONDS);
                    if (error == null) {
                        completed(IngestAck.newBuilder().setMessageId(id).setStatus(IngestAck.Status.OK)
                                .setPartition(metadata.partition()).setOffset(metadata.offset()).build());
                    } else {
                        completed(kafkaError(id, error));
                    }
                });
            } catch (RuntimeException | LinkageError e) {
                // Could not even be handed to the producer, for example serialization or schema registration failure.
                completed(kafkaError(id, e));
            }
        }

        private FieldDescriptor payloadField(IngestRequest request) {
            var oneof = IngestRequest.getDescriptor().getOneofs().get(0);
            return request.getOneofFieldDescriptor(oneof);
        }

        private IngestAck kafkaError(String id, Throwable error) {
            log.warn("Kafka rejected message {}: {}", id, error.toString());
            return IngestAck.newBuilder().setMessageId(id).setStatus(IngestAck.Status.KAFKA_ERROR)
                    .setError(String.valueOf(error.getMessage())).build();
        }

        private void reject(String id, String reason) {
            inFlight.incrementAndGet();
            totalInFlight.incrementAndGet();
            completed(IngestAck.newBuilder().setMessageId(id).setStatus(IngestAck.Status.INVALID_REQUEST)
                    .setError(reason).build());
        }

        /** A message is done (stored, or finally failed): Ack it and ask the client for the next one. */
        private void completed(IngestAck ack) {
            meters.counter("ingest.acks", "status", ack.getStatus().name()).increment();
            synchronized (this) {
                if (!finished && !call.isCancelled()) {
                    call.onNext(ack);
                }
            }
            inFlight.decrementAndGet();
            totalInFlight.decrementAndGet();
            if (!draining && !inputDone && !call.isCancelled()) {
                call.request(1);
            }
            completeIfDone();
        }

        @Override
        public void onCompleted() {
            inputDone = true;
            completeIfDone();
        }

        @Override
        public void onError(Throwable t) {
            log.debug("Client stream failed: {}", t.toString());
            cancelled();
        }

        void cancelled() {
            streams.remove(this);
        }

        private synchronized void completeIfDone() {
            if (inputDone && inFlight.get() == 0 && !finished) {
                finished = true;
                streams.remove(this);
                if (!call.isCancelled()) {
                    call.onCompleted();
                }
            }
        }

        synchronized void closeUnavailable() {
            if (!finished) {
                finished = true;
                streams.remove(this);
                if (!call.isCancelled()) {
                    call.onError(Status.UNAVAILABLE.withDescription("Service is shutting down; reconnect and "
                            + "resend un-acked messages").asRuntimeException());
                }
            }
        }
    }

    // --- graceful drain (Q12) -------------------------------------------------------------------------

    /**
     * Stop reading, wait (bounded) for pending Acks, flush, then tell clients to reconnect. Runs on
     * {@link ContextClosedEvent}, which is published before any lifecycle bean (including the gRPC server,
     * which already uses the highest lifecycle phase) is stopped.
     */
    @EventListener(ContextClosedEvent.class)
    public void drain() {
        draining = true;
        long deadline = System.nanoTime() + properties.drainTimeout().toNanos();
        while (totalInFlight.get() > 0 && System.nanoTime() < deadline) {
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        publisher.flush();
        log.info("Drain finished with {} message(s) still un-acked; closing {} stream(s)", totalInFlight.get(),
                streams.size());
        streams.forEach(Stream::closeUnavailable);
    }
}
