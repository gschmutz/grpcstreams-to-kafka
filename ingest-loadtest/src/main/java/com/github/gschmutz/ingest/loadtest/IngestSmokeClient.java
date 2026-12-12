package com.github.gschmutz.ingest.loadtest;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.github.gschmutz.ingest.proto.IngestAck;
import com.github.gschmutz.ingest.proto.IngestRequest;
import com.github.gschmutz.ingest.proto.IngestServiceGrpc;
import com.github.gschmutz.ingest.proto.SampleEvent;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;

/** Manual smoke test: {@code IngestSmokeClient [host:port] [count]} streams events and prints the Acks. */
public class IngestSmokeClient {

    public static void main(String[] args) throws Exception {
        String target = args.length > 0 ? args[0] : "localhost:9090";
        int count = args.length > 1 ? Integer.parseInt(args[1]) : 10;
        ManagedChannel channel = ManagedChannelBuilder.forTarget(target).usePlaintext().build();
        CountDownLatch done = new CountDownLatch(1);
        int[] ok = {0};
        var requests = IngestServiceGrpc.newStub(channel).ingest(new StreamObserver<IngestAck>() {
            public void onNext(IngestAck ack) {
                if (ack.getStatus() == IngestAck.Status.OK) {
                    ok[0]++;
                }
                if (count <= 20 || ack.getStatus() != IngestAck.Status.OK) {
                    System.out.println(ack.getMessageId() + " -> " + ack.getStatus() + " p" + ack.getPartition()
                            + "@" + ack.getOffset() + " " + ack.getError());
                }
            }
            public void onError(Throwable t) { System.out.println("stream error: " + t); done.countDown(); }
            public void onCompleted() { done.countDown(); }
        });
        long start = System.nanoTime();
        for (int i = 0; i < count; i++) {
            requests.onNext(IngestRequest.newBuilder().setMessageId(UUID.randomUUID().toString())
                    .setSampleEvent(SampleEvent.newBuilder().setDeviceId("device-" + (i % 5))
                            .setEventTimeMs(System.currentTimeMillis()).setPayload("hello " + i)).build());
        }
        requests.onCompleted();
        done.await(60, TimeUnit.SECONDS);
        System.out.printf("%d/%d acked OK in %d ms%n", ok[0], count, (System.nanoTime() - start) / 1_000_000);
        channel.shutdownNow();
    }
}
