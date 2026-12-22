package com.github.gschmutz.ingest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;

/** Closing the service drains pending Acks, then tells connected clients to reconnect with UNAVAILABLE (Q12).
 * Messages the service had not yet received are not acked; resending them is the client's job (at-least-once). */
class GracefulShutdownIT {

    @Test
    void openStreamsGetTheirAcksThenUnavailable() throws Exception {
        int port = TestInfra.freePort();
        ConfigurableApplicationContext context = new SpringApplicationBuilder(GrpcStreamsToKafkaApplication.class)
                // Command line arguments, because builder properties would lose against application.yml.
                .run("--spring.grpc.server.port=" + port,
                        "--server.port=0",
                        "--assethub.kafka.bootstrap-servers=" + TestInfra.bootstrapServers(),
                        "--assethub.kafka.schema-registry-url=" + TestInfra.schemaRegistryUrl());
        ManagedChannel channel = ManagedChannelBuilder.forAddress("localhost", port).usePlaintext().build();
        try {
            var stream = new TestStream(channel);
            for (int i = 0; i < 500; i++) {
                stream.send("drain-" + UUID.randomUUID(), TestStream.asset(i % 10), "payload");
            }
            // The stream is demonstrably active (first Ack received) when the service is asked to stop.
            stream.await(1);
            context.close();

            // The stream ends with UNAVAILABLE so the client reconnects and resends what was never acked.
            assertThatThrownBy(() -> stream.closed.get(30, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .cause().isInstanceOfSatisfying(StatusRuntimeException.class,
                            e -> assertThat(e.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE));
            // Nothing is ever acked wrongly, also not while draining: every Ack that did arrive is a stored message.
            assertThat(stream.acks).extracting(a -> a.getStatus().name()).containsOnly("OK");
        } finally {
            channel.shutdownNow();
            context.close();
        }
    }
}
