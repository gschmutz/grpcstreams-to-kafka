package com.github.gschmutz.atu;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Writes records that can never be forwarded to the dead-letter topic, with the source coordinates and the error. */
final class DeadLetterPublisher implements AutoCloseable {

    private final KafkaProducer<byte[], byte[]> producer;
    private final String topic;
    private final String sourceCluster;

    DeadLetterPublisher(AtuProxyProperties properties) {
        Map<String, Object> config = new HashMap<>(properties.deadLetter().producer());
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.deadLetter().bootstrapServers());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        this.producer = new KafkaProducer<>(config);
        this.topic = properties.deadLetter().topic();
        this.sourceCluster = properties.source().clusterName();
    }

    /** Completes when Kafka confirmed the write, exceptionally when it gave up. */
    CompletableFuture<Void> send(ConsumerRecord<byte[], byte[]> source, String messageId, String error) {
        var result = new CompletableFuture<Void>();
        List<Header> headers = List.of(
                header("message-id", messageId),
                header("dlq-source-cluster", sourceCluster),
                header("dlq-source-topic", source.topic()),
                header("dlq-source-partition", String.valueOf(source.partition())),
                header("dlq-source-offset", String.valueOf(source.offset())),
                header("dlq-error", error == null ? "" : error));
        try {
            producer.send(new ProducerRecord<>(topic, null, null, source.key(), source.value(), headers),
                    (metadata, e) -> {
                        if (e == null) {
                            result.complete(null);
                        } else {
                            result.completeExceptionally(e);
                        }
                    });
        } catch (RuntimeException e) {
            result.completeExceptionally(e);
        }
        return result;
    }

    private static Header header(String key, String value) {
        return new RecordHeader(key, value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void close() {
        producer.close();
    }
}
