package com.github.gschmutz.ingest;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import com.google.protobuf.Message;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.binder.kafka.KafkaClientMetrics;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.DisposableBean;

/**
 * One producer shared by all streams so batching works across them (Q7). Durability settings are forced on
 * and cannot be overridden by configuration. Subclasses only decide how a Protobuf message becomes the record
 * value (with or without Schema Registry); selected by {@code assethub.kafka.serialization}.
 */
public abstract class AbstractKafkaPublisher implements DisposableBean {

    public static final String MESSAGE_ID_HEADER = "message-id";

    private final Producer<String, Message> producer;
    private final KafkaClientMetrics producerMetrics;

    /**
     * @param valueSerializer serializer class for the record value
     * @param extraConfig     producer settings the value serializer needs (for example the Schema Registry URL)
     */
    protected AbstractKafkaPublisher(AssetHubProxyProperties properties, MeterRegistry meters, Class<?> valueSerializer,
            Map<String, Object> extraConfig) {
        Map<String, Object> config = new HashMap<>(properties.kafka().producer());
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.kafka().bootstrapServers());
        config.putAll(extraConfig);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer);
        // Durability: not tunable (ADR 0001).
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        this.producer = new KafkaProducer<>(config);
        // The producer's own metrics (batch-size-avg, records-per-request-avg, compression-rate-avg,
        // request-latency-avg, record-queue-time-avg, ...) as kafka.producer.* meters, so batching can be observed.
        this.producerMetrics = new KafkaClientMetrics(producer);
        this.producerMetrics.bindTo(meters);
    }

    /**
     * Sends asynchronously; the callback runs on the producer I/O thread once Kafka confirms or gives up.
     * Throws if the record cannot even be handed to the producer (for example serialization failure).
     */
    public void send(String topic, String key, Message value, String messageId, Callback callback) {
        List<Header> headers = List.of(new RecordHeader(MESSAGE_ID_HEADER, messageId.getBytes(StandardCharsets.UTF_8)));
        producer.send(new ProducerRecord<>(topic, null, null, key, value, headers), callback);
    }

    public void flush() {
        producer.flush();
    }

    @Override
    public void destroy() {
        producerMetrics.close();
        producer.close();
    }
}
