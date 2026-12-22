package com.github.gschmutz.ingest;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

import com.github.gschmutz.ingest.proto.Options;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import org.springframework.stereotype.Component;

/**
 * Decides the Kafka topic and key. The topic comes from service configuration per message type and the key
 * from the field marked with the {@code ingest.kafka_key} option; clients never choose either (ADR 0003).
 */
@Component
public class TopicRouter {

    private final Map<String, String> topics;
    private final Map<Descriptor, Optional<FieldDescriptor>> keyFields = new ConcurrentHashMap<>();

    public TopicRouter(AssetHubProxyProperties properties) {
        this.topics = properties.topics();
    }

    /** The topic for this message type, or empty if none is configured. */
    public Optional<String> topicFor(Message message) {
        return Optional.ofNullable(topics.get(message.getDescriptorForType().getFullName()));
    }

    /** The record key, or null (round-robin partitioning) when the type has no key field. */
    public String keyFor(Message message) {
        return keyFields.computeIfAbsent(message.getDescriptorForType(), TopicRouter::findKeyField)
                .map(field -> String.valueOf(message.getField(field)))
                .orElse(null);
    }

    private static Optional<FieldDescriptor> findKeyField(Descriptor descriptor) {
        List<FieldDescriptor> fields = descriptor.getFields();
        return fields.stream()
                .filter(f -> f.getOptions().getExtension(Options.kafkaKey))
                .findFirst();
    }
}
