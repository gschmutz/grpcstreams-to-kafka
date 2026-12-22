package com.github.gschmutz.ingest;

import java.util.Map;

import io.confluent.kafka.serializers.protobuf.KafkaProtobufSerializer;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Schema-aware publishing (ADR 0002, the default): the value is written in the Confluent wire format and its
 * schema is registered in Schema Registry on first use.
 */
@Component
@ConditionalOnProperty(prefix = "assethub.kafka", name = "serialization", havingValue = "schema-registry",
        matchIfMissing = true)
public class SchemaRegistryKafkaPublisher extends AbstractKafkaPublisher {

    public SchemaRegistryKafkaPublisher(AssetHubProxyProperties properties, MeterRegistry meters) {
        super(properties, meters, KafkaProtobufSerializer.class,
                Map.of("schema.registry.url", properties.kafka().schemaRegistryUrl()));
    }
}
