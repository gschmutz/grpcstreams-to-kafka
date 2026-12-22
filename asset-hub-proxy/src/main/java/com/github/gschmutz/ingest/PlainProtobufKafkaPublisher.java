package com.github.gschmutz.ingest;

import java.util.Map;

import com.google.protobuf.Message;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.common.serialization.Serializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Publishing without Schema Registry ({@code assethub.kafka.serialization=plain}): the record value is the bare
 * Protobuf encoding of the message, with no magic byte, schema id or message index. Smaller records and no
 * registry dependency, but consumers must know the schema out of band, and nothing checks schema compatibility.
 */
@Component
@ConditionalOnProperty(prefix = "assethub.kafka", name = "serialization", havingValue = "plain")
public class PlainProtobufKafkaPublisher extends AbstractKafkaPublisher {

    public PlainProtobufKafkaPublisher(AssetHubProxyProperties properties, MeterRegistry meters) {
        super(properties, meters, ProtobufBytesSerializer.class, Map.of());
    }

    /** Writes the message exactly as {@link Message#toByteArray()} encodes it. */
    public static final class ProtobufBytesSerializer implements Serializer<Message> {
        @Override
        public byte[] serialize(String topic, Message message) {
            return message == null ? null : message.toByteArray();
        }
    }
}
