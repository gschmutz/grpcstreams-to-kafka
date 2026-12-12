package com.github.gschmutz.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;

import com.github.gschmutz.ingest.proto.IngestRequest;
import com.github.gschmutz.ingest.proto.SampleEvent;
import org.junit.jupiter.api.Test;

class TopicRouterTest {

    private final TopicRouter router = new TopicRouter(new IngestProperties(10, Duration.ofSeconds(1),
            Map.of("ingest.SampleEvent", "ingest-events"), null));

    @Test
    void topicComesFromConfigurationByMessageType() {
        var event = SampleEvent.newBuilder().setDeviceId("d1").build();
        assertThat(router.topicFor(event)).contains("ingest-events");
    }

    @Test
    void unmappedTypeHasNoTopic() {
        assertThat(router.topicFor(IngestRequest.getDefaultInstance())).isEmpty();
    }

    @Test
    void keyIsTheFieldMarkedAsKafkaKey() {
        var event = SampleEvent.newBuilder().setDeviceId("d1").setPayload("x").build();
        assertThat(router.keyFor(event)).isEqualTo("d1");
    }

    @Test
    void typeWithoutKeyFieldHasNullKey() {
        assertThat(router.keyFor(IngestRequest.getDefaultInstance())).isNull();
    }
}
