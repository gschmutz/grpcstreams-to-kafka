package com.github.gschmutz.ingest;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.Map;

import com.ceon.asset.v1.DataItem;
import com.github.gschmutz.ingest.proto.IngestRequest;
import org.junit.jupiter.api.Test;

class TopicRouterTest {

    private final TopicRouter router = new TopicRouter(new AssetHubProxyProperties(10, Duration.ofSeconds(1),
            Map.of("ceon.asset.v1.DataItem", "ingest-events"), null));

    @Test
    void topicComesFromConfigurationByMessageType() {
        var event = DataItem.newBuilder().setAssetUuid("a1").build();
        assertThat(router.topicFor(event)).contains("ingest-events");
    }

    @Test
    void unmappedTypeHasNoTopic() {
        assertThat(router.topicFor(IngestRequest.getDefaultInstance())).isEmpty();
    }

    @Test
    void keyIsTheFieldMarkedAsKafkaKey() {
        var event = DataItem.newBuilder().setAssetUuid("a1").setValue("x").build();
        assertThat(router.keyFor(event)).isEqualTo("a1");
    }

    @Test
    void typeWithoutKeyFieldHasNullKey() {
        assertThat(router.keyFor(IngestRequest.getDefaultInstance())).isNull();
    }
}
