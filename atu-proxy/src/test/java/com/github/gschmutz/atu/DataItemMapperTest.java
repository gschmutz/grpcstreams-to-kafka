package com.github.gschmutz.atu;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

class DataItemMapperTest {

    private final DataItemMapper mapper = new DataItemMapper();

    private static byte[] json(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }

    @Test
    void mapsTheSampleMessage() throws Exception {
        var item = mapper.map(json("""
                {
                  "assetUuid": "a1c3e602-ef3a-41a9-bf74-d5ffdf054ee4",
                  "idx": 260,
                  "value": 32.767,
                  "timestamp": 1794565707019,
                  "ingestion": 1794565741893,
                  "quality": 1,
                  "resln": 0,
                  "cfgId": 23,
                  "state": 1
                }"""));
        assertThat(item.getAssetUuid()).isEqualTo("a1c3e602-ef3a-41a9-bf74-d5ffdf054ee4");
        assertThat(item.getIdx()).isEqualTo(260);
        assertThat(item.getValue()).isEqualTo("32.767"); // a number in the JSON, text in the message
        assertThat(item.getTimestamp()).isEqualTo(1794565707019L);
        assertThat(item.getIngestion()).isEqualTo(1794565741893L);
        assertThat(item.getQuality()).isEqualTo(1);
        assertThat(item.getState()).isEqualTo(1);
        assertThat(item.getCfgId()).isEqualTo(23);
    }

    @Test
    void optionalFieldsMayBeMissingOrNull() throws Exception {
        var item = mapper.map(json("""
                {"assetUuid":"a1c3e602-ef3a-41a9-bf74-d5ffdf054ee4","idx":1,"value":"on","timestamp":5,
                 "ingestion":null}"""));
        assertThat(item.getValue()).isEqualTo("on");
        assertThat(item.hasIngestion()).isFalse();
        assertThat(item.hasCfgId()).isFalse();
        assertThat(item.getQuality()).isZero();
    }

    @Test
    void integerAndExponentValuesKeepTheirText() throws Exception {
        assertThat(mapper.map(json("""
                {"assetUuid":"a1c3e602-ef3a-41a9-bf74-d5ffdf054ee4","idx":1,"value":42,"timestamp":5}""")).getValue())
                .isEqualTo("42");
        assertThat(mapper.map(json("""
                {"assetUuid":"a1c3e602-ef3a-41a9-bf74-d5ffdf054ee4","idx":1,"value":-0.5,"timestamp":5}""")).getValue())
                .isEqualTo("-0.5");
    }

    @Test
    void rejectsWhatCanNeverBeForwarded() {
        String uuid = "\"assetUuid\":\"a1c3e602-ef3a-41a9-bf74-d5ffdf054ee4\"";
        assertInvalid("not json", "not valid JSON");
        assertInvalid("[1,2]", "not an object");
        assertInvalid("{" + uuid + ",\"idx\":1,\"timestamp\":5}", "missing required field 'value'");
        assertInvalid("{\"idx\":1,\"value\":\"x\",\"timestamp\":5}", "missing required field 'assetUuid'");
        assertInvalid("{\"assetUuid\":\"nope\",\"idx\":1,\"value\":\"x\",\"timestamp\":5}", "not a UUID");
        assertInvalid("{" + uuid + ",\"idx\":\"1\",\"value\":\"x\",\"timestamp\":5}", "'idx' must be an integer");
        assertInvalid("{" + uuid + ",\"idx\":1.5,\"value\":\"x\",\"timestamp\":5}", "'idx' must be an integer");
        assertInvalid("{" + uuid + ",\"idx\":1,\"value\":{},\"timestamp\":5}", "'value' must be a string or a number");
        assertInvalid("{" + uuid + ",\"idx\":1,\"value\":\"x\",\"timestamp\":\"now\"}", "'timestamp' must be an integer");
        assertInvalid("{" + uuid + ",\"idx\":1,\"value\":\"x\",\"timestamp\":5,\"quality\":\"good\"}",
                "'quality' must be an integer");
    }

    @Test
    void rejectsAnEmptyRecord() {
        assertThatThrownBy(() -> mapper.map(null)).isInstanceOf(InvalidMessageException.class);
        assertThatThrownBy(() -> mapper.map(new byte[0])).isInstanceOf(InvalidMessageException.class);
    }

    private void assertInvalid(String json, String reason) {
        assertThatThrownBy(() -> mapper.map(json(json))).isInstanceOf(InvalidMessageException.class)
                .hasMessageContaining(reason);
    }
}
