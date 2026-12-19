package com.github.gschmutz.atu;

import java.util.UUID;

import com.ceon.asset.v1.DataItem;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Maps the JSON of the Source topic to a {@link DataItem}. Names are camelCase. A numeric {@code value} becomes its
 * text, unknown fields (for example the retired {@code resln}) are ignored. Required: {@code assetUuid} (a UUID),
 * {@code idx}, {@code value}, {@code timestamp}. Optional: {@code ingestion}, {@code quality}, {@code state},
 * {@code cfgId}.
 */
public final class DataItemMapper {

    // Keep decimals exact: 32.767 stays "32.767" and does not turn into a binary double first.
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS).build();

    public DataItem map(byte[] json) throws InvalidMessageException {
        if (json == null || json.length == 0) {
            throw new InvalidMessageException("the record has no value");
        }
        JsonNode root;
        try {
            root = JSON.readTree(json);
        } catch (JacksonException e) {
            throw new InvalidMessageException("not valid JSON: " + e.getOriginalMessage());
        }
        if (!root.isObject()) {
            throw new InvalidMessageException("the JSON is not an object");
        }
        var item = DataItem.newBuilder();
        item.setAssetUuid(uuid(root, "assetUuid"));
        item.setIdx(integer(root, "idx", true));
        item.setValue(text(root, "value"));
        item.setTimestamp(longValue(root, "timestamp", true));
        if (present(root, "ingestion")) {
            item.setIngestion(longValue(root, "ingestion", false));
        }
        if (present(root, "quality")) {
            item.setQuality(integer(root, "quality", false));
        }
        if (present(root, "state")) {
            item.setState(integer(root, "state", false));
        }
        if (present(root, "cfgId")) {
            item.setCfgId(integer(root, "cfgId", false));
        }
        return item.build();
    }

    private static boolean present(JsonNode root, String field) {
        JsonNode node = root.get(field);
        return node != null && !node.isNull();
    }

    private static JsonNode required(JsonNode root, String field) throws InvalidMessageException {
        if (!present(root, field)) {
            throw new InvalidMessageException("missing required field '" + field + "'");
        }
        return root.get(field);
    }

    private static String uuid(JsonNode root, String field) throws InvalidMessageException {
        JsonNode node = required(root, field);
        if (!node.isString()) {
            throw new InvalidMessageException("field '" + field + "' must be a string");
        }
        String text = node.stringValue();
        try {
            if (text.length() == 36) {
                UUID.fromString(text);
                return text;
            }
        } catch (IllegalArgumentException e) {
            // reported below
        }
        throw new InvalidMessageException("field '" + field + "' is not a UUID: " + text);
    }

    private static String text(JsonNode root, String field) throws InvalidMessageException {
        JsonNode node = required(root, field);
        if (node.isString()) {
            return node.stringValue();
        }
        if (node.isNumber()) {
            return node.asString();
        }
        throw new InvalidMessageException("field '" + field + "' must be a string or a number");
    }

    private static int integer(JsonNode root, String field, boolean required) throws InvalidMessageException {
        JsonNode node = required ? required(root, field) : root.get(field);
        if (!node.isIntegralNumber() || !node.canConvertToInt()) {
            throw new InvalidMessageException("field '" + field + "' must be an integer");
        }
        return node.intValue();
    }

    private static long longValue(JsonNode root, String field, boolean required) throws InvalidMessageException {
        JsonNode node = required ? required(root, field) : root.get(field);
        if (!node.isIntegralNumber() || !node.canConvertToLong()) {
            throw new InvalidMessageException("field '" + field + "' must be an integer");
        }
        return node.longValue();
    }
}
