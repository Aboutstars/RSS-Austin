package com.rssaustin.common.codec;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.common.model.PushMessage;

import java.util.Set;

public final class PushMessageJsonCodec {
    private static final Set<String> FIELDS = Set.of("schemaVersion", "messageId", "templateId",
            "receiver", "channel", "messageType", "subject", "body", "acceptedAt");

    private static final JsonMapper MAPPER = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private PushMessageJsonCodec() {
    }

    public static String encode(PushMessage message) {
        if (message == null) {
            throw new IllegalArgumentException("message: required");
        }
        try {
            return MAPPER.writeValueAsString(message);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot encode push message", e);
        }
    }

    public static PushMessage decode(String json) {
        if (json == null || json.isBlank()) {
            throw new IllegalArgumentException("document: empty");
        }
        JsonNode root;
        try {
            root = MAPPER.readTree(json);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("document: invalid JSON", e);
        }
        if (!root.isObject()) {
            throw new IllegalArgumentException("root: expected object");
        }
        for (String field : FIELDS) {
            if (!root.has(field)) {
                throw new IllegalArgumentException(field + ": missing");
            }
            if (root.get(field).isNull()) {
                throw new IllegalArgumentException(field + ": null");
            }
        }
        if (root.size() != FIELDS.size()) {
            throw new IllegalArgumentException("document: unexpected field");
        }

        JsonNode version = integer(root, "schemaVersion");
        if (!version.canConvertToInt()) {
            throw new IllegalArgumentException("schemaVersion: out of range");
        }
        return new PushMessage(version.intValue(), text(root, "messageId"), number(root, "templateId"),
                text(root, "receiver"), enumValue(root, "channel", ChannelType.class),
                enumValue(root, "messageType", MessageType.class), text(root, "subject"),
                text(root, "body"), number(root, "acceptedAt"));
    }

    private static String text(JsonNode root, String field) {
        JsonNode value = root.get(field);
        if (!value.isTextual()) {
            throw new IllegalArgumentException(field + ": expected string");
        }
        return value.textValue();
    }

    private static JsonNode integer(JsonNode root, String field) {
        JsonNode value = root.get(field);
        if (!value.isIntegralNumber()) {
            throw new IllegalArgumentException(field + ": expected integer");
        }
        return value;
    }

    private static long number(JsonNode root, String field) {
        JsonNode value = integer(root, field);
        if (!value.canConvertToLong()) {
            throw new IllegalArgumentException(field + ": out of range");
        }
        return value.longValue();
    }

    private static <T extends Enum<T>> T enumValue(JsonNode root, String field, Class<T> type) {
        String name = text(root, field);
        try {
            return Enum.valueOf(type, name);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(field + ": unsupported value");
        }
    }
}
