package com.rssaustin.push.feishu;

import com.rssaustin.common.enums.MessageType;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.util.Set;
import java.util.regex.Pattern;

/** Separate from the public EMAIL v1 schema. The destination is a backend-owned group alias. */
public record FeishuMessage(int schemaVersion, String messageId, long templateId, String channel,
                            MessageType messageType, String targetAlias, String text, long acceptedAt) {
    private static final Pattern ALIAS = Pattern.compile("[a-z][a-z0-9-]{0,39}");
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
    private static final Set<String> FIELDS = Set.of("messageId", "templateId", "channel", "messageType", "targetAlias", "text");

    public FeishuMessage {
        if (schemaVersion != 2) throw new IllegalArgumentException("schemaVersion");
        if (messageId == null || messageId.isBlank() || messageId.length() > 512) throw new IllegalArgumentException("messageId");
        if (templateId < 1) throw new IllegalArgumentException("templateId");
        if (!"FEISHU".equals(channel)) throw new IllegalArgumentException("channel");
        if (messageType == null) throw new IllegalArgumentException("messageType");
        if (!validAlias(targetAlias)) throw new IllegalArgumentException("targetAlias");
        if (text == null || text.isBlank() || text.length() > 20000) throw new IllegalArgumentException("text");
        if (acceptedAt < 1) throw new IllegalArgumentException("acceptedAt");
    }

    public static boolean validAlias(String alias) {
        return alias != null && ALIAS.matcher(alias).matches();
    }

    public static FeishuMessage request(byte[] raw, long acceptedAt) {
        return parse(raw, acceptedAt, false);
    }

    public static FeishuMessage decode(byte[] raw) {
        return parse(raw, 0, true);
    }

    private static FeishuMessage parse(byte[] raw, long acceptedAt, boolean stored) {
        JsonNode node;
        try {
            if (raw == null || raw.length > 131072) throw new IllegalArgumentException("document");
            node = JSON.readTree(raw);
        } catch (java.io.IOException invalid) {
            throw new IllegalArgumentException("document");
        }
        if (node == null || !node.isObject() || node.size() != FIELDS.size() + (stored ? 2 : 0)
                || !FIELDS.stream().allMatch(node::has)) throw new IllegalArgumentException("document");
        long schema = stored ? number(node, "schemaVersion") : 2;
        if (schema != 2) throw new IllegalArgumentException("schemaVersion");
        MessageType type;
        try { type = MessageType.valueOf(value(node, "messageType")); }
        catch (IllegalArgumentException invalid) { throw new IllegalArgumentException("messageType"); }
        return new FeishuMessage(2, value(node, "messageId"), number(node, "templateId"), value(node, "channel"),
                type, value(node, "targetAlias"), value(node, "text"),
                stored ? number(node, "acceptedAt") : acceptedAt);
    }

    public String encode() {
        try { return JSON.writeValueAsString(this); }
        catch (java.io.IOException failure) { throw new IllegalStateException("Feishu encoding failed"); }
    }

    private static String value(JsonNode node, String field) {
        var value = node.path(field);
        if (!value.isTextual()) throw new IllegalArgumentException(field);
        return value.textValue();
    }

    private static long number(JsonNode node, String field) {
        var value = node.path(field);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) throw new IllegalArgumentException(field);
        return value.longValue();
    }

    @Override public String toString() { return "FeishuMessage[redacted]"; }
}
