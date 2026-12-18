package com.rssaustin.push.trace;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

public record TraceEvent(int version, UUID eventId, String messageId, Kind attemptKind, UUID attemptId,
                         Stage stage, Status status, long occurredAtMs, int sequence) {
    public static final long RETENTION_MS = 604800000;
    public static final int MAX_BYTES = 4096;
    private static final ObjectMapper JSON = new ObjectMapper()
            .enable(DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
            .disable(com.fasterxml.jackson.databind.MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT);

    public enum Kind { API, CONSUME }
    public enum Stage { API, CONSUMED, RULE, CHANNEL, WRITEBACK }
    public enum Status {
        ACCEPTED, REJECTED, TIMEOUT, UNKNOWN, OBSERVED, ALLOWED, LIMITED, DAILY_LIMITED,
        COMPLETED_REPLAY, PROCESSING, FAILED, CONFLICT, ORPHAN_DUPLICATE, ERROR, STARTED,
        MOCK_ACCEPTED, COMPLETED, RECIPIENT_NOT_ALLOWED, SMTP_ACCEPTED, FEISHU_ACCEPTED, FEISHU_RATE_LIMITED
    }

    public TraceEvent {
        if (version != 1 || !idAllowed(messageId) || eventId == null || attemptId == null
                || attemptKind == null || stage == null || status == null || sequence < 1
                || occurredAtMs < 1 || occurredAtMs > (1L << 53) - 1 - RETENTION_MS
                || ((attemptKind == Kind.API) != (stage == Stage.API))
                || !allowed(stage,status)) throw new IllegalArgumentException("Invalid trace event");
    }

    static boolean idAllowed(String id) {
        return id != null && !id.isBlank() && id.length() <= 512;
    }

    private static boolean allowed(Stage stage, Status status) {
        return switch (stage) {
            case API -> status == Status.ACCEPTED || status == Status.REJECTED || status == Status.TIMEOUT || status == Status.UNKNOWN;
            case CONSUMED -> status == Status.OBSERVED;
            case RULE -> switch (status) {
                case ALLOWED, LIMITED, DAILY_LIMITED, COMPLETED_REPLAY, PROCESSING, FAILED, UNKNOWN, CONFLICT,
                        ORPHAN_DUPLICATE, ERROR, RECIPIENT_NOT_ALLOWED -> true;
                default -> false;
            };
            case CHANNEL -> status == Status.STARTED || status == Status.MOCK_ACCEPTED || status == Status.SMTP_ACCEPTED
                    || status == Status.FEISHU_ACCEPTED || status == Status.FEISHU_RATE_LIMITED
                    || status == Status.FAILED || status == Status.UNKNOWN;
            case WRITEBACK -> status == Status.COMPLETED || status == Status.FAILED
                    || status == Status.UNKNOWN || status == Status.ERROR;
        };
    }

    String json() {
        try {
            String value = JSON.writeValueAsString(this);
            if (value.getBytes(StandardCharsets.UTF_8).length > MAX_BYTES)
                throw new IllegalArgumentException("Trace event too large");
            return value;
        } catch (IOException invalid) {
            throw new IllegalArgumentException("Invalid trace event");
        }
    }

    static TraceEvent decode(byte[] bytes) {
        if (bytes == null || bytes.length > MAX_BYTES) throw new IllegalArgumentException("Invalid trace bytes");
        try {
            var node = JSON.readTree(bytes);
            if (node == null || !node.isObject() || node.size() != 9
                    || !node.path("occurredAtMs").isIntegralNumber() || !node.path("sequence").isIntegralNumber()
                    || !node.path("version").isIntegralNumber())
                throw new IllegalArgumentException("Invalid trace structure");
            return JSON.treeToValue(node,TraceEvent.class);
        } catch (IOException | RuntimeException invalid) {
            throw new IllegalArgumentException("Invalid trace event");
        }
    }

    @Override public String toString() { return "TraceEvent[" + stage + "/" + status + "]"; }
}
