package com.rssaustin.push.rule;

import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.feishu.FeishuMessage;
import org.springframework.core.io.ClassPathResource;
import redis.clients.jedis.Jedis;
import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.*;

public class DeliveryStore {
    public enum State { ABSENT, PROCESSING, COMPLETED, FAILED, UNKNOWN, REJECTED }
    public record Status(State state, String reason, long createdMs, long ttlMs, boolean overdue) {}
    enum Admission { NEW_GRANTED, COMPLETED, FAILED, UNKNOWN, PROCESSING, LIMITED,
        DAILY_LIMITED, CONFLICT, ORPHAN_DUPLICATE }
    enum Replay { ABSENT, CONFLICT, COMPLETED, LIMITED, DAILY_LIMITED, PROCESSING, FAILED, UNKNOWN }

    private final Supplier<Jedis> connections;
    private final int window, limit, daily;
    private final long retention;
    private final LongSupplier clock;

    DeliveryStore(Supplier<Jedis> connections, int window, int limit, int daily,
                  long retention, LongSupplier clock) {
        if (window < 1 || limit < 1 || daily < 1 || retention <= window || retention > Integer.MAX_VALUE)
            throw new IllegalArgumentException("Invalid delivery limits");
        this.connections = Objects.requireNonNull(connections);
        this.window = window;
        this.limit = limit;
        this.daily = daily;
        this.retention = retention;
        this.clock = clock;
    }

    private static class Scripts {
        static final String RESULT = load();
        static String load() {
            try {
                return new ClassPathResource("rule/finish-delivery.lua").getContentAsString(StandardCharsets.UTF_8);
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }
    }

    Admission reserve(PushMessage m, DeliveryAttempt attempt) {
        try (var client = connections.get()) {
            long now = clock == null ? System.currentTimeMillis() : clock.getAsLong();
            return reserve(client, m.messageId(), ContentKey.of(m), BusinessDay.of(m.receiver(), now), attempt, now);
        }
    }

    Admission reserveFeishu(FeishuMessage message, DeliveryAttempt attempt) {
        String key = "rss:feishu:content:v2:" + ContentKey.digest(Long.toString(message.templateId()),
                message.targetAlias(), message.text());
        try (var client = connections.get()) {
            long now = clock == null ? System.currentTimeMillis() : clock.getAsLong();
            return reserve(client, message.messageId(), key, BusinessDay.feishu(message.targetAlias(), now), attempt, now);
        }
    }

    private Admission reserve(Jedis client, String id, String content, BusinessDay day, DeliveryAttempt attempt, long now) {
        var args = new ArrayList<>(List.of(Integer.toString(window), Integer.toString(limit),
                id, Integer.toString(daily), Long.toString(day.start()), Long.toString(day.end()),
                attempt.fingerprint(), attempt.owner(), Long.toString(retention)));
        if (clock != null) args.add(Long.toString(now));
        var result = client.eval(RedisContentWindow.SCRIPT, List.of(content, day.key(), attempt.key()), args);
        for (var value : Admission.values()) if (value.name().equals(result)) return value;
        throw new IllegalStateException("Invalid admission");
    }

    void finish(DeliveryAttempt attempt, State result) {
        try (var client = connections.get()) {
            var reply = client.eval(Scripts.RESULT, List.of(attempt.key()),
                    List.of(attempt.fingerprint(), attempt.owner(), result.name()));
            if (!"OK".equals(reply)) throw new IllegalStateException("Unconfirmed delivery state");
        }
    }

    Replay findReplay(DeliveryAttempt attempt) {
        try (var client = connections.get()) {
            var result = client.eval(Scripts.RESULT, List.of(attempt.key()),
                    List.of("MATCH", attempt.fingerprint()));
            return Replay.valueOf((String) result);
        }
    }

    public Status status(String id) {
        return readStatus(DeliveryAttempt.keyOf(id));
    }

    public Status feishuStatus(String id) {
        return readStatus(DeliveryAttempt.feishuKeyOf(id));
    }

    private Status readStatus(String key) {
        try (var client = connections.get()) {
            var fields = (List<?>) client.eval(Scripts.RESULT, List.of(key), List.of());
            State state = State.valueOf((String) fields.get(0));
            long created = Long.parseLong((String) fields.get(2));
            long now = clock == null ? (Long) fields.get(4) : clock.getAsLong();
            return new Status(state,(String) fields.get(1),created,(Long) fields.get(3),
                    state == State.PROCESSING && now - created >= 20000);
        }
    }
}
