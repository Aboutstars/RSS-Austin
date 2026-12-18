package com.rssaustin.push.rule;

import org.springframework.core.io.ClassPathResource;
import redis.clients.jedis.Jedis;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

final class RedisContentWindow {
    enum Verdict { ALLOW, DUPLICATE, LIMITED, DAILY_LIMITED }
    private final Integer daily;
    static final String SCRIPT = loadScript();
    private final Supplier<Jedis> connections;
    private final String window;
    private final String limit;
    private final LongSupplier testClock;

    RedisContentWindow(Supplier<Jedis> connections, int windowMs, int limit, LongSupplier testClock) {
        this(connections, windowMs, limit, null, testClock);
    }

    RedisContentWindow(Supplier<Jedis> connections, int windowMs, int limit, Integer daily, LongSupplier testClock) {
        if (daily != null && daily < 1) throw new IllegalArgumentException("Positive daily limit required");
        this.daily = daily;
        if (windowMs < 1 || limit < 1) throw new IllegalArgumentException("Positive window and limit required");
        this.connections = Objects.requireNonNull(connections);
        this.window = Integer.toString(windowMs);
        this.limit = Integer.toString(limit);
        this.testClock = testClock;
    }

    private static String loadScript() {
        try {
            return new ClassPathResource("rule/content-window.lua").getContentAsString(StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    Verdict decide(String key, String member) {
        return decide(key, member, null);
    }

    Verdict decide(String key, String member, String receiver) {
        try (var client = connections.get()) {
            long sample = testClock == null ? System.currentTimeMillis() : testClock.getAsLong();
            var args = new java.util.ArrayList<>(List.of(window, limit, member));
            var keys = List.of(key);
            if (daily != null) {
                var day = BusinessDay.of(receiver, sample);
                keys = List.of(key, day.key());
                args.add(daily.toString());
                args.add(Long.toString(day.start()));
                args.add(Long.toString(day.end()));
            }
            if (testClock != null) args.add(Long.toString(sample));
            Object reply = client.eval(SCRIPT, keys, args);
            if (daily != null && "DAILY_LIMITED".equals(reply)) return Verdict.DAILY_LIMITED;
            if ("ALLOW".equals(reply)) return Verdict.ALLOW;
            if ("DUPLICATE".equals(reply)) return Verdict.DUPLICATE;
            if ("LIMITED".equals(reply)) return Verdict.LIMITED;
            throw new IllegalStateException("Unexpected content window response");
        }
    }
}
