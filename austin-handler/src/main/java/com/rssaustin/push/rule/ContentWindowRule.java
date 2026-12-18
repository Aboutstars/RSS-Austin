package com.rssaustin.push.rule;

import com.rssaustin.push.handler.HandlerContext;
import com.rssaustin.push.handler.HandlerNode;
import redis.clients.jedis.Jedis;
import java.util.function.Supplier;

public final class ContentWindowRule implements HandlerNode {
    private final RedisContentWindow window;

    public ContentWindowRule(Supplier<Jedis> connections) {
        this(connections, 300_000, 2);
    }

    /** Each supplied connection is closed after one decision. */
    public ContentWindowRule(Supplier<Jedis> connections, int windowMs, int limit) {
        this(new RedisContentWindow(connections, windowMs, limit, null));
    }

    public ContentWindowRule(Supplier<Jedis> connections, int windowMs, int limit, int dailyLimit) {
        this(new RedisContentWindow(connections, windowMs, limit, dailyLimit, null));
    }

    ContentWindowRule(RedisContentWindow window) {
        this.window = window;
    }

    @Override public Decision evaluate(HandlerContext context) {
        var message = context.message();
        return switch (window.decide(ContentKey.of(message), message.messageId(), message.receiver())) {
            case ALLOW -> Continue.INSTANCE;
            case DUPLICATE -> new Reject("DUPLICATE");
            case LIMITED -> new Reject("LIMITED");
            case DAILY_LIMITED -> new Reject("DAILY_LIMITED");
        };
    }
}
