package com.rssaustin.push.consumer;

import com.rssaustin.common.enums.MessageType;
import java.util.Objects;

public record ConsumerRoute(MessageType type, String topic, String group) {
    public ConsumerRoute {
        Objects.requireNonNull(type);
        String channel = topic != null && topic.startsWith("rss.feishu.") ? "feishu" : "email";
        String expected = switch (type) {
            case REALTIME -> "rss." + channel + ".realtime";
            case SUMMARY -> "rss." + channel + ".summary";
        };
        if (!expected.equals(topic)) throw new IllegalArgumentException("Wrong topic");
        String base = "rss.push." + expected.substring(4);
        if (!base.equals(group) && !group.startsWith(base + "-")) {
            throw new IllegalArgumentException("Wrong consumer group");
        }
    }
}
