package com.rssaustin.push.rule;

import java.time.*;

record BusinessDay(String key, long start, long end) {
    private static final ZoneId ZONE = ZoneId.of("Asia/Shanghai");

    static BusinessDay of(String receiver, long millis) {
        return keyed("rss:email:daily:v1:" + ContentKey.receiverHash(receiver), millis);
    }

    static BusinessDay feishu(String alias, long millis) {
        return keyed("rss:feishu:daily:v2:" + ContentKey.digest(alias), millis);
    }

    private static BusinessDay keyed(String key, long millis) {
        LocalDate date = Instant.ofEpochMilli(millis).atZone(ZONE).toLocalDate();
        return new BusinessDay(key + ":" + date,
                date.atStartOfDay(ZONE).toInstant().toEpochMilli(),
                date.plusDays(1).atStartOfDay(ZONE).toInstant().toEpochMilli());
    }
}
