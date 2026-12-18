package com.rssaustin.push.rule;

import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.feishu.FeishuMessage;
import java.util.UUID;

record DeliveryAttempt(String key, String fingerprint, String owner) {
    static String keyOf(String id) { return "rss:email:id:v1:" + ContentKey.digest(id); }

    static String feishuKeyOf(String id) { return "rss:feishu:id:v2:" + ContentKey.digest(id); }

    static DeliveryAttempt create(FeishuMessage message) {
        return new DeliveryAttempt(feishuKeyOf(message.messageId()), ContentKey.digest(
                "2", message.channel(), Long.toString(message.templateId()), message.targetAlias(),
                message.messageType().name(), message.text()), UUID.randomUUID().toString());
    }

    static DeliveryAttempt create(PushMessage m) {
        return new DeliveryAttempt(keyOf(m.messageId()), ContentKey.digest(
                Integer.toString(m.schemaVersion()), Long.toString(m.templateId()), m.receiver(),
                m.channel().name(), m.messageType().name(), m.subject(), m.body()), UUID.randomUUID().toString());
    }

    @Override public String toString() { return "DeliveryAttempt[redacted]"; }
}
