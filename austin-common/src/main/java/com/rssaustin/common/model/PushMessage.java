package com.rssaustin.common.model;

import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.enums.MessageType;

import java.util.regex.Pattern;

/** 一次业务发送对应一个收件人。重试复用 messageId，acceptedAt 是本次请求的接收时间（毫秒）。 */
public record PushMessage(
        int schemaVersion,
        String messageId,
        long templateId,
        String receiver,
        ChannelType channel,
        MessageType messageType,
        String subject,
        String body,
        long acceptedAt) {

    private static final String LABEL = "[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?";
    private static final Pattern EMAIL = Pattern.compile(
            "[A-Za-z0-9_+-]++(?:\\.[A-Za-z0-9_+-]++)*+@" + LABEL + "(?:\\." + LABEL + ")++");

    public PushMessage {
        if (schemaVersion != 1) {
            throw new IllegalArgumentException("schemaVersion: unsupported version");
        }
        requireText("messageId", messageId);
        if (templateId <= 0) {
            throw new IllegalArgumentException("templateId: must be positive");
        }
        if (receiver == null || !EMAIL.matcher(receiver).matches()) {
            throw new IllegalArgumentException("receiver: expected one ASCII email address");
        }
        if (channel == null) {
            throw new IllegalArgumentException("channel: required");
        }
        if (messageType == null) {
            throw new IllegalArgumentException("messageType: required");
        }
        requireText("subject", subject);
        requireText("body", body);
        if (acceptedAt <= 0) {
            throw new IllegalArgumentException("acceptedAt: must be positive");
        }
    }

    private static void requireText(String field, String value) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(field + ": must not be blank");
        }
    }
}
