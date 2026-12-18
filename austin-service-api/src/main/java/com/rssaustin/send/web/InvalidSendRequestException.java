package com.rssaustin.send.web;

public class InvalidSendRequestException extends RuntimeException {
    public final String field;

    public InvalidSendRequestException(String field) {
        this(field, field.equals("receiver") ? "仅允许一个有效邮箱地址" : "请求格式或字段值无效");
    }

    private InvalidSendRequestException(String field, String message) {
        super(message);
        this.field = field;
    }

    public static InvalidSendRequestException recipientNotAllowed() {
        return new InvalidSendRequestException("receiver", "收件人不在允许名单");
    }
}
