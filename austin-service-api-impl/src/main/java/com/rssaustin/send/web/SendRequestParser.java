package com.rssaustin.send.web;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.rssaustin.common.enums.*;
import java.io.IOException;

public class SendRequestParser {
    private final JsonMapper mapper = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

    public SendRequest parse(byte[] bytes) {
        JsonNode root;
        try {
            root = mapper.readTree(bytes);
        } catch (IOException error) {
            throw new InvalidSendRequestException("document");
        }
        if (!root.isObject() || root.size() != 7) throw new InvalidSendRequestException("document");
        JsonNode id = root.path("templateId");
        if (!id.isIntegralNumber() || !id.canConvertToLong()) throw new InvalidSendRequestException("templateId");
        return new SendRequest(text(root,"messageId"), id.longValue(), text(root,"receiver"),
                value(root,"channel",ChannelType.class), value(root,"messageType",MessageType.class),
                text(root,"subject"), text(root,"body"));
    }

    private String text(JsonNode root, String field) {
        if (!root.path(field).isTextual()) throw new InvalidSendRequestException(field);
        return root.get(field).textValue();
    }

    private <T extends Enum<T>> T value(JsonNode root, String field, Class<T> type) {
        try {
            return Enum.valueOf(type, text(root, field));
        } catch (IllegalArgumentException error) {
            throw new InvalidSendRequestException(field);
        }
    }
}
