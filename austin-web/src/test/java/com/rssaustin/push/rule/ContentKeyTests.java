package com.rssaustin.push.rule;

import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ContentKeyTests {
    private String key(long template, String address, String subject, String body) {
        return ContentKey.of(new PushMessage(1, "a", template, address, ChannelType.EMAIL,
                MessageType.REALTIME, subject, body, 1));
    }

    @Test void vector() {
        String expected = "rss:email:content:v1:8171327c037e72159ef7640934fbab41427e4f30a24370f893962aa6b8e14d8a";
        assertEquals(expected, key(1001, "User@EXAMPLE.invalid", "消息", "line\n二"));
        assertEquals(expected, ContentKey.of(new PushMessage(1, "b", 1001, "User@example.invalid",
                ChannelType.EMAIL, MessageType.SUMMARY, "消息", "line\n二", 999)));
    }

    @Test void dimensions() {
        String receiver = "User@example.invalid";
        String first = key(1, receiver, "a", "bc");
        assertNotEquals(first, key(2, receiver, "a", "bc"));
        assertNotEquals(first, key(1, "user@example.invalid", "a", "bc"));
        assertNotEquals(first, key(1, receiver, "a ", "bc"));
        assertNotEquals(first, key(1, receiver, "a", "b\nc"));
        assertNotEquals(first, key(1, receiver, "ab", "c"));
    }
}
