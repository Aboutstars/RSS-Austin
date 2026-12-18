package com.rssaustin.push.rule;

import com.rssaustin.common.model.PushMessage;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;

final class ContentKey {
    private ContentKey() {}

    static String of(PushMessage message) {
        return "rss:email:content:v1:" + digest(Long.toString(message.templateId()),
                normalize(message.receiver()), message.subject(), message.body());
    }

    static String receiverHash(String receiver) {
        return digest(normalize(receiver));
    }

    private static String normalize(String receiver) {
        int domain = receiver.indexOf('@') + 1;
        return receiver.substring(0, domain) + receiver.substring(domain).toLowerCase(Locale.ROOT);
    }

    static String digest(String... fields) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            for (String field : fields) {
                byte[] bytes = field.getBytes(StandardCharsets.UTF_8);
                digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
                digest.update(bytes);
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
