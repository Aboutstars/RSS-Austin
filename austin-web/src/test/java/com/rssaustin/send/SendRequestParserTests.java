package com.rssaustin.send;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.send.web.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.util.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

class SendRequestParserTests {
    static PushMessage sample(String type) throws Exception {
        try (var in = SendRequestParserTests.class.getResourceAsStream("/contract/v1/email-" + type + ".json")) {
            return PushMessageJsonCodec.decode(new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
        }
    }

    static ObjectNode request(String type) throws Exception {
        ObjectNode node = (ObjectNode) new ObjectMapper().readTree(PushMessageJsonCodec.encode(sample(type)));
        node.remove(List.of("schemaVersion","acceptedAt"));
        return node;
    }

    static Stream<String> invalid() throws Exception {
        var node = request("realtime");
        var cases = new ArrayList<>(List.of("", "{", "null", "1", "[]", node+" {}"));
        node.fieldNames().forEachRemaining(field -> {
            var copy = node.deepCopy();
            copy.remove(field);
            cases.add(copy.toString());
            cases.add(node.deepCopy().putNull(field).toString());
        });
        for (String extra : List.of("\"schemaVersion\":1","\"schemaVersion\":2","\"acceptedAt\":1",
                "\"schemaVersion\":1,\"acceptedAt\":1","\"extra\":1","\"channel\":\"EMAIL\"","\"channel\":\"SMS\""))
            cases.add("{"+extra+","+node.toString().substring(1));
        for (String id : List.of("\"1001\"","1.0","9223372036854775808"))
            cases.add(node.toString().replace("1001",id));
        for (String field : List.of("channel","messageType")) {
            cases.add(node.deepCopy().put(field,0).toString());
            cases.add(node.deepCopy().put(field,"OTHER").toString());
            cases.add(node.deepCopy().put(field,node.get(field).asText().toLowerCase(Locale.ROOT)).toString());
        }
        cases.add(node.deepCopy().put("body",1).toString());
        cases.add(node.toString().replace("\"demo@example.invalid\"","[\"demo@example.invalid\"]"));
        return cases.stream();
    }

    @ParameterizedTest @ValueSource(strings={"realtime","summary"})
    void valid(String type) throws Exception {
        var input = request(type).put("receiver","Demo@Example.invalid");
        var parsed = new SendRequestParser().parse(input.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
        assertEquals(sample(type).body(), parsed.body());
        assertEquals(sample(type).messageType(), parsed.messageType());
        assertEquals("Demo@Example.invalid",parsed.receiver());
    }

    @ParameterizedTest @MethodSource("invalid")
    void reject(String raw) {
        assertThrows(InvalidSendRequestException.class, () -> new SendRequestParser().parse(raw.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }
}
