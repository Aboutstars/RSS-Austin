package com.rssaustin.common.contract;

import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.MismatchedInputException;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.common.model.PushMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static com.rssaustin.common.codec.PushMessageJsonCodec.decode;
import static com.rssaustin.common.codec.PushMessageJsonCodec.encode;
import static com.rssaustin.common.enums.ChannelType.EMAIL;
import static com.rssaustin.common.enums.MessageType.REALTIME;
import static com.rssaustin.common.enums.MessageType.SUMMARY;
import static org.junit.jupiter.api.Assertions.*;

class PushMessageContractTests {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String ID = "msg-rss-kafka-0001";
    private static final String ADDRESS = "demo@example.invalid";
    private static final String TITLE = "Kafka 消费位点更新";
    private static final String BODY = "你订阅的关键词「Kafka」有新内容。\n本文介绍消费者提交位点与消息重放的关系。";
    private static final long TIME = 1767225600000L;
    private static final List<String> NUMBERS = List.of("schemaVersion", "templateId", "acceptedAt");
    private static final List<String> STRINGS = List.of("messageId", "receiver", "channel", "messageType",
            "subject", "body");
    private static final String REAL = resource("email-realtime.json");
    private static final String SUM = resource("email-summary.json");

    private static String resource(String file) {
        try (InputStream input = PushMessageContractTests.class.getResourceAsStream("/contract/v1/" + file)) {
            assertNotNull(input, file);
            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new AssertionError(file, e);
        }
    }

    private static ObjectNode fixture() throws IOException {
        return (ObjectNode) JSON.readTree(REAL);
    }

    private static Stream<String> fields() {
        return Stream.concat(NUMBERS.stream(), STRINGS.stream());
    }

    private static Stream<Arguments> samples() {
        return Stream.of(Arguments.of(REALTIME, REAL), Arguments.of(SUMMARY, SUM));
    }

    private static void assertFields(PushMessage message, MessageType type) {
        assertEquals(1, message.schemaVersion());
        assertEquals(ID, message.messageId());
        assertEquals(1001L, message.templateId());
        assertEquals(ADDRESS, message.receiver());
        assertEquals(EMAIL, message.channel());
        assertEquals(type, message.messageType());
        assertEquals(TITLE, message.subject());
        assertEquals(BODY, message.body());
        assertEquals(TIME, message.acceptedAt());
    }

    @ParameterizedTest(name = "P01-P02 {0}")
    @MethodSource("samples")
    void shouldDecodeApprovedSamples(MessageType type, String json) {
        assertFields(decode(json), type);
    }

    @Test
    void shouldDifferOnlyInMessageType() throws IOException {
        ObjectNode realtime = fixture();
        ObjectNode summary = (ObjectNode) JSON.readTree(SUM);
        assertEquals("REALTIME", realtime.remove("messageType").textValue());
        assertEquals("SUMMARY", summary.remove("messageType").textValue());
        assertEquals(8, realtime.size());
        assertEquals(realtime, summary);
        assertArrayEquals(new ChannelType[]{EMAIL}, ChannelType.values());
        assertEquals(Set.of(REALTIME, SUMMARY), Set.of(MessageType.values()));
    }

    @ParameterizedTest(name = "P04-P05 {0}")
    @MethodSource("samples")
    void shouldEncodeExactV1Json(MessageType type, String json) throws IOException {
        JsonNode root = JSON.readTree(encode(decode(json)));
        assertTrue(root.isObject());
        assertEquals(9, root.size());
        fields().forEach(field -> assertTrue(root.has(field), field));
        NUMBERS.forEach(field -> assertTrue(root.get(field).isIntegralNumber(), field));
        STRINGS.forEach(field -> assertTrue(root.get(field).isTextual(), field));
        assertEquals(1, root.get("schemaVersion").intValue());
        assertEquals(ID, root.get("messageId").textValue());
        assertEquals(1001L, root.get("templateId").longValue());
        assertEquals(ADDRESS, root.get("receiver").textValue());
        assertEquals("EMAIL", root.get("channel").textValue());
        assertEquals(type.name(), root.get("messageType").textValue());
        assertEquals(TITLE, root.get("subject").textValue());
        assertEquals(BODY, root.get("body").textValue());
        assertEquals(TIME, root.get("acceptedAt").longValue());
        assertEquals(JSON.readTree(json), root);
    }

    @ParameterizedTest(name = "P06-P07 {0}")
    @MethodSource("samples")
    void shouldRoundTripApprovedSamples(MessageType type, String json) {
        PushMessage first = decode(json);
        PushMessage second = decode(encode(first));
        assertFields(second, type);
        assertEquals(first, second);
    }

    @Test
    void shouldPreserveChineseTextAndLineFeed() {
        String body = decode(encode(decode(REAL))).body();
        assertEquals(BODY, body);
        assertEquals(1, body.chars().filter(c -> c == '\n').count());
    }

    @Test
    void shouldKeepMessageIdIndependentOfAcceptedAt() throws IOException {
        PushMessage retry = decode(fixture().put("acceptedAt", TIME + 123).toString());
        assertEquals(decode(REAL).messageId(), retry.messageId());
        assertEquals(TIME + 123, decode(encode(retry)).acceptedAt());
    }

    @ParameterizedTest(name = "P10 [{index}]")
    @ValueSource(strings = {ADDRESS, "demo+rss@example.invalid", "demo.news@example.invalid",
            "demo@news.example.invalid", "Demo_User@example.invalid"})
    void shouldAcceptSupportedEmailAddresses(String address) throws IOException {
        PushMessage message = decode(fixture().put("receiver", address).toString());
        assertEquals(address, decode(encode(message)).receiver());
    }

    @ParameterizedTest(name = "P11 [{index}]")
    @ValueSource(longs = {1L, Long.MAX_VALUE})
    void shouldPreserveValidIntegerBoundaries(long value) {
        PushMessage message = new PushMessage(1, ID, value, ADDRESS, EMAIL, REALTIME, TITLE, BODY, value);
        assertEquals(message, decode(encode(message)));
    }

    @Test
    void shouldAcceptSurroundingJsonWhitespace() {
        assertFields(decode(" \n\t" + REAL + "\r\n "), REALTIME);
    }

    private static IllegalArgumentException reject(String json, String reason) {
        IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> decode(json));
        assertEquals(reason, error.getMessage());
        return error;
    }

    @ParameterizedTest(name = "N01-N04 [{index}]")
    @NullAndEmptySource
    @ValueSource(strings = {"  ", "null", "{}"})
    void shouldRejectEmptyOrMissingDocument(String json) {
        if ("{}".equals(json)) {
            var error = assertThrows(IllegalArgumentException.class, () -> decode(json));
            assertTrue(fields().anyMatch(f -> error.getMessage().equals(f + ": missing")));
        } else {
            reject(json, "null".equals(json) ? "root: expected object" : "document: empty");
        }
    }

    static Stream<Arguments> roots() {
        return Stream.of(Arguments.of("N05", "[]"), Arguments.of("N06", "[" + REAL + "]"),
                Arguments.of("N07", "[" + REAL + "," + SUM + "]"), Arguments.of("N08-text", "\"text\""),
                Arguments.of("N08-number", "1"), Arguments.of("N08-boolean", "true"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("roots")
    void shouldRejectNonObjectRoots(String label, String json) {
        reject(json, "root: expected object");
    }

    @ParameterizedTest(name = "N09-N10 [{index}]")
    @ValueSource(strings = {"object", "null", "1", "\"text\"", "garbage"})
    void shouldRejectTrailingContent(String suffix) {
        var error = reject(REAL + ("object".equals(suffix) ? SUM : suffix), "document: invalid JSON");
        if ("garbage".equals(suffix)) {
            assertInstanceOf(JsonParseException.class, error.getCause());
        } else {
            var cause = assertInstanceOf(MismatchedInputException.class, error.getCause());
            assertTrue(cause.getOriginalMessage().contains("Trailing token"));
        }
    }

    @ParameterizedTest(name = "N11 [{index}]")
    @ValueSource(strings = {"{", "{!}"})
    void shouldRejectMalformedJson(String json) {
        assertInstanceOf(JsonParseException.class, reject(json, "document: invalid JSON").getCause());
    }

    @ParameterizedTest(name = "{0}-{1}")
    @CsvSource({"N12,messageType,\"SUMMARY\"", "N12,schemaVersion,2",
            "N13,messageType,\"REALTIME\"", "N13,schemaVersion,1"})
    void shouldRejectDuplicateFields(String label, String field, String literal) {
        String duplicate = REAL.substring(0, REAL.lastIndexOf('}')) + ",\"" + field + "\":" + literal + "}";
        var error = reject(duplicate, "document: invalid JSON");
        var cause = assertInstanceOf(JsonParseException.class, error.getCause());
        assertTrue(cause.getOriginalMessage().contains("Duplicate field"));
        assertTrue(cause.getOriginalMessage().contains(field));
    }

    @ParameterizedTest(name = "N14-{0}")
    @MethodSource("fields")
    void shouldRejectMissingRequiredFields(String field) throws IOException {
        ObjectNode root = fixture();
        root.remove(field);
        reject(root.toString(), field + ": missing");
    }

    @ParameterizedTest(name = "N15-{0}")
    @MethodSource("fields")
    void shouldRejectNullRequiredFields(String field) throws IOException {
        reject(fixture().putNull(field).toString(), field + ": null");
    }

    @ParameterizedTest(name = "{0}-{1}")
    @CsvSource({"N16,sendAccount", "N17,@type", "N17,@class", "N18,contentModel", "N19,extra", "N20,version"})
    void shouldRejectUnexpectedFieldSets(String label, String key) throws IOException {
        ObjectNode root = fixture().put(key, 1);
        if (label.equals("N20")) {
            root.remove("schemaVersion");
            assertEquals(9, root.size());
            reject(root.toString(), "schemaVersion: missing");
        } else {
            reject(root.toString(), "document: unexpected field");
        }
    }

    // 保留 1.0、1e12 和超范围整数的原始 JSON 字面量。
    private static String withLiteral(String field, String literal) throws IOException {
        ObjectNode root = fixture();
        assertNotNull(root.remove(field));
        return "{\"" + field + "\":" + literal + "," + root.toString().substring(1);
    }

    @ParameterizedTest(name = "{0} [{index}]")
    @CsvSource({"N21,0,unsupported version", "N21,-1,unsupported version", "N21,2,unsupported version",
            "N22,\"1\",expected integer", "N22,1.0,expected integer"})
    void shouldRejectInvalidSchemaVersions(String label, String literal, String reason) throws IOException {
        reject(withLiteral("schemaVersion", literal), "schemaVersion: " + reason);
    }

    @ParameterizedTest(name = "{0} [{index}]")
    @CsvSource({"N23,\"SMS\",unsupported value", "N23,\"MOCK\",unsupported value",
            "N24,\"email\",unsupported value", "N25,0,expected string", "N25,40,expected string",
            "N25,\"0\",unsupported value"})
    void shouldRejectInvalidChannels(String label, String literal, String reason) throws IOException {
        reject(withLiteral("channel", literal), "channel: " + reason);
    }

    @ParameterizedTest(name = "{0} [{index}]")
    @CsvSource({"N26,\"NOTICE\",unsupported value", "N26,\"UNKNOWN\",unsupported value",
            "N27,\"realtime\",unsupported value", "N28,0,expected string", "N28,1,expected string",
            "N28,\"1\",unsupported value"})
    void shouldRejectInvalidMessageTypes(String label, String literal, String reason) throws IOException {
        reject(withLiteral("messageType", literal), "messageType: " + reason);
    }

    @ParameterizedTest(name = "{0}-{1} [{index}]")
    @CsvSource({"N29,templateId,0", "N29,templateId,-1", "N30,acceptedAt,0", "N30,acceptedAt,-1"})
    void shouldRejectNonPositiveNumbers(String label, String field, String literal) throws IOException {
        reject(withLiteral(field, literal), field + ": must be positive");
    }

    static Stream<Arguments> integers() {
        return NUMBERS.stream().flatMap(field -> {
            boolean version = field.equals("schemaVersion");
            return Stream.of(
                    Arguments.of("N31", field, "\"1\"", "expected integer"),
                    Arguments.of("N32", field, "1.9", "expected integer"),
                    Arguments.of("N33", field, "1e0", "expected integer"),
                    Arguments.of(version ? "N35" : "N34", field,
                            version ? "2147483648" : "9223372036854775808", "out of range"));
        });
    }

    @ParameterizedTest(name = "{0}-{1}")
    @MethodSource("integers")
    void shouldRejectInvalidIntegerRepresentations(String label, String field, String literal, String reason)
            throws IOException {
        reject(withLiteral(field, literal), field + ": " + reason);
    }

    static Stream<Arguments> wrongTypes() {
        return Stream.concat(
                STRINGS.stream().map(f -> Arguments.of("N36", f, "123", "expected string")),
                fields().flatMap(f -> Stream.of("true", "{}", "[]").map(value -> NUMBERS.contains(f)
                        ? Arguments.of("N38", f, value, "expected integer")
                        : Arguments.of("N37", f, value, "expected string"))));
    }

    @ParameterizedTest(name = "{0}-{1} [{index}]")
    @MethodSource("wrongTypes")
    void shouldRejectWrongJsonTypes(String label, String field, String literal, String reason) throws IOException {
        reject(withLiteral(field, literal), field + ": " + reason);
    }

    @ParameterizedTest(name = "{0}-{1} [{index}]")
    @CsvSource({"N39,messageId,''", "N39,messageId,'  '", "N40,subject,''", "N40,subject,'  '",
            "N41,body,''", "N41,body,'  '"})
    void shouldRejectBlankBusinessText(String label, String field, String value) throws IOException {
        reject(fixture().put(field, value).toString(), field + ": must not be blank");
    }

    static Stream<Arguments> receivers() throws IOException {
        var cases = Stream.<Arguments>builder();
        for (String address : List.of("", " ", "demo", "@example.invalid", "demo@", "demo@@example.invalid",
                "demo@example", "用户@example.invalid")) {
            cases.add(Arguments.of("N42", JSON.writeValueAsString(address)));
        }
        for (String address : List.of("demo..news@example.invalid", ".demo@example.invalid", "demo.@example.invalid",
                "demo@-example.invalid", "demo@example-.invalid", "demo@example..invalid")) {
            cases.add(Arguments.of("N46", JSON.writeValueAsString(address)));
        }
        for (String separator : List.of(",", ";")) {
            cases.add(Arguments.of("N43", JSON.writeValueAsString(ADDRESS + separator + "b@example.invalid")));
        }
        cases.add(Arguments.of("N44", "[\"demo@example.invalid\"]"));
        cases.add(Arguments.of("N44", "[\"demo@example.invalid\",\"b@example.invalid\"]"));
        for (String address : List.of("Demo <" + ADDRESS + ">", " " + ADDRESS, ADDRESS + " ")) {
            cases.add(Arguments.of("N45", JSON.writeValueAsString(address)));
        }
        cases.add(Arguments.of("N45", JSON.writeValueAsString(ADDRESS + "\n")));
        return cases.build();
    }

    @ParameterizedTest(name = "{0} [{index}]")
    @MethodSource("receivers")
    void shouldRejectInvalidReceivers(String label, String literal) throws IOException {
        reject(withLiteral("receiver", literal), label.equals("N44")
                ? "receiver: expected string" : "receiver: expected one ASCII email address");
    }

    @Test
    void shouldRejectNullMessageOnEncode() {
        var error = assertThrows(IllegalArgumentException.class, () -> encode(null));
        assertEquals("message: required", error.getMessage());
    }

    @ParameterizedTest(name = "Record-{0}")
    @CsvSource({"schemaVersion,unsupported version", "messageId,must not be blank",
            "templateId,must be positive", "receiver,expected one ASCII email address", "channel,required",
            "messageType,required", "subject,must not be blank", "body,must not be blank",
            "acceptedAt,must be positive"})
    void shouldRejectInvalidDirectConstruction(String field, String reason) {
        var error = assertThrows(IllegalArgumentException.class, () -> new PushMessage(
                field.equals("schemaVersion") ? 2 : 1,
                field.equals("messageId") ? " " : ID,
                field.equals("templateId") ? 0 : 1001,
                field.equals("receiver") ? "invalid" : ADDRESS,
                field.equals("channel") ? null : EMAIL,
                field.equals("messageType") ? null : REALTIME,
                field.equals("subject") ? " " : TITLE,
                field.equals("body") ? " " : BODY,
                field.equals("acceptedAt") ? 0 : TIME));
        assertEquals(field + ": " + reason, error.getMessage());
    }
}
