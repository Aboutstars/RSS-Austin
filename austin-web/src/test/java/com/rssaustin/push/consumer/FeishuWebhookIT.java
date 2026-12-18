package com.rssaustin.push.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.RssPushApplication;
import com.rssaustin.push.feishu.FeishuConfiguration;
import com.rssaustin.push.feishu.FeishuMessage;
import com.rssaustin.push.feishu.FeishuWebhookTests.Peer;
import com.rssaustin.push.feishu.FeishuWebhookTests.Reply;
import com.rssaustin.push.mail.QqSmtpConfiguration;
import com.rssaustin.push.mail.SmtpDispatchGate;
import com.rssaustin.push.rule.DeliveryStore;
import com.rssaustin.push.rule.TemporaryRedis;
import java.net.URI;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(210)
class FeishuWebhookIT {
    private static final TopicPartition RT = new TopicPartition("rss.feishu.realtime", 0);
    private static final TopicPartition SUM = new TopicPartition("rss.feishu.summary", 0);
    private static final TopicPartition EMAIL = new TopicPartition("rss.email.realtime", 0);
    private static final TopicPartition TRACE = new TopicPartition("rss.push.trace.v1", 0);
    private static final String ALIAS = "test-group";
    private static final ObjectMapper JSON = new ObjectMapper();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "offline.browser", matches = "true")
    void browserSameOrigin(@org.junit.jupiter.api.io.TempDir Path site) throws Exception {
        try (var fixture = new Fixture(); var peer = new Peer()) {
            fixture.browserSite = OfflineBrowser.stage(site);
            fixture.start();
            try (var app = fixture.app(peer, "initialize")) {
                ready(app);
                OfflineBrowser.check(app, site, "FEISHU", ALIAS, List.of(ALIAS, "unlisted-group"));
                await(() -> fixture.committed(RT) == 2, "browser success and replay committed");
                assertEquals(2, fixture.end(RT));
                assertEquals(1, peer.requests.get());
            }
        }
    }

    @Test void signedDeliveryIsolatedByChannelAndHistoricalPermitDoesNotSendAgain() throws Exception {
        try (var fixture = new Fixture(); var peer = new Peer()) {
            fixture.start();
            fixture.oldEmail();
            ConsumerRecord<byte[], byte[]> original;
            try (var app = fixture.app(peer, "initialize")) {
                ready(app);
                assertEquals(404, post(app, "/send", Map.of()).statusCode());
                assertEquals(400, post(app, "/send/feishu", Map.of("messageId", "invalid", "templateId", 1,
                        "channel", "EMAIL", "messageType", "REALTIME", "targetAlias", ALIAS, "text", "not routed")).statusCode());
                assertEquals(400, send(app, "unknown-alias", "REALTIME", "blocked", "unlisted-group").statusCode());
                assertEquals(400, post(app, "/send/feishu", Map.of("messageId", "url", "templateId", 1,
                        "channel", "FEISHU", "messageType", "REALTIME", "targetAlias", ALIAS, "text", "blocked",
                        "webhook", "http://127.0.0.1:1/forbidden")).statusCode());
                assertEquals(0, fixture.end(RT));
                assertEquals(0, peer.requests.get());
                assertEquals(202, send(app, "feishu-rt", "REALTIME", "本地实时\n纯文本", ALIAS).statusCode());
                await(() -> fixture.committed(RT) == 1 && observed(app, "feishu-rt", "CHANNEL", "FEISHU_ACCEPTED"),
                        "real-time Feishu accepted and committed");
                assertEquals("本地实时\n纯文本", peer.lastText.get());
                original = fixture.read(RT, 0);
                assertEquals("feishu-rt", FeishuMessage.decode(original.value()).messageId());
                assertNotNull(original.headers().lastHeader(SmtpDispatchGate.HEADER));
                assertEquals(202, send(app, "feishu-rt", "REALTIME", "本地实时\n纯文本", ALIAS).statusCode());
                await(() -> fixture.committed(RT) == 2 && observed(app, "feishu-rt", "RULE", "COMPLETED_REPLAY"), "same-id replay");
                assertEquals(1, peer.requests.get());
                assertEquals(202, send(app, "feishu-limited", "REALTIME", "本地实时\n纯文本", ALIAS).statusCode());
                await(() -> fixture.committed(RT) == 3 && observed(app, "feishu-limited", "RULE", "LIMITED"), "content rule");
                assertEquals(1, peer.requests.get());
                assertEquals(202, send(app, "feishu-summary", "SUMMARY", "本地汇总", ALIAS).statusCode());
                await(() -> fixture.committed(SUM) == 1 && observed(app, "feishu-summary", "CHANNEL", "FEISHU_ACCEPTED"),
                        "summary Feishu accepted and committed");
                assertEquals("feishu-summary", FeishuMessage.decode(fixture.read(SUM, 0).value()).messageId());
                assertEquals(2, peer.requests.get());
                assertEquals(2, peer.verified.get());
                assertEquals(new Quota(2, 2), fixture.quota());
                assertEquals(1, fixture.end(EMAIL));
                assertFalse(observed(app, "existing-email", "CHANNEL", "FEISHU_ACCEPTED"));
                assertEquals(DeliveryStore.State.ABSENT, app.getBean(DeliveryStore.class).status("feishu-rt").state());
                assertTrue(fixture.committed(TRACE) > 0);
            }
            try (var redis = fixture.business.connect()) {
                assertEquals(1, redis.del(fixture.deliveryKey("feishu-rt")));
            }
            try (var restarted = fixture.app(peer, "resume")) {
                ready(restarted);
                assertEquals(3, fixture.end(RT));
                assertEquals(3, fixture.repeat(original));
                await(() -> observed(restarted, "feishu-rt", "RULE", "ERROR"), "old permit at snapshot end blocked");
                assertEquals(3, fixture.committed(RT));
                assertEquals(4, fixture.end(RT));
                assertEquals(2, peer.requests.get());
                assertEquals(new Quota(2, 2), fixture.quota());
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Reply.class, names = {"BAD_SIGNATURE", "RATE_CODE", "TIMEOUT"})
    void providerFailureLimitOrTimeoutRemainsNonCommittableOnSameGroupRestart(Reply reply) throws Exception {
        String expected = switch (reply) {
            case BAD_SIGNATURE -> "FAILED";
            case RATE_CODE -> "FEISHU_RATE_LIMITED";
            case TIMEOUT -> "UNKNOWN";
            default -> throw new AssertionError(reply);
        };
        try (var fixture = new Fixture(); var peer = new Peer()) {
            fixture.start();
            peer.reply.set(reply);
            try (var app = fixture.app(peer, "initialize")) {
                ready(app);
                assertEquals(0, fixture.committed(RT));
                assertEquals(202, send(app, "feishu-fault", "REALTIME", "fixture attempt", ALIAS).statusCode());
                await(() -> observed(app, "feishu-fault", "CHANNEL", expected)
                        && observed(app, "feishu-fault", "WRITEBACK", reply == Reply.TIMEOUT ? "UNKNOWN" : "FAILED"),
                        "provider result written and projected");
                assertEquals(1, peer.requests.get());
                assertEquals(1, peer.verified.get());
                assertEquals(0, fixture.committed(RT));
                assertEquals(1, fixture.end(RT));
                assertEquals("feishu-fault", FeishuMessage.decode(fixture.read(RT, 0).value()).messageId());
                assertEquals(new Quota(1, 1), fixture.quota());
                var status = app.getBean(DeliveryStore.class).feishuStatus("feishu-fault").state();
                assertEquals(reply == Reply.TIMEOUT ? DeliveryStore.State.UNKNOWN : DeliveryStore.State.FAILED, status);
            }
            peer.reply.set(Reply.ACCEPT);
            try (var restarted = fixture.app(peer, "resume")) {
                await(() -> observed(restarted, "feishu-fault", "RULE", "ERROR"), "blocked same-group replay");
                assertFalse(restarted.getBean(SmtpDispatchGate.class).ready());
                assertEquals(0, fixture.committed(RT));
                assertEquals(1, fixture.end(RT));
                assertEquals(1, peer.requests.get());
                assertEquals(new Quota(1, 1), fixture.quota());
            }
        }
    }

    @Test void directKafkaRecordForUnlistedGroupCannotReachWebhook() throws Exception {
        try (var fixture = new Fixture(); var peer = new Peer()) {
            fixture.start();
            try (var app = fixture.app(peer, "initialize")) {
                ready(app);
                var denied = new FeishuMessage(2, "unlisted-record", 7, "FEISHU", MessageType.REALTIME,
                        "other-group", "not allowed", System.currentTimeMillis());
                assertEquals(0, fixture.append(denied));
                await(() -> observed(app, "unlisted-record", "RULE", "RECIPIENT_NOT_ALLOWED"), "broker alias denied");
                await(() -> !app.getBean(SmtpDispatchGate.class).ready(), "invalid alias closed protected gate");
                assertEquals(0, fixture.committed(RT));
                assertEquals(1, fixture.end(RT));
                assertEquals(0, peer.requests.get());
                assertEquals(new Quota(0, 0), fixture.quota());
                assertEquals(DeliveryStore.State.ABSENT, app.getBean(DeliveryStore.class).feishuStatus("unlisted-record").state());
            }
            assertEquals(0, fixture.committed(RT));
        }
    }

    private static void ready(ServletWebServerApplicationContext app) throws Exception {
        await(() -> app.getBean(SmtpDispatchGate.class).ready(), "Feishu readiness");
    }

    private static void await(BooleanSupplier condition, String message) throws Exception {
        long until = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= until) fail(message);
            Thread.sleep(80);
        }
    }

    private HttpResponse<String> send(ServletWebServerApplicationContext app, String id, String type, String text, String alias)
            throws Exception {
        return post(app, "/send/feishu", Map.of("messageId", id, "templateId", 7, "channel", "FEISHU",
                "messageType", type, "targetAlias", alias, "text", text));
    }

    private HttpResponse<String> post(ServletWebServerApplicationContext app, String path, Map<String, ?> content)
            throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app.getWebServer().getPort() + path))
                        .timeout(Duration.ofSeconds(8)).header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(content))).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private boolean observed(ServletWebServerApplicationContext app, String id, String stage, String status) {
        try {
            var reply = post(app, "/local/trace/query", Map.of("messageId", id));
            assertEquals(200, reply.statusCode());
            JsonNode attempts = JSON.readTree(reply.body()).path("attempts");
            for (var attempt : attempts) for (var node : attempt.path("nodes")) {
                if (stage.equals(node.path("stage").asText()) && status.equals(node.path("status").asText())) return true;
            }
            return false;
        } catch (Exception failure) {
            throw new IllegalStateException("Local Feishu trace unavailable");
        }
    }

    private record Quota(int day, long window) {}

    private static final class Fixture implements AutoCloseable {
        private Path browserSite;
        final String id = UUID.randomUUID().toString();
        final TemporaryKafka kafka = new TemporaryKafka(Path.of(System.getProperty("feishu.it.kafka-home", "D:/kafka/kafka_2.13-4.3.2")));
        final TemporaryRedis business = new TemporaryRedis(Path.of(System.getProperty("feishu.it.redis", "D:/redis/redis-server.exe")), true);
        final TemporaryRedis trace = new TemporaryRedis(Path.of(System.getProperty("feishu.it.redis", "D:/redis/redis-server.exe")));
        final Path directory = Files.createDirectory(Files.createDirectories(Path.of("target", "feishu-webhook")).resolve(id));
        private boolean started;

        Fixture() throws Exception {}

        void start() throws Exception {
            kafka.start(1, 1);
            kafka.verifyIdentity();
            kafka.admin.createTopics(List.of(new NewTopic(RT.topic(), 1, (short) 1), new NewTopic(SUM.topic(), 1, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS);
            kafka.createTraceTopic(1);
            business.start();
            trace.start();
            started = true;
        }

        ServletWebServerApplicationContext app(Peer peer, String mode) throws Exception {
            kafka.verifyIdentity();
            var config = new ArrayList<>(List.of("--server.address=127.0.0.1", "--server.port=0",
                    "--rss.kafka.bootstrap-servers=" + kafka.address(), "--rss.kafka.realtime=" + RT.topic(),
                    "--rss.kafka.summary=" + SUM.topic(), "--rss.push.trace.bootstrap-servers=" + kafka.address(),
                    "--rss.push.feishu.bootstrap-servers=" + kafka.address(), "--rss.push.feishu.cluster-id=" + kafka.clusterId(),
                    "--rss.push.feishu.enabled=true", "--rss.push.feishu.aliases=" + ALIAS,
                    "--rss.push.feishu.deployment-id=" + id, "--rss.push.feishu.deployment-mode=" + mode,
                    "--rss.push.feishu.state-directory=" + directory.toAbsolutePath(),
                    "--rss.push.feishu.delivery-directory=" + business.directory(), "--rss.push.feishu.trace-directory=" + trace.directory(),
                    "--rss.push.delivery.enabled=true", "--rss.push.delivery.host=127.0.0.1",
                    "--rss.push.delivery.port=" + business.address().substring(10), "--rss.push.delivery.run-id=" + business.runId(),
                    "--rss.push.delivery.daily=8", "--rss.push.delivery.limit=1",
                    "--rss.push.trace.publish-enabled=true", "--rss.push.trace.projector-enabled=true",
                    "--rss.push.trace.query-enabled=true", "--rss.push.trace.group=" + group(TRACE),
                    "--rss.push.trace.redis.host=127.0.0.1", "--rss.push.trace.redis.port=" + trace.address().substring(10),
                    "--rss.push.trace.redis.run-id=" + trace.runId(), "--logging.level.org.apache.kafka=WARN"));
            kafka.admin.describeTopics(List.of(RT.topic(), SUM.topic(), TRACE.topic())).allTopicNames()
                    .get(5, TimeUnit.SECONDS).forEach((topic, details) -> config.add("--rss.push.feishu.topic-id." + topic + "=" + details.topicId()));
            if (browserSite != null) config.add("--spring.web.resources.static-locations=" + browserSite.toUri());
            return (ServletWebServerApplicationContext) new SpringApplicationBuilder(RssPushApplication.class)
                    .profiles("local-kafka", "local-trace", "feishu-webhook").initializers(context -> {
                        FeishuConfiguration.BotSource bots = ignored -> peer.bot();
                        context.getBeanFactory().registerSingleton("fixtureFeishuBots", bots);
                        context.getBeanFactory().registerSingleton("fixtureRedisCredentials", new QqSmtpConfiguration.LocalCredentials() {
                            @Override public String authorization() { throw new AssertionError("Feishu asked for QQ credentials"); }
                            @Override public String businessRedis() { return business.fixtureCredential(); }
                            @Override public String traceRedis() { return trace.fixtureCredential(); }
                        });
                    }).run(config.toArray(String[]::new));
        }

        private String group(TopicPartition partition) {
            return (partition.equals(TRACE) ? "rss.trace.timeline.v1" : "rss.push." + partition.topic().substring(4)) + "-" + id;
        }

        long committed(TopicPartition partition) {
            try {
                var points = kafka.admin.listConsumerGroupOffsets(group(partition)).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                return points.containsKey(partition) ? points.get(partition).offset() : -1;
            } catch (Exception failure) {
                throw new IllegalStateException("Local Admin committed unavailable");
            }
        }

        long end(TopicPartition partition) throws Exception {
            return kafka.admin.listOffsets(Map.of(partition, OffsetSpec.latest())).partitionResult(partition)
                    .get(5, TimeUnit.SECONDS).offset();
        }

        private KafkaProducer<byte[], byte[]> producer() {
            return new KafkaProducer<>(Map.of("bootstrap.servers", kafka.address(), "acks", "all"),
                    new ByteArraySerializer(), new ByteArraySerializer());
        }

        void oldEmail() throws Exception {
            kafka.verifyIdentity();
            var message = new PushMessage(1, "existing-email", 1, "mock@example.invalid", ChannelType.EMAIL,
                    MessageType.REALTIME, "old", "existing test data", System.currentTimeMillis());
            try (var writer = producer()) {
                writer.send(new ProducerRecord<>(EMAIL.topic(), 0, message.messageId().getBytes(StandardCharsets.UTF_8),
                        PushMessageJsonCodec.encode(message).getBytes(StandardCharsets.UTF_8))).get(5, TimeUnit.SECONDS);
            }
        }

        ConsumerRecord<byte[], byte[]> read(TopicPartition partition, long offset) throws Exception {
            try (var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", kafka.address(),
                    "enable.auto.commit", false, "auto.offset.reset", "none"),
                    new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
                reader.assign(List.of(partition));
                reader.seek(partition, offset);
                var deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline) {
                    for (var record : reader.poll(Duration.ofMillis(250))) if (record.offset() == offset) return record;
                }
                throw new AssertionError("Feishu record not observed");
            }
        }

        long repeat(ConsumerRecord<byte[], byte[]> record) throws Exception {
            kafka.verifyIdentity();
            try (var writer = producer()) {
                return writer.send(new ProducerRecord<>(record.topic(), record.partition(), record.key(), record.value(),
                        record.headers())).get(5, TimeUnit.SECONDS).offset();
            }
        }

        long append(FeishuMessage message) throws Exception {
            kafka.verifyIdentity();
            try (var producer = producer()) {
                return producer.send(new ProducerRecord<>(RT.topic(), RT.partition(),
                        message.messageId().getBytes(StandardCharsets.UTF_8), message.encode().getBytes(StandardCharsets.UTF_8)))
                        .get(5, TimeUnit.SECONDS).offset();
            }
        }

        String deliveryKey(String id) throws Exception {
            var digest = MessageDigest.getInstance("SHA-256");
            var bytes = id.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array());
            return "rss:feishu:id:v2:" + HexFormat.of().formatHex(digest.digest(bytes));
        }

        Quota quota() {
            try (var redis = business.connect()) {
                int day = redis.keys("rss:feishu:daily:v2:*").stream().mapToInt(key -> Integer.parseInt(redis.get(key))).sum();
                long window = redis.keys("rss:feishu:content:v2:*").stream().mapToLong(redis::zcard).sum();
                assertTrue(redis.keys("rss:email:*").isEmpty());
                return new Quota(day, window);
            }
        }

        private void clean(TemporaryRedis redis, String prefix) {
            try (var client = redis.connect()) {
                var keys = client.keys("*");
                assertTrue(keys.stream().allMatch(key -> key.startsWith(prefix)));
                for (String key : keys) client.del(key);
            }
        }

        @Override public void close() throws Exception {
            try (kafka; business; trace) {
                if (started) {
                    clean(business, "rss:feishu:");
                    clean(trace, "rss:trace:");
                }
            }
        }
    }
}
