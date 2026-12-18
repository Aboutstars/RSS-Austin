package com.rssaustin.push.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.RssPushApplication;
import com.rssaustin.push.mail.QqSmtpConfiguration;
import com.rssaustin.push.mail.QqSmtpTransportTests;
import com.rssaustin.push.mail.SmtpDispatchGate;
import com.rssaustin.push.rule.DeliveryStore;
import com.rssaustin.push.rule.TemporaryRedis;
import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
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
class QqSmtpDeliveryIT {
    private static final String RECIPIENT = "recipient@example.invalid";
    private static final TopicPartition RT = new TopicPartition("rss.email.realtime", 0);
    private static final TopicPartition SUM = new TopicPartition("rss.email.summary", 0);
    private static final TopicPartition TRACE = new TopicPartition("rss.push.trace.v1", 0);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static SmtpProtocolPeer.Tls tls;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    @BeforeAll static void certificate() throws Exception {
        tls = SmtpProtocolPeer.localTls(Files.createTempDirectory(Path.of("target"), "qq-smtp-cert-"));
    }

    @Test
    @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named = "offline.browser", matches = "true")
    void browserSameOrigin(@org.junit.jupiter.api.io.TempDir Path site) throws Exception {
        try (var fixture = new Fixture(); var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT)) {
            fixture.browserSite = OfflineBrowser.stage(site);
            fixture.start();
            try (var app = fixture.app(peer, "initialize")) {
                ready(app);
                OfflineBrowser.check(app, site, "EMAIL", RECIPIENT, List.of());
                await(() -> fixture.committed(RT) == 2, "browser success and replay committed");
                assertEquals(2, fixture.end(RT));
                assertEquals(1, peer.completeData.get());
            }
        }
    }

    @Test void readyIngressProducesBothRoutesAndOldPermitAtExactEndCannotResend() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.start();
            ConsumerRecord<byte[], byte[]> original;
            var loseReply = new AtomicBoolean(true);
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var app = fixture.app(peer, "initialize", () -> {}, loseReply)) {
                ready(app);
                assertEquals(400, send(app, "qq-disallowed", "REALTIME", "no", "other@example.invalid").statusCode());
                assertEquals(0, fixture.committed(RT));
                assertEquals(202, send(app, "qq-rt", "REALTIME", "headline", RECIPIENT).statusCode());
                await(() -> hasChannel(app, "qq-rt", "SMTP_ACCEPTED") && hasTrace(app, "qq-rt", "ERROR"),
                        "SMTP accepted but writeback reply not confirmed");
                assertEquals(1, peer.completeData.get());
                assertEquals(1, peer.accepted.get());
                assertEquals(0, fixture.committed(RT));
                assertFalse(loseReply.get());
                assertEquals(DeliveryStore.State.COMPLETED, app.getBean(DeliveryStore.class).status("qq-rt").state());
                original = fixture.read(RT, 0);
                assertNotNull(original.headers().lastHeader(SmtpDispatchGate.HEADER));
            }
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var app = fixture.app(peer, "resume")) {
                ready(app);
                await(() -> hasTrace(app, "qq-rt", "COMPLETED_REPLAY"), "original RT replay");
                assertEquals(1, fixture.committed(RT));
                assertEquals(1, fixture.end(RT));
                assertEquals(0, peer.sessions.get());
                assertEquals(202, send(app, "qq-sum", "SUMMARY", "summary", RECIPIENT).statusCode());
                await(() -> fixture.committed(SUM) == 1, "SUM commit");
                assertEquals(202, send(app, "qq-filter", "REALTIME", "headline", RECIPIENT).statusCode());
                await(() -> fixture.committed(RT) == 2, "rule rejection commit");
                await(() -> hasChannel(app, "qq-rt", "SMTP_ACCEPTED")
                        && hasChannel(app, "qq-sum", "SMTP_ACCEPTED")
                        && hasTrace(app, "qq-filter", "LIMITED"), "projected results");
                assertFalse(hasTrace(app, "qq-filter", "STARTED"));
                assertEquals(1, peer.completeData.get());
                assertEquals(1, peer.accepted.get());
                assertEquals(2, fixture.dayCount());
                assertEquals(DeliveryStore.State.COMPLETED, app.getBean(DeliveryStore.class).status("qq-rt").state());
                assertTrue(fixture.committed(TRACE) > 0);
            }
            // Remove only the known synthetic ID key of the verified fixture; no resets/extra records.
            try (var client = fixture.business.connect()) {
                var matches = client.keys("rss:email:id:v1:*").stream()
                        .filter(key -> "COMPLETED".equals(client.hget(key, "state")))
                        .filter(key -> client.hget(key, "fingerprint") != null).toList();
                assertEquals(2, matches.size());
                String key = fixture.deliveryKey("qq-rt");
                assertTrue(matches.contains(key));
                assertEquals(1, client.del(key));
            }
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var restarted = fixture.app(peer, "resume")) {
                ready(restarted);
                assertEquals(DeliveryStore.State.ABSENT, restarted.getBean(DeliveryStore.class).status("qq-rt").state());
                long end = fixture.end(RT);
                assertEquals(2, end);
                assertEquals(end, fixture.repeat(original));
                await(() -> !restarted.getBean(SmtpDispatchGate.class).ready(), "stopped on replay without state");
                assertEquals(end, fixture.committed(RT));
                assertEquals(0, peer.sessions.get());
                assertEquals(2, fixture.dayCount());
                assertEquals(503, send(restarted, "qq-closed", "REALTIME", "later", RECIPIENT).statusCode());
                assertEquals(end + 1, fixture.end(RT));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = SmtpProtocolPeer.Mode.class, names = {"DROP_FINAL", "REJECT_FINAL"})
    void failedOrUnknownFinalReplyNeverResendsOriginalOffset(SmtpProtocolPeer.Mode mode) throws Exception {
        String outcome = mode == SmtpProtocolPeer.Mode.REJECT_FINAL ? "FAILED" : "UNKNOWN";
        try (var fixture = new Fixture()) {
            fixture.start();
            try (var peer = new SmtpProtocolPeer(tls, mode);
                 var app = fixture.app(peer, "initialize")) {
                ready(app);
                assertEquals(0, fixture.committed(RT));
                assertEquals(202, send(app, "qq-unknown", "REALTIME", "unknown", RECIPIENT).statusCode());
                await(() -> hasChannel(app, "qq-unknown", outcome) && hasTrace(app, "qq-unknown", "WRITEBACK"),
                        "non-accepted writeback projected");
                assertEquals(1, peer.completeData.get());
                assertEquals(0, peer.accepted.get());
                assertEquals(0, fixture.committed(RT));
                assertEquals(DeliveryStore.State.valueOf(outcome), app.getBean(DeliveryStore.class).status("qq-unknown").state());
                assertEquals(new Quota(1, 1), fixture.quota());
                assertEquals("qq-unknown", fixture.idAt(RT, 0));
            }
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var restarted = fixture.app(peer, "resume")) {
                await(() -> hasTrace(restarted, "qq-unknown", "ERROR"), "same-group replay stopped");
                assertFalse(restarted.getBean(SmtpDispatchGate.class).ready());
                assertEquals(0, fixture.committed(RT));
                assertEquals(1, fixture.end(RT));
                assertEquals(0, peer.sessions.get());
                assertEquals(new Quota(1, 1), fixture.quota());
                assertEquals("qq-unknown", fixture.idAt(RT, 0));
            }
        }
    }

    @Test void listenerTimesOutWithLiveSmtpThenOriginalOwnerPersistsAcknowledgementWithoutCommit() throws Exception {
        var entered = new CountDownLatch(1);
        var releaseRule = new CountDownLatch(1);
        var once = new AtomicBoolean(true);
        var startedAt = new AtomicLong();
        try (var fixture = new Fixture()) {
            fixture.start();
            Runnable delayRule = () -> {
                if (!Thread.currentThread().getName().startsWith("rss-rt-") || !once.compareAndSet(true, false)) return;
                startedAt.set(System.nanoTime());
                entered.countDown();
                try {
                    if (!releaseRule.await(20, TimeUnit.SECONDS)) throw new AssertionError("Rule was not released");
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Rule interrupted too early");
                }
            };
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.HOLD_FINAL);
                 var app = fixture.app(peer, "initialize", delayRule)) {
                try {
                    ready(app);
                    assertEquals(202, send(app, "qq-late-250", "REALTIME", "late", RECIPIENT).statusCode());
                    assertTrue(entered.await(6, TimeUnit.SECONDS));
                    assertEquals(0, fixture.committed(RT));
                    long delay = startedAt.get() + Duration.ofMillis(17_700).toNanos() - System.nanoTime();
                    if (delay > 0) TimeUnit.NANOSECONDS.sleep(delay);
                    releaseRule.countDown();
                    peer.message.get(3, TimeUnit.SECONDS);
                    assertTrue(app.getBean(SmtpDispatchGate.class).ready(), "SMTP must enter DATA before listener cancels");
                    assertEquals(0, peer.accepted.get());
                    assertEquals(DeliveryStore.State.PROCESSING,
                            app.getBean(DeliveryStore.class).status("qq-late-250").state());
                    await(() -> !app.getBean(SmtpDispatchGate.class).ready(), "listener waiting deadline elapsed");
                    assertEquals(0, peer.accepted.get());
                    assertEquals(0, fixture.committed(RT));
                    peer.releaseFinal();
                    peer.awaitExit();
                    assertEquals(1, peer.accepted.get());
                    assertEquals(1, peer.sessions.get());
                    await(() -> app.getBean(DeliveryStore.class).status("qq-late-250").state() == DeliveryStore.State.COMPLETED,
                            "original owner persisted SMTP reply after listener cancellation");
                    await(() -> hasChannel(app, "qq-late-250", "SMTP_ACCEPTED"), "projected late SMTP reply");
                    assertEquals(0, fixture.committed(RT));
                    assertEquals(new Quota(1, 1), fixture.quota());
                } finally {
                    releaseRule.countDown();
                    peer.releaseFinal();
                }
            }
            assertEquals(0, fixture.committed(RT));
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var restarted = fixture.app(peer, "resume")) {
                ready(restarted);
                await(() -> hasTrace(restarted, "qq-late-250", "COMPLETED_REPLAY"), "restart read same record");
                assertEquals(1, fixture.committed(RT));
                assertEquals(1, fixture.end(RT));
                assertEquals("qq-late-250", fixture.idAt(RT, 0));
                assertEquals(0, peer.sessions.get());
                assertEquals(new Quota(1, 1), fixture.quota());
            }
        }
    }

    @Test void brokerRecipientOutsideWhitelistStopsWithoutChangingEitherQuota() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.start();
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var app = fixture.app(peer, "initialize")) {
                ready(app);
                assertEquals(new Quota(0, 0), fixture.quota());
                assertEquals(0, fixture.append("qq-foreign", "outside@example.invalid"));
                await(() -> hasTrace(app, "qq-foreign", "RECIPIENT_NOT_ALLOWED"), "foreign recipient blocked");
                assertEquals(0, fixture.committed(RT));
                assertEquals("qq-foreign", fixture.idAt(RT, 0));
                assertEquals(new Quota(0, 0), fixture.quota());
                assertEquals(0, peer.sessions.get());
                assertEquals(DeliveryStore.State.ABSENT, app.getBean(DeliveryStore.class).status("qq-foreign").state());
            }
            assertEquals(0, fixture.committed(RT));
        }
    }

    @Test void freshDeploymentRefusesExistingBacklogWithoutCreatingBaselines() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.start();
            assertEquals(0, fixture.append("qq-old-backlog", RECIPIENT));
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT)) {
                var failed = assertThrows(RuntimeException.class, () -> fixture.app(peer, "initialize"));
                assertTrue(org.springframework.core.NestedExceptionUtils.getMostSpecificCause(failed)
                        .getMessage().contains("QQ SMTP deployment identity or baseline not verified"));
                assertEquals(0, peer.sessions.get());
                assertEquals(1, fixture.end(RT));
                assertEquals("qq-old-backlog", fixture.idAt(RT, 0));
                assertEquals(-1, fixture.committed(RT));
                assertEquals(-1, fixture.committed(SUM));
                assertEquals(-1, fixture.committed(TRACE));
                assertFalse(Files.exists(fixture.stateDirectory.resolve("deployment.state")));
                try (var business = fixture.business.connect()) { assertEquals(0, business.dbSize()); }
                try (var trace = fixture.trace.connect()) { assertEquals(0, trace.dbSize()); }
            }
        }
    }

    @Test void conflictingFingerprintLeavesBothQuotasAndOriginalStateIntact() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.start();
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var app = fixture.app(peer, "initialize")) {
                ready(app);
                assertEquals(202, send(app, "qq-conflict", "REALTIME", "original", RECIPIENT).statusCode());
                await(() -> fixture.committed(RT) == 1, "original committed");
                assertEquals(new Quota(1, 1), fixture.quota());
                assertEquals(202, send(app, "qq-conflict", "REALTIME", "changed title", RECIPIENT).statusCode());
                await(() -> hasTrace(app, "qq-conflict", "CONFLICT"), "persisted fingerprint conflict");
                await(() -> !app.getBean(SmtpDispatchGate.class).ready(), "conflicting attempt stopped ingress");
                assertEquals(1, fixture.committed(RT));
                assertEquals(2, fixture.end(RT));
                assertEquals("qq-conflict", fixture.idAt(RT, 1));
                assertEquals(new Quota(1, 1), fixture.quota());
                assertEquals(1, peer.sessions.get());
                assertEquals(1, peer.completeData.get());
                assertEquals(DeliveryStore.State.COMPLETED, app.getBean(DeliveryStore.class).status("qq-conflict").state());
            }
        }
    }

    @Test void naturallyExpiredEntryDoesNotAuthorizeOriginalKafkaRecord() throws Exception {
        try (var fixture = new Fixture(6000, 9000)) {
            fixture.start();
            var lost = new AtomicBoolean(true);
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var app = fixture.app(peer, "initialize", () -> {}, lost)) {
                ready(app);
                assertEquals(202, send(app, "qq-ttl", "REALTIME", "expire", RECIPIENT).statusCode());
                await(() -> hasChannel(app, "qq-ttl", "SMTP_ACCEPTED"), "initial SMTP receipt");
                var store = app.getBean(DeliveryStore.class);
                var recorded = store.status("qq-ttl");
                assertEquals(DeliveryStore.State.COMPLETED, recorded.state());
                assertTrue(recorded.ttlMs() > 0);
                assertEquals(new Quota(1, 1), fixture.quota());
                assertEquals(0, fixture.committed(RT));
                assertEquals(1, peer.accepted.get());
                await(() -> store.status("qq-ttl").state() == DeliveryStore.State.ABSENT, "natural Redis expiry");
                assertEquals(new Quota(1, 0), fixture.quota());
                assertEquals(1, fixture.end(RT));
            }
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var restarted = fixture.app(peer, "resume")) {
                await(() -> hasNode(restarted, "qq-ttl", "RULE", "ERROR"), "expired entry replay rejected");
                assertFalse(restarted.getBean(SmtpDispatchGate.class).ready());
                assertEquals(0, fixture.committed(RT));
                assertEquals("qq-ttl", fixture.idAt(RT, 0));
                assertEquals(1, fixture.end(RT));
                assertEquals(new Quota(1, 0), fixture.quota());
                assertEquals(0, peer.sessions.get());
            }
        }
    }

    @Test void listenerDeadlineStopsBeforeOutboundAndDoesNotCommit() throws Exception {
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var startedAt = new AtomicLong();
        var interruptedAt = new AtomicLong();
        var release = new CountDownLatch(1);
        try (var fixture = new Fixture()) {
            fixture.start();
            Runnable blockRule = () -> {
                if (!Thread.currentThread().getName().startsWith("rss-rt-")) return;
                startedAt.set(System.nanoTime());
                entered.countDown();
                try {
                    release.await();
                    throw new IllegalStateException("Deadline hook not interrupted");
                } catch (InterruptedException expected) {
                    interruptedAt.set(System.nanoTime());
                    interrupted.countDown();
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Rule interrupted before SMTP");
                }
            };
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var app = fixture.app(peer, "initialize", blockRule)) {
                try {
                    ready(app);
                    assertEquals(202, send(app, "qq-pool-timeout", "REALTIME", "timeout", RECIPIENT).statusCode());
                    assertTrue(entered.await(5, TimeUnit.SECONDS));
                    assertEquals(0, fixture.committed(RT));
                    assertTrue(interrupted.await(25, TimeUnit.SECONDS));
                    await(() -> !app.getBean(SmtpDispatchGate.class).ready(), "stopped after 20s listener budget");
                    long workNanos = interruptedAt.get() - startedAt.get();
                    assertTrue(workNanos >= Duration.ofSeconds(19).toNanos());
                    assertTrue(workNanos < Duration.ofSeconds(23).toNanos());
                    assertEquals(0, fixture.committed(RT));
                    assertEquals(0, peer.sessions.get());
                    assertEquals(DeliveryStore.State.ABSENT,
                            app.getBean(DeliveryStore.class).status("qq-pool-timeout").state());
                } finally {
                    release.countDown();
                }
            }
            assertEquals(0, fixture.committed(RT));
            assertEquals(1, fixture.end(RT));
        }
    }

    @Test void missingLiveDeploymentMarkerClosesGateWithoutCallingSmtp() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.start();
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var app = fixture.app(peer, "initialize")) {
                ready(app);
                try (var verified = fixture.business.connect()) {
                    assertEquals(fixture.id, verified.get("rss:smtp:deployment"));
                    assertEquals(1, verified.del("rss:smtp:deployment"));
                }
                assertEquals(202, send(app, "qq-marker-lost", "REALTIME", "identity", RECIPIENT).statusCode());
                await(() -> !app.getBean(SmtpDispatchGate.class).ready(), "failed live deployment identity check");
                assertEquals(0, peer.sessions.get());
                assertEquals(0, fixture.committed(RT));
                assertEquals(1, fixture.end(RT));
                assertEquals(0, fixture.dayCount());
                assertEquals(503, send(app, "qq-no-publish", "REALTIME", "closed", RECIPIENT).statusCode());
                assertEquals(1, fixture.end(RT));
            }
        }
    }

    private static void ready(ServletWebServerApplicationContext app) throws Exception {
        await(() -> app.getBean(SmtpDispatchGate.class).ready(), "QQ SMTP readiness");
    }

    private static void await(BooleanSupplier condition, String description) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(25).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) fail(description);
            Thread.sleep(80);
        }
    }

    private HttpResponse<String> send(ServletWebServerApplicationContext app,
                                      String id, String type, String subject, String recipient) throws Exception {
        return post(app, "/send", Map.of("messageId", id, "templateId", 100, "receiver", recipient,
                "channel", "EMAIL", "messageType", type, "subject", subject, "body", "Synthetic content"));
    }

    private HttpResponse<String> post(ServletWebServerApplicationContext app, String path, Map<String, ?> value)
            throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app.getWebServer().getPort() + path))
                .timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(value))).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode trace(ServletWebServerApplicationContext app, String id) {
        try {
            var reply = post(app, "/local/trace/query", Map.of("messageId", id));
            assertEquals(200, reply.statusCode());
            return JSON.readTree(reply.body()).path("attempts");
        } catch (Exception failure) {
            throw new IllegalStateException("Local trace unavailable", failure);
        }
    }

    private boolean hasChannel(ServletWebServerApplicationContext app, String id, String value) {
        for (var attempt : trace(app, id)) if (value.equals(attempt.path("channel").asText())) return true;
        return false;
    }

    private boolean hasTrace(ServletWebServerApplicationContext app, String id, String value) {
        for (var attempt : trace(app, id)) for (var node : attempt.path("nodes")) {
            if (value.equals(node.path("status").asText()) || value.equals(node.path("stage").asText())) return true;
        }
        return false;
    }

    private boolean hasNode(ServletWebServerApplicationContext app, String id, String stage, String status) {
        for (var attempt : trace(app, id)) for (var node : attempt.path("nodes")) {
            if (stage.equals(node.path("stage").asText()) && status.equals(node.path("status").asText())) return true;
        }
        return false;
    }

    private record Quota(int daily, long contentMembers) {}

    private static final class Fixture implements AutoCloseable {
        private Path browserSite;
        final String id = UUID.randomUUID().toString();
        final TemporaryKafka kafka;
        final TemporaryRedis business;
        final TemporaryRedis trace;
        final Path stateDirectory;
        final int windowMs;
        final int retentionMs;
        private boolean started;

        Fixture() throws Exception {
            this(300000, 604800000);
        }

        Fixture(int windowMs, int retentionMs) throws Exception {
            this.windowMs = windowMs;
            this.retentionMs = retentionMs;
            kafka = new TemporaryKafka(Path.of(System.getProperty("qq.it.kafka-home", "D:/kafka/kafka_2.13-4.3.2")));
            var redis = Path.of(System.getProperty("qq.it.redis-executable", "D:/redis/redis-server.exe"));
            business = new TemporaryRedis(redis, true);
            trace = new TemporaryRedis(redis);
            stateDirectory = Files.createDirectory(Files.createDirectories(Path.of("target", "qq-smtp")).resolve(id));
        }

        void start() throws Exception {
            kafka.start(1, 1);
            kafka.createTraceTopic(1);
            business.start();
            trace.start();
            started = true;
        }

        ServletWebServerApplicationContext app(SmtpProtocolPeer peer, String mode) throws Exception {
            return app(peer, mode, () -> {});
        }

        ServletWebServerApplicationContext app(SmtpProtocolPeer peer, String mode, Runnable beforeBusinessAuth) throws Exception {
            return app(peer, mode, beforeBusinessAuth, new AtomicBoolean(false));
        }

        ServletWebServerApplicationContext app(SmtpProtocolPeer peer, String mode, Runnable beforeBusinessAuth,
                                               AtomicBoolean loseReply) throws Exception {
            kafka.verifyIdentity();
            var topics = kafka.admin.describeTopics(List.of(RT.topic(), SUM.topic(), TRACE.topic()))
                    .allTopicNames().get(5, TimeUnit.SECONDS);
            var properties = new ArrayList<>(List.of("--server.address=127.0.0.1", "--server.port=0",
                    "--rss.kafka.bootstrap-servers=" + kafka.address(), "--rss.push.trace.bootstrap-servers=" + kafka.address(),
                    "--rss.push.smtp.bootstrap-servers=" + kafka.address(), "--rss.push.smtp.cluster-id=" + kafka.clusterId(),
                    "--rss.push.smtp.enabled=true", "--rss.push.smtp.sender=offline-test@qq.com",
                    "--rss.push.smtp.recipients=" + RECIPIENT, "--rss.push.smtp.deployment-id=" + id,
                    "--rss.push.smtp.state-directory=" + stateDirectory.toAbsolutePath(), "--rss.push.smtp.deployment-mode=" + mode,
                    "--rss.push.smtp.delivery-directory=" + business.directory(),
                    "--rss.push.smtp.trace-directory=" + trace.directory(),
                    "--rss.push.delivery.enabled=true", "--rss.push.delivery.host=127.0.0.1",
                    "--rss.push.delivery.limit=1", "--rss.push.delivery.daily=10",
                    "--rss.push.delivery.window-ms=" + windowMs, "--rss.push.delivery.retention-ms=" + retentionMs,
                    "--rss.push.delivery.port=" + business.address().substring(10),
                    "--rss.push.delivery.run-id=" + business.runId(),
                    "--rss.push.trace.publish-enabled=true", "--rss.push.trace.projector-enabled=true",
                    "--rss.push.trace.query-enabled=true", "--rss.push.trace.group=" + group(TRACE),
                    "--rss.push.trace.redis.host=127.0.0.1", "--rss.push.trace.redis.port=" + trace.address().substring(10),
                    "--rss.push.trace.redis.run-id=" + trace.runId(),
                    "--logging.level.org.apache.kafka=WARN"));
            topics.forEach((topic, description) -> properties.add("--rss.push.smtp.topic-id." + topic + "=" + description.topicId()));
            if (browserSite != null) properties.add("--spring.web.resources.static-locations=" + browserSite.toUri());
            return (ServletWebServerApplicationContext) new SpringApplicationBuilder(RssPushApplication.class)
                    .profiles("local-kafka", "local-trace", "qq-smtp").initializers(context -> {
                        if (loseReply.get()) context.getBeanFactory().addBeanPostProcessor(
                                new org.springframework.beans.factory.config.BeanPostProcessor() {
                            @Override public Object postProcessAfterInitialization(Object bean, String name) {
                                if (!(bean instanceof DeliveryStore store)) return bean;
                                return org.mockito.Mockito.mock(DeliveryStore.class,
                                        org.mockito.Mockito.withSettings().spiedInstance(store).defaultAnswer(call -> {
                                            Object result = call.callRealMethod();
                                            if (call.getMethod().getName().equals("finish")
                                                    && loseReply.compareAndSet(true, false)) {
                                                throw new IllegalStateException("Test withheld delivery writeback reply");
                                            }
                                            return result;
                                        }));
                            }
                        });
                        context.getBeanFactory().registerSingleton("localFixtureCredentials", new QqSmtpConfiguration.LocalCredentials() {
                            @Override public String authorization() { return "synthetic-only"; }
                            @Override public String businessRedis() {
                                beforeBusinessAuth.run();
                                return business.fixtureCredential();
                            }
                            @Override public String traceRedis() { return trace.fixtureCredential(); }
                        });
                        QqSmtpConfiguration.TransportFactory connector = (sender, secret, gate, verify) ->
                                QqSmtpTransportTests.localTransport(peer, tls, gate, verify);
                        context.getBeanFactory().registerSingleton("localFixtureConnector", connector);
                    }).run(properties.toArray(String[]::new));
        }

        String group(TopicPartition tp) {
            if (tp.equals(TRACE)) return "rss.trace.timeline.v1-" + id;
            return "rss.push." + tp.topic().substring(4) + "-" + id;
        }

        long committed(TopicPartition partition) {
            try {
                var map = kafka.admin.listConsumerGroupOffsets(group(partition)).partitionsToOffsetAndMetadata()
                        .get(5, TimeUnit.SECONDS);
                var offset = map.get(partition);
                return offset == null ? -1 : offset.offset();
            } catch (Exception failure) {
                if (failure.getCause() instanceof org.apache.kafka.common.errors.GroupIdNotFoundException) return -1;
                throw new IllegalStateException("Admin committed unavailable", failure);
            }
        }

        long end(TopicPartition partition) throws Exception {
            return kafka.admin.listOffsets(Map.of(partition, org.apache.kafka.clients.admin.OffsetSpec.latest()))
                    .partitionResult(partition).get(5, TimeUnit.SECONDS).offset();
        }

        int dayCount() {
            return quota().daily();
        }

        Quota quota() {
            try (var client = business.connect()) {
                var keys = client.keys("rss:email:daily:v1:*");
                int daily = keys.stream().mapToInt(key -> Integer.parseInt(client.get(key))).sum();
                long window = client.keys("rss:email:content:v1:*").stream().mapToLong(client::zcard).sum();
                return new Quota(daily, window);
            }
        }

        String idAt(TopicPartition partition, long offset) throws Exception {
            return PushMessageJsonCodec.decode(new String(read(partition, offset).value(),
                    java.nio.charset.StandardCharsets.UTF_8)).messageId();
        }

        long append(String id, String recipient) throws Exception {
            kafka.verifyIdentity();
            var message = new PushMessage(1, id, 100, recipient, ChannelType.EMAIL, MessageType.REALTIME,
                    "synthetic", "body", System.currentTimeMillis());
            try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", kafka.address(), "acks", "all"),
                    new StringSerializer(), new StringSerializer())) {
                return producer.send(new ProducerRecord<>(RT.topic(), RT.partition(), id, PushMessageJsonCodec.encode(message)))
                        .get(5, TimeUnit.SECONDS).offset();
            }
        }

        String deliveryKey(String messageId) throws Exception {
            byte[] idBytes = messageId.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            digest.update(java.nio.ByteBuffer.allocate(4).putInt(idBytes.length).array());
            return "rss:email:id:v1:" + HexFormat.of().formatHex(digest.digest(idBytes));
        }

        ConsumerRecord<byte[], byte[]> read(TopicPartition partition, long offset) throws Exception {
            try (var client = new KafkaConsumer<>(Map.of("bootstrap.servers", kafka.address(),
                    "enable.auto.commit", false, "auto.offset.reset", "none"),
                    new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
                client.assign(List.of(partition));
                client.seek(partition, offset);
                long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
                while (System.nanoTime() < deadline) {
                    for (var record : client.poll(Duration.ofMillis(200))) if (record.offset() == offset) return record;
                }
                throw new AssertionError("Original record not read");
            }
        }

        long repeat(ConsumerRecord<byte[], byte[]> record) throws Exception {
            kafka.verifyIdentity();
            try (var producer = new KafkaProducer<>(Map.of("bootstrap.servers", kafka.address(), "acks", "all"),
                    new ByteArraySerializer(), new ByteArraySerializer())) {
                return producer.send(new ProducerRecord<>(record.topic(), record.partition(), record.key(),
                        record.value(), record.headers())).get(5, TimeUnit.SECONDS).offset();
            }
        }

        private void clearFixtureKeys(TemporaryRedis redis, boolean businessData) {
            try (var client = redis.connect()) {
                var keys = client.keys("*");
                assertTrue(keys.stream().allMatch(key -> businessData
                        ? key.equals("rss:smtp:deployment") || key.startsWith("rss:email:")
                        : key.startsWith("rss:trace:v1:")));
                for (String key : keys) client.del(key);
            }
        }

        @Override public void close() throws Exception {
            try (kafka; business; trace) {
                if (started) {
                    clearFixtureKeys(business, true);
                    clearFixtureKeys(trace, false);
                }
            }
        }
    }
}
