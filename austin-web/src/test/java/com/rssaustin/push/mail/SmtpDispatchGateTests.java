package com.rssaustin.push.mail;

import com.rssaustin.push.consumer.SmtpDeployment;
import org.junit.jupiter.api.Test;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicBoolean;
import static org.junit.jupiter.api.Assertions.*;

class SmtpDispatchGateTests {
    private static final String TOPIC = "rss.email.realtime";
    private static final byte[] KEY = bytes("example-id");
    private static final byte[] VALUE = bytes("original record");

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    @Test void exactMailboxAndClosedByDefault() {
        var gate = new SmtpDispatchGate(List.of("Test@example.invalid"));
        assertTrue(gate.allows("Test@EXAMPLE.invalid"));
        assertFalse(gate.allows("test@example.invalid"));
        assertFalse(gate.allows("Test@example.invalid,other@example.invalid"));
        assertFalse(gate.allows("Test@example.invalid\r\n"));
        assertTrue(gate.issue(TOPIC, KEY, VALUE).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> new SmtpDispatchGate(List.of()));
    }

    @Test void onlyMatchingBytesCanClaimOnceEvenWithConcurrentListeners() throws Exception {
        var gate = new SmtpDispatchGate(List.of("test@example.invalid"));
        gate.open();
        byte[] header = SmtpDispatchGate.encode(gate.issue(TOPIC, KEY, VALUE).orElseThrow());
        assertFalse(gate.claim(header, "rss.email.summary", KEY, VALUE));
        assertFalse(gate.claim(header, TOPIC, bytes("other-id"), VALUE));
        assertFalse(gate.claim(header, TOPIC, KEY, bytes("other value")));
        var threads = Executors.newFixedThreadPool(2);
        try {
            var start = new CountDownLatch(1);
            Callable<Boolean> claim = () -> {
                if (!start.await(5, TimeUnit.SECONDS)) throw new AssertionError("Claim did not start");
                return gate.claim(header, TOPIC, KEY, VALUE);
            };
            var first = threads.submit(claim);
            var second = threads.submit(claim);
            start.countDown();
            assertNotEquals(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS));
        } finally {
            threads.shutdownNow();
        }
    }

    @Test void revokedExpiredAndOldProcessHeadersCannotSend() {
        var clock = new AtomicLong();
        var gate = new SmtpDispatchGate(List.of("test@example.invalid"), clock::get);
        gate.open();
        var revoked = gate.issue(TOPIC, KEY, VALUE).orElseThrow();
        gate.revoke(revoked);
        assertFalse(gate.claim(SmtpDispatchGate.encode(revoked), TOPIC, KEY, VALUE));

        var expires = SmtpDispatchGate.encode(gate.issue(TOPIC, KEY, VALUE).orElseThrow());
        clock.set(Duration.ofMinutes(5).toNanos());
        assertFalse(gate.claim(expires, TOPIC, KEY, VALUE));

        var old = SmtpDispatchGate.encode(gate.issue(TOPIC, KEY, VALUE).orElseThrow());
        var replacement = new SmtpDispatchGate(List.of("test@example.invalid"));
        replacement.open();
        assertFalse(replacement.claim(old, TOPIC, KEY, VALUE));
        gate.close();
        assertFalse(gate.claim(old, TOPIC, KEY, VALUE));
        assertThrows(IllegalStateException.class, gate::open);
    }

    @Test void incompleteIntentAndDefaultBrokerFailBeforeBeanConstruction() {
        var env = new MockEnvironment().withProperty("rss.push.smtp.enabled", "true");
        var constructed = new AtomicBoolean();
        new org.springframework.boot.test.context.runner.ApplicationContextRunner()
                .withUserConfiguration(QqSmtpConfiguration.class)
                .withInitializer(context -> context.setEnvironment(env))
                .withBean(Object.class, () -> {
                    constructed.set(true);
                    return new Object();
                })
                .run(context -> assertNotNull(context.getStartupFailure()));
        assertFalse(constructed.get());
        var good = isolatedSettings();
        assertEquals("127.0.0.1:29092", SmtpDeployment.preflight(good).broker());
        good.setProperty("rss.kafka.bootstrap-servers", "127.0.0.1:19092");
        assertThrows(IllegalArgumentException.class, () -> SmtpDeployment.preflight(good));
    }

    @Test void localCliAndSameOriginCanUseFilterButUntrustedHeadersCannot() throws Exception {
        assertEquals(204, filtered("127.0.0.1:18080", null, null));
        assertEquals(204, filtered("127.0.0.1:18080", "http://127.0.0.1:18080", "same-origin"));
        assertEquals(400, filtered("localhost:18080", null, null));
        assertEquals(400, filtered("127.0.0.1:80", null, null));
        assertEquals(403, filtered("127.0.0.1:18080", "null", null));
        assertEquals(403, filtered("127.0.0.1:18080", "http://127.0.0.1:80", "same-site"));
        assertEquals(403, filtered("127.0.0.1:18080", null, "cross-site"));
    }

    @Test void staleReadinessCannotStartTcpAfterClose() throws Exception {
        var gate = new SmtpDispatchGate(List.of("test@example.invalid"));
        gate.open();
        var sawOpen = new CountDownLatch(1);
        var enterConnect = new CountDownLatch(1);
        var worker = Executors.newSingleThreadExecutor();
        var loopback = java.net.InetAddress.getByAddress(new byte[]{127, 0, 0, 1});
        try (var endpoint = new java.net.ServerSocket(0, 1, loopback);
             var channel = java.nio.channels.SocketChannel.open()) {
            endpoint.setSoTimeout(350);
            channel.configureBlocking(false);
            var attempted = worker.submit(() -> {
                assertTrue(gate.ready());
                sawOpen.countDown();
                assertTrue(enterConnect.await(3, TimeUnit.SECONDS));
                assertThrows(java.io.IOException.class, () -> gate.beginConnection(channel,
                        new java.net.InetSocketAddress(loopback, endpoint.getLocalPort()),
                        System.nanoTime() + Duration.ofSeconds(3).toNanos()));
                return channel.isConnectionPending();
            });
            assertTrue(sawOpen.await(3, TimeUnit.SECONDS));
            gate.close();
            enterConnect.countDown();
            assertFalse(attempted.get(3, TimeUnit.SECONDS));
            assertThrows(java.net.SocketTimeoutException.class, endpoint::accept);
        } finally {
            enterConnect.countDown();
            worker.shutdownNow();
            assertTrue(worker.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private static int filtered(String host, String origin, String site) throws Exception {
        var request = new MockHttpServletRequest("POST", "/send");
        request.setLocalPort(18080);
        request.setRemoteAddr("127.0.0.1");
        request.addHeader("Host", host);
        if (origin != null) request.addHeader("Origin", origin);
        if (site != null) request.addHeader("Sec-Fetch-Site", site);
        var response = new MockHttpServletResponse();
        new QqSmtpConfiguration.LocalRequestFilter().doFilter(request, response,
                (req, res) -> ((jakarta.servlet.http.HttpServletResponse) res).setStatus(204));
        return response.getStatus();
    }

    private static MockEnvironment isolatedSettings() {
        var env = new MockEnvironment()
                .withProperty("rss.push.smtp.enabled", "true")
                .withProperty("rss.push.smtp.bootstrap-servers", "127.0.0.1:29092")
                .withProperty("rss.kafka.bootstrap-servers", "127.0.0.1:29092")
                .withProperty("rss.push.trace.bootstrap-servers", "127.0.0.1:29092")
                .withProperty("server.address", "127.0.0.1")
                .withProperty("rss.push.delivery.host", "127.0.0.1")
                .withProperty("rss.push.trace.redis.host", "127.0.0.1")
                .withProperty("rss.push.delivery.port", "16379")
                .withProperty("rss.push.trace.redis.port", "16380")
                .withProperty("rss.push.delivery.run-id", "a".repeat(40))
                .withProperty("rss.push.trace.redis.run-id", "b".repeat(40));
        for (String key : List.of("rss.kafka.enabled", "rss.push.delivery.enabled",
                "rss.push.trace.publish-enabled", "rss.push.trace.projector-enabled", "rss.push.trace.query-enabled")) {
            env.setProperty(key, "true");
        }
        String id = java.util.UUID.randomUUID().toString();
        env.setProperty("rss.push.smtp.deployment-id", id);
        env.setProperty("rss.push.smtp.cluster-id", org.apache.kafka.common.Uuid.randomUuid().toString());
        env.setProperty("rss.push.smtp.deployment-mode", "initialize");
        env.setProperty("rss.push.smtp.state-directory", "target/qq-smtp/" + id);
        env.setProperty("rss.push.smtp.delivery-directory", "target/qq-smtp-business");
        env.setProperty("rss.push.smtp.trace-directory", "target/qq-smtp-trace");
        env.setProperty("rss.kafka.realtime", "rss.email.realtime");
        env.setProperty("rss.kafka.summary", "rss.email.summary");
        env.setProperty("rss.push.trace.group", "rss.trace.timeline.v1-" + id);
        for (String topic : List.of("rss.email.realtime", "rss.email.summary", "rss.push.trace.v1")) {
            env.setProperty("rss.push.smtp.topic-id." + topic, org.apache.kafka.common.Uuid.randomUuid().toString());
        }
        env.setActiveProfiles("qq-smtp", "local-kafka", "local-trace");
        return env;
    }
}
