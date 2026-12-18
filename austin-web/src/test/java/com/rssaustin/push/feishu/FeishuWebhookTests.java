package com.rssaustin.push.feishu;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.push.mail.SmtpDispatchGate;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

public class FeishuWebhookTests {
    public enum Reply {
        ACCEPT, BAD_SIGNATURE, RATE_CODE, RATE_HTTP, HTTP_REJECT, REDIRECT, TIMEOUT, SERVER_ERROR, MALFORMED
    }

    public static final class Peer implements AutoCloseable {
        private static final String FIXTURE_KEY = "synthetic-feishu-key";
        private final HttpServer server;
        private final ExecutorService owner = Executors.newFixedThreadPool(2);
        public final AtomicReference<Reply> reply = new AtomicReference<>(Reply.ACCEPT);
        public final AtomicInteger requests = new AtomicInteger();
        public final AtomicInteger verified = new AtomicInteger();
        public final AtomicInteger redirected = new AtomicInteger();
        public final AtomicReference<String> lastText = new AtomicReference<>();
        private final CountDownLatch stopDelay = new CountDownLatch(1);

        public Peer() throws IOException {
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(owner);
            server.createContext("/fixture", exchange -> {
                requests.incrementAndGet();
                try (exchange) {
                    var payload = new ObjectMapper().readTree(exchange.getRequestBody().readAllBytes());
                    String timestamp = payload.path("timestamp").asText();
                    long epoch = Long.parseLong(timestamp);
                    var signer = Mac.getInstance("HmacSHA256");
                    signer.init(new SecretKeySpec((timestamp + "\n" + FIXTURE_KEY).getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
                    byte[] expected = signer.doFinal(new byte[0]);
                    var sign = Base64.getDecoder().decode(payload.path("sign").asText());
                    if (!"POST".equals(exchange.getRequestMethod()) || !payload.path("timestamp").isTextual()
                            || !"text".equals(payload.path("msg_type").asText())
                            || Math.abs(Instant.now().getEpochSecond() - epoch) >= 3600
                            || !MessageDigest.isEqual(expected, sign)) {
                        respond(exchange, 200, "{\"code\":19021}");
                        return;
                    }
                    lastText.set(payload.path("content").path("text").asText());
                    verified.incrementAndGet();
                    switch (reply.get()) {
                        case ACCEPT -> respond(exchange, 200, "{\"code\":0,\"StatusCode\":0,\"msg\":\"success\"}");
                        case BAD_SIGNATURE -> respond(exchange, 200, "{\"code\":19021,\"StatusCode\":0}");
                        case RATE_CODE -> respond(exchange, 200, "{\"code\":11232}");
                        case RATE_HTTP -> respond(exchange, 429, "{\"code\":0}");
                        case HTTP_REJECT -> respond(exchange, 403, "{\"code\":0}");
                        case SERVER_ERROR -> respond(exchange, 502, "{\"code\":0}");
                        case MALFORMED -> respond(exchange, 200, "{\"StatusCode\":0}");
                        case REDIRECT -> {
                            exchange.getResponseHeaders().set("Location", "http://127.0.0.1:" + port() + "/second");
                            respond(exchange, 307, "");
                        }
                        case TIMEOUT -> {
                            stopDelay.await(9, TimeUnit.SECONDS);
                            respond(exchange, 200, "{\"code\":0}");
                        }
                    }
                } catch (Exception failure) {
                    // Delayed replies can observe the client deadline. Never print body, signature or URL.
                }
            });
            server.createContext("/second", exchange -> {
                redirected.incrementAndGet();
                try (exchange) { respond(exchange, 200, "{\"code\":0}"); }
            });
            server.start();
        }

        public FeishuWebhook.Bot bot() {
            return FeishuWebhook.Bot.localFixture(URI.create("http://127.0.0.1:" + port() + "/fixture"), FIXTURE_KEY);
        }

        public int port() { return server.getAddress().getPort(); }

        private static void respond(com.sun.net.httpserver.HttpExchange exchange, int status, String value) throws IOException {
            byte[] body = value.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, body.length);
            exchange.getResponseBody().write(body);
        }

        @Override public void close() throws Exception {
            stopDelay.countDown();
            server.stop(0);
            owner.shutdownNow();
            assertTrue(owner.awaitTermination(3, TimeUnit.SECONDS));
        }
    }

    private FeishuMessage message() {
        return new FeishuMessage(2, "unit", 1, "FEISHU", MessageType.REALTIME, "test-group",
                "通知\n第二行", System.currentTimeMillis());
    }

    @Test void signedTextAndProviderOutcomesAreIndependentOfHttp200() throws Exception {
        try (var peer = new Peer()) {
            var gate = SmtpDispatchGate.forGroupAliases(List.of("test-group"));
            gate.open();
            var webhook = new FeishuWebhook(Map.of("test-group", peer.bot()), gate, () -> {},
                    Clock.systemUTC(), Duration.ofSeconds(2));
            var cases = Map.of(Reply.ACCEPT, FeishuWebhook.Result.ACCEPTED, Reply.BAD_SIGNATURE, FeishuWebhook.Result.FAILED,
                    Reply.RATE_CODE, FeishuWebhook.Result.RATE_LIMITED, Reply.RATE_HTTP, FeishuWebhook.Result.RATE_LIMITED,
                    Reply.HTTP_REJECT, FeishuWebhook.Result.FAILED, Reply.SERVER_ERROR, FeishuWebhook.Result.UNKNOWN,
                    Reply.MALFORMED, FeishuWebhook.Result.UNKNOWN, Reply.REDIRECT, FeishuWebhook.Result.UNKNOWN,
                    Reply.TIMEOUT, FeishuWebhook.Result.UNKNOWN);
            for (var entry : cases.entrySet().stream().sorted(Map.Entry.comparingByKey()).toList()) {
                peer.reply.set(entry.getKey());
                int before = peer.requests.get();
                assertEquals(entry.getValue(), webhook.send(message()), entry.getKey().name());
                assertEquals(before + 1, peer.requests.get(), "one actual POST");
            }
            assertEquals(cases.size(), peer.verified.get());
            assertEquals(0, peer.redirected.get());
            assertEquals(message().text(), peer.lastText.get());
            gate.close();
            assertEquals(FeishuWebhook.Result.FAILED, webhook.send(message()));
            assertEquals(cases.size(), peer.requests.get());
        }
    }

    @Test void literalEndpointPolicyRejectsOverridesWithoutNetworking() {
        String path = "/open-apis/bot/v2/hook/synthetic-token-1234";
        var candidate = FeishuWebhook.Bot.production("https://open.feishu.cn" + path, "synthetic");
        assertFalse(candidate.toString().contains("token"));
        for (String bad : List.of("http://open.feishu.cn" + path, "https://127.0.0.1" + path,
                "https://open.feishu.cn.example.invalid" + path, "https://open.feishu.cn:8443" + path,
                "https://open.feishu.cn" + path + "?ignored=1", "https://open.feishu.cn@elsewhere.invalid" + path)) {
            assertThrows(IllegalArgumentException.class, () -> FeishuWebhook.Bot.production(bad, "synthetic"));
        }
        assertThrows(IllegalArgumentException.class, () -> FeishuWebhook.Bot.production("https://open.feishu.cn" + path, ""));
    }

    @Test void feishuIsSeparateFromEmailV1AndRejectsTransportFields() {
        var message = message();
        assertEquals(message, FeishuMessage.decode(message.encode().getBytes(StandardCharsets.UTF_8)));
        assertThrows(IllegalArgumentException.class,
                () -> com.rssaustin.common.codec.PushMessageJsonCodec.decode(message.encode()));
        assertThrows(IllegalArgumentException.class, () -> FeishuMessage.request("""
                {"messageId":"1","templateId":1,"channel":"FEISHU","messageType":"REALTIME",
                 "targetAlias":"test-group","text":"hello","webhook":"http://127.0.0.1:1"}
                """.getBytes(StandardCharsets.UTF_8), 1));
        assertFalse(FeishuWebhook.fits("通知".repeat(7000)));
        assertTrue(FeishuWebhook.fits("通知"));
    }

    @Test void mixedRealModesFailPreflightRatherThanCompetingForSharedBeans() {
        new org.springframework.boot.test.context.runner.ApplicationContextRunner()
                .withUserConfiguration(com.rssaustin.push.mail.QqSmtpConfiguration.class, FeishuConfiguration.class)
                .withInitializer(context -> context.getEnvironment().setActiveProfiles("local-kafka", "local-trace",
                        "qq-smtp", "feishu-webhook"))
                .run(context -> {
                    var error = org.springframework.core.NestedExceptionUtils.getMostSpecificCause(context.getStartupFailure());
                    assertEquals("Incomplete or conflicting Feishu mode", error.getMessage());
                });
    }
}
