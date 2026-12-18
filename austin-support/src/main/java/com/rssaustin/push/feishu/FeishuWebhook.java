package com.rssaustin.push.feishu;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.rssaustin.push.mail.SmtpDispatchGate;
import java.io.ByteArrayOutputStream;
import java.net.*;
import java.net.http.*;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

public final class FeishuWebhook {
    public enum Result { ACCEPTED, FAILED, RATE_LIMITED, UNKNOWN }
    private static final int MAX_REQUEST = 20000;
    private static final int MAX_RESPONSE = 16384;
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();

    public static final class Bot {
        private final URI uri;
        private final String secret;

        private Bot(URI uri, String secret) {
            if (secret == null || secret.isBlank()) throw new IllegalArgumentException("Feishu signing key required");
            this.uri = uri;
            this.secret = secret;
        }

        public static Bot production(String webhook, String secret) {
            try {
                URI uri = URI.create(webhook);
                if (!"https".equals(uri.getScheme()) || !"open.feishu.cn".equalsIgnoreCase(uri.getHost())
                        || uri.getPort() != -1 || uri.getRawUserInfo() != null
                        || uri.getRawQuery() != null || uri.getRawFragment() != null
                        || !uri.getRawPath().matches("/open-apis/bot/v2/hook/[A-Za-z0-9_-]{16,128}")) {
                    throw new IllegalArgumentException();
                }
                return new Bot(URI.create("https://open.feishu.cn" + uri.getRawPath()), secret);
            } catch (RuntimeException invalid) {
                throw new IllegalArgumentException("Invalid Feishu bot credentials or webhook");
            }
        }

        static Bot localFixture(URI uri, String secret) {
            if (!"http".equals(uri.getScheme()) || !"127.0.0.1".equals(uri.getHost()) || uri.getPort() < 1) {
                throw new IllegalArgumentException("Expected local Feishu protocol fixture");
            }
            return new Bot(uri, secret);
        }

        String binding() { return uri.toASCIIString(); }
        @Override public String toString() { return "FeishuBot[redacted]"; }
    }

    private final Map<String, Bot> bots;
    private final SmtpDispatchGate gate;
    private final Runnable verifyBusiness;
    private final Clock clock;
    private final Duration timeout;
    private final HttpClient client;

    public FeishuWebhook(Map<String, Bot> bots, SmtpDispatchGate gate, Runnable verifyBusiness) {
        this(bots, gate, verifyBusiness, Clock.systemUTC(), Duration.ofSeconds(6));
    }

    FeishuWebhook(Map<String, Bot> bots, SmtpDispatchGate gate, Runnable verifyBusiness, Clock clock, Duration timeout) {
        this.bots = Map.copyOf(bots);
        this.gate = gate;
        this.verifyBusiness = verifyBusiness;
        this.clock = clock;
        this.timeout = timeout;
        this.client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3))
                .followRedirects(HttpClient.Redirect.NEVER).version(HttpClient.Version.HTTP_1_1)
                .proxy(new ProxySelector() {
                    @Override public List<Proxy> select(URI uri) { return List.of(Proxy.NO_PROXY); }
                    @Override public void connectFailed(URI uri, SocketAddress address, java.io.IOException failure) {}
                }).build();
    }

    public static boolean fits(String text) {
        return payload("9999999999999999999", "A".repeat(43) + "=", text).length <= MAX_REQUEST;
    }

    public Result send(FeishuMessage message) {
        Bot bot = bots.get(message.targetAlias());
        if (bot == null || !gate.ready() || Thread.currentThread().isInterrupted() || !fits(message.text())) return Result.FAILED;
        try { verifyBusiness.run(); }
        catch (RuntimeException failed) { gate.close(); return Result.FAILED; }
        String timestamp = Long.toString(clock.instant().getEpochSecond());
        var body = HttpRequest.BodyPublishers.ofByteArray(payload(timestamp, signature(timestamp, bot.secret), message.text()));
        var once = new AtomicBoolean();
        HttpRequest.BodyPublisher singleAttempt = new HttpRequest.BodyPublisher() {
            @Override public long contentLength() { return body.contentLength(); }
            @Override public void subscribe(Flow.Subscriber<? super ByteBuffer> subscriber) {
                if (once.compareAndSet(false, true) && gate.ready()) {
                    body.subscribe(subscriber);
                } else {
                    subscriber.onSubscribe(new Flow.Subscription() {
                        @Override public void request(long count) {}
                        @Override public void cancel() {}
                    });
                    subscriber.onError(new IllegalStateException("Feishu body not authorized"));
                }
            }
        };
        CompletableFuture<HttpResponse<byte[]>> reply;
        var headerStatus = new AtomicInteger();
        try {
            var request = HttpRequest.newBuilder(bot.uri).timeout(timeout).header("Content-Type", "application/json")
                    .POST(singleAttempt).build();
            reply = gate.submitIfOpen(() -> client.sendAsync(request, info -> {
                headerStatus.set(info.statusCode());
                return new CappedBody();
            }));
        } catch (RuntimeException failure) {
            return Result.UNKNOWN;
        }
        if (reply == null) return Result.FAILED;
        try {
            var response = reply.get(timeout.toNanos(), TimeUnit.NANOSECONDS);
            return classify(response.statusCode(), response.body());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return Result.UNKNOWN;
        } catch (ExecutionException | TimeoutException failure) {
            var known = httpFailure(headerStatus.get());
            return known == null ? Result.UNKNOWN : known;
        } finally {
            if (!reply.isDone()) reply.cancel(true);
        }
    }

    static String signature(String timestamp, String secret) {
        try {
            var mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec((timestamp + "\n" + secret).getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return Base64.getEncoder().encodeToString(mac.doFinal());
        } catch (GeneralSecurityException impossible) {
            throw new IllegalStateException("Feishu signing unavailable");
        }
    }

    private static byte[] payload(String timestamp, String signature, String text) {
        try {
            return JSON.writeValueAsBytes(Map.of("msg_type", "text", "timestamp", timestamp, "sign", signature,
                    "content", Map.of("text", text)));
        } catch (java.io.IOException failure) {
            throw new IllegalStateException("Feishu payload encoding failed");
        }
    }

    static Result classify(int status, byte[] body) {
        var statusResult = httpFailure(status);
        if (statusResult != null) return statusResult;
        try {
            var root = JSON.readTree(body);
            if (root == null || !root.isObject()) return Result.UNKNOWN;
            var code = root.path("code");
            if (!code.isIntegralNumber() || !code.canConvertToInt()) return Result.UNKNOWN;
            return switch (code.intValue()) {
                case 0 -> Result.ACCEPTED;
                case 11232 -> Result.RATE_LIMITED;
                default -> Result.FAILED;
            };
        } catch (java.io.IOException failure) {
            return Result.UNKNOWN;
        }
    }

    private static Result httpFailure(int status) {
        if (status == 429) return Result.RATE_LIMITED;
        if (Set.of(400, 401, 403, 404, 405, 410, 413, 415, 422).contains(status)) return Result.FAILED;
        return status >= 200 && status < 300 ? null : Result.UNKNOWN;
    }

    private static final class CappedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final CompletableFuture<byte[]> result = new CompletableFuture<>();
        private final ByteArrayOutputStream collected = new ByteArrayOutputStream();
        private Flow.Subscription subscription;
        @Override public CompletionStage<byte[]> getBody() { return result; }
        @Override public void onSubscribe(Flow.Subscription next) {
            subscription = next;
            next.request(1);
        }
        @Override public void onNext(List<ByteBuffer> buffers) {
            for (var buffer : buffers) {
                if (buffer.remaining() > MAX_RESPONSE - collected.size()) {
                    subscription.cancel();
                    result.completeExceptionally(new IllegalStateException("Feishu response exceeds limit"));
                    return;
                }
                byte[] bytes = new byte[buffer.remaining()];
                buffer.get(bytes);
                collected.writeBytes(bytes);
            }
            subscription.request(1);
        }
        @Override public void onError(Throwable failure) { result.completeExceptionally(failure); }
        @Override public void onComplete() { result.complete(collected.toByteArray()); }
    }
}
