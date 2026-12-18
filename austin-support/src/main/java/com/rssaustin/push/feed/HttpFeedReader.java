package com.rssaustin.push.feed;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/** HTTPS only, no redirects or credentials. Source URLs must come from trusted deployment configuration. */
public final class HttpFeedReader implements FeedReader {
    static final int MAX_BYTES = 1024 * 1024;
    private static final Duration TIMEOUT = Duration.ofSeconds(15);
    private final Exchange exchange;

    record Reply(int status, HttpHeaders headers, byte[] bytes) {}
    @FunctionalInterface interface Exchange { Reply send(HttpRequest request) throws IOException, InterruptedException; }

    public HttpFeedReader() { this(new Network()); }
    HttpFeedReader(Exchange exchange) { this.exchange = exchange; }

    @Override public Result read(URI uri, String etag, String lastModified) throws IOException, InterruptedException {
        if (uri == null || !"https".equalsIgnoreCase(uri.getScheme()) || uri.getHost() == null
                || uri.getRawUserInfo() != null || uri.getRawFragment() != null) {
            throw new IOException("Feed source must be an operator-configured HTTPS URL without credentials or fragment");
        }
        var request = HttpRequest.newBuilder(uri).GET().timeout(TIMEOUT)
                .header("User-Agent", "RSS-Austin/1.0")
                .header("Accept", "application/atom+xml, application/rss+xml, application/xml, text/xml, */*;q=0.1")
                .header("Accept-Encoding", "identity");
        String oldTag = validator(etag), oldModified = validator(lastModified);
        if (oldTag != null) request.header("If-None-Match", oldTag);
        if (oldModified != null) request.header("If-Modified-Since", oldModified);
        Reply reply = exchange.send(request.build());
        String tag = validator(reply.headers().firstValue("ETag").orElse(null));
        String modified = validator(reply.headers().firstValue("Last-Modified").orElse(null));
        if (reply.status() == 304) {
            if (oldTag == null && oldModified == null) throw new IOException("Unsolicited HTTP 304");
            return new Result(true, tag == null ? oldTag : tag, modified == null ? oldModified : modified, List.of());
        }
        if (reply.status() != 200) throw new IOException("Feed returned HTTP " + reply.status());
        if (!"identity".equalsIgnoreCase(reply.headers().firstValue("Content-Encoding").orElse("identity"))) {
            throw new IOException("Compressed feed responses are not supported");
        }
        return new Result(false, tag, modified, FeedXml.parse(reply.bytes(), uri));
    }

    private static String validator(String value) {
        // Ignore malformed, unbounded or unrepresentable validators, never replay them as request headers.
        return value == null || value.isBlank() || value.length() > 512 || value.chars().anyMatch(c -> c < 32 || c >= 127)
                ? null : value;
    }

    private static final class Network implements Exchange {
        private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5))
                .followRedirects(HttpClient.Redirect.NEVER).build();
        @Override public Reply send(HttpRequest request) throws IOException, InterruptedException {
            var future = client.sendAsync(request, ignored -> new LimitedBody());
            try {
                var response = future.get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                return new Reply(response.statusCode(), response.headers(), response.body());
            } catch (InterruptedException e) {
                future.cancel(true);
                throw e;
            } catch (TimeoutException e) {
                future.cancel(true);
                throw new IOException("Feed response deadline exceeded", e);
            } catch (ExecutionException e) {
                throw new IOException("Feed transport failed", e.getCause());
            }
        }
    }

    /** Enforce the limit on bytes received, including responses without Content-Length. */
    static final class LimitedBody implements HttpResponse.BodySubscriber<byte[]> {
        private final CompletableFuture<byte[]> result = new CompletableFuture<>();
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private Flow.Subscription subscription;
        @Override public CompletionStage<byte[]> getBody() { return result; }
        @Override public void onSubscribe(Flow.Subscription s) {
            if (subscription != null) { s.cancel(); return; }
            subscription = s;
            s.request(1);
        }
        @Override public void onNext(List<ByteBuffer> chunks) {
            if (result.isDone()) return;
            for (var chunk : chunks) {
                if (chunk.remaining() > MAX_BYTES - buffer.size()) {
                    result.completeExceptionally(new IOException("Feed response exceeds 1 MiB"));
                    subscription.cancel();
                    return;
                }
                byte[] bytes = new byte[chunk.remaining()];
                chunk.get(bytes);
                buffer.writeBytes(bytes);
            }
            subscription.request(1);
        }
        @Override public void onError(Throwable t) { result.completeExceptionally(t); }
        @Override public void onComplete() { result.complete(buffer.toByteArray()); }
    }
}
