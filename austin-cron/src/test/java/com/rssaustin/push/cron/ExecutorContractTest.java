package com.rssaustin.push.cron;

import com.fasterxml.jackson.databind.*;
import com.rssaustin.push.cron.config.XxlJobConfig;
import com.rssaustin.push.cron.job.TemplateJobHandler;
import com.rssaustin.push.cron.service.TemplateDispatchService;
import com.sun.net.httpserver.HttpServer;
import com.xxl.job.core.biz.client.ExecutorBizClient;
import com.xxl.job.core.biz.model.TriggerParam;
import com.xxl.job.core.executor.XxlJobExecutor;
import java.net.*;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import static org.assertj.core.api.Assertions.*;

/** Actual Spring-managed executor and its Netty RPC server; only the Admin registry/callback is a fixture. */
class ExecutorContractTest {
    @TempDir Path logs;

    @Test void registersInvokesAndReportsExecutionResult() throws Exception {
        int port;
        try (var reservation = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) { port = reservation.getLocalPort(); }
        String token = UUID.randomUUID().toString();
        String address = "http://127.0.0.1:" + port + "/";
        HttpServer admin = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        var registered = new CompletableFuture<JsonNode>();
        var callback = new CompletableFuture<JsonNode>();
        var json = new ObjectMapper();
        admin.createContext("/api/", exchange -> {
            try (exchange) {
                if (!token.equals(exchange.getRequestHeaders().getFirst("XXL-JOB-ACCESS-TOKEN"))) {
                    exchange.sendResponseHeaders(403, -1); return;
                }
                var body = json.readTree(exchange.getRequestBody());
                switch (exchange.getRequestURI().getPath()) {
                    case "/api/registry" -> registered.complete(body);
                    case "/api/callback" -> callback.complete(body);
                }
                var ok = json.writeValueAsBytes(java.util.Map.of("code", 200));
                exchange.sendResponseHeaders(200, ok.length);
                exchange.getResponseBody().write(ok);
            }
        });
        admin.start();
        AtomicLong actual = new AtomicLong();
        TemplateDispatchService dispatch = new TemplateDispatchService() {
            public void dispatch(long id) { actual.set(id); }
            public void releaseDeferred() { throw new AssertionError("unexpected handler"); }
        };
        try {
            new ApplicationContextRunner()
                .withUserConfiguration(XxlJobConfig.class, TemplateJobHandler.class)
                .withBean(TemplateDispatchService.class, () -> dispatch)
                .withPropertyValues("xxl.job.enabled=true", "xxl.job.accessToken=" + token,
                    "xxl.job.admin.addresses=http://127.0.0.1:" + admin.getAddress().getPort(),
                    "xxl.job.executor.appname=contract-executor", "xxl.job.executor.port=" + port,
                    "xxl.job.executor.address=" + address, "xxl.job.executor.logpath=" + logs,
                    "xxl.job.executor.logretentiondays=7")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    var registry = registered.get(15, TimeUnit.SECONDS);
                    assertThat(registry.path("registryKey").asText()).isEqualTo("contract-executor");
                    assertThat(registry.path("registryValue").asText()).isEqualTo(address);
                    assertThat(XxlJobExecutor.loadJobHandler("releaseDeferredMessages")).isNotNull();
                    var task = new TriggerParam();
                    task.setJobId(1); task.setLogId(2); task.setLogDateTime(System.currentTimeMillis());
                    task.setGlueType("BEAN"); task.setExecutorHandler(TemplateJobHandler.DISPATCH);
                    task.setExecutorParams("42"); task.setExecutorBlockStrategy("SERIAL_EXECUTION");
                    var accepted = new ExecutorBizClient(address, token).run(task);
                    assertThat(accepted.getCode()).as("executor RPC accepted").isEqualTo(200);
                    var result = callback.get(15, TimeUnit.SECONDS).get(0);
                    assertThat(result.path("handleCode").asInt()).as("business handler finished").isEqualTo(200);
                    assertThat(actual.get()).isEqualTo(42L);
                });
        } finally { admin.stop(0); }
    }
}
