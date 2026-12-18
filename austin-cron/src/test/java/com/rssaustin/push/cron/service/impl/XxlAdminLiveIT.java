package com.rssaustin.push.cron.service.impl;

import com.rssaustin.push.cron.config.*;
import com.rssaustin.push.cron.job.TemplateJobHandler;
import com.rssaustin.push.cron.service.*;
import java.net.*;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import static org.assertj.core.api.Assertions.*;

/**
 * Opt-in: mvn -pl austin-cron -Dtest=XxlAdminLiveIT test against a disposable, loopback 2.4.1 Admin.
 * Uses a new, uniquely named executor group and an in-memory dispatch target, never an external channel.
 */
class XxlAdminLiveIT {
    @TempDir Path logs;
    private static String env(String name) { return Objects.requireNonNull(System.getenv(name), name + " is required"); }

    @Test void realAdminRegistersSchedulesTriggersAndReceivesCallback() throws Exception {
        String url = env("RSS_TEST_ADMIN_URL");
        URI uri = URI.create(url);
        assertThat(uri.getHost()).isIn("127.0.0.1","localhost","::1","[::1]");
        String token = env("RSS_TEST_ADMIN_TOKEN");
        String user = env("RSS_TEST_ADMIN_USER");
        String password = env("RSS_TEST_ADMIN_PASSWORD");
        String app = "it-" + UUID.randomUUID().toString().substring(0,12);
        AdminConsoleClient bootstrap = new AdminConsoleClient(new XxlJobProperties(true,token,
                new XxlJobProperties.Admin(url,user,password,1),null));
        assertThat(bootstrap.post("jobgroup/save",Map.of("appname",app,"title","RSS contract test","addressType","0"))
                .path("code").asInt()).isEqualTo(200);
        var found = bootstrap.post("jobgroup/pageList",Map.of("appname",app)).path("data");
        assertThat(found.size()).isEqualTo(1);
        int group = found.get(0).path("id").asInt();
        int port;
        try (var free = new ServerSocket(0,1,InetAddress.getLoopbackAddress())) { port = free.getLocalPort(); }
        String address = "http://127.0.0.1:" + port + "/";
        var business = new LinkedBlockingQueue<Long>();
        TemplateDispatchService service = new TemplateDispatchService() {
            public void dispatch(long id) { business.add(id); }
            public void releaseDeferred() { throw new AssertionError("unexpected handler"); }
        };
        try {
            new ApplicationContextRunner().withUserConfiguration(XxlJobConfig.class,TemplateJobHandler.class,
                    AdminConsoleClient.class,XxlJobAdminService.class)
                .withBean(TemplateDispatchService.class, () -> service)
                .withPropertyValues("xxl.job.enabled=true","xxl.job.accessToken=" + token,
                        "xxl.job.admin.addresses=" + url,"xxl.job.admin.username=" + user,"xxl.job.admin.password=" + password,
                        "xxl.job.admin.group-id=" + group, "xxl.job.executor.appname=" + app,"xxl.job.executor.port=" + port,
                        "xxl.job.executor.address=" + address,"xxl.job.executor.logpath=" + logs,"xxl.job.executor.logretentiondays=7")
                .run(ctx -> {
                    assertThat(ctx).hasNotFailed();
                    await(Duration.ofSeconds(75), () -> bootstrap.post("jobgroup/loadById",Map.of("id","" + group))
                            .path("content").path("addressList").asText().contains(address));
                    var jobs = ctx.getBean(JobAdminService.class);
                    int id = jobs.create(42,"联调任务","0");
                    try {
                        assertThat(jobs.get(id).running()).isFalse();
                        assertThat(jobs.list()).extracting(JobSnapshot::id).contains(id);
                        jobs.trigger(id);
                        assertThat(business.poll(20,TimeUnit.SECONDS)).isEqualTo(42L);
                        await(Duration.ofSeconds(20), () -> successCount(bootstrap, group, id) >= 1);
                        jobs.update(id,42,"定时验证","0/5 * * * * ?");
                        jobs.start(id);
                        assertThat(jobs.get(id).running()).isTrue();
                        assertThat(business.poll(30,TimeUnit.SECONDS)).isEqualTo(42L);
                        await(Duration.ofSeconds(20), () -> successCount(bootstrap, group, id) >= 2);
                        jobs.stop(id);
                        assertThat(jobs.get(id).running()).isFalse();
                    } finally { jobs.remove(id); }
                    assertThat(jobs.list()).noneMatch(snapshot -> snapshot.id() == id);
                });
        } finally {
            assertThat(bootstrap.post("jobgroup/remove", Map.of("id",String.valueOf(group))).path("code").asInt()).isEqualTo(200);
        }
    }
    private static int successCount(AdminConsoleClient client, int group, int id) {
        int count = 0;
        for (var row : client.post("joblog/pageList",Map.of("jobGroup","" + group,"jobId","" + id,"logStatus","-1")).path("data"))
            if (row.path("triggerCode").asInt() == 200 && row.path("handleCode").asInt() == 200) count++;
        return count;
    }
    private static void await(Duration timeout, BooleanSupplier predicate) throws InterruptedException {
        long until = System.nanoTime() + timeout.toNanos();
        while (!predicate.getAsBoolean()) {
            if (System.nanoTime() > until) throw new AssertionError("Timeout waiting for Admin registry or callback");
            Thread.sleep(500);
        }
    }
}
