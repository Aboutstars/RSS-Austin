package com.rssaustin.push.cron;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rssaustin.push.cron.config.XxlJobProperties;
import com.rssaustin.push.cron.service.JobAdminException;
import com.rssaustin.push.cron.service.impl.*;
import com.sun.net.httpserver.HttpServer;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.jupiter.api.*;
import static org.assertj.core.api.Assertions.*;

class AdminConsoleContractTest {
    private final List<Map<String,String>> commands = new ArrayList<>();
    private HttpServer server;
    private XxlJobAdminService jobs;

    @BeforeEach void setup() throws Exception {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1",0), 0);
        var json = new ObjectMapper();
        server.createContext("/xxl-job-admin/", exchange -> {
            try (exchange) {
                var path = exchange.getRequestURI().getPath();
                Map<String,String> form = new HashMap<>();
                String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
                for (var pair : body.split("&")) {
                    var kv = pair.split("=", 2);
                    form.put(URLDecoder.decode(kv[0], StandardCharsets.UTF_8), URLDecoder.decode(kv[1], StandardCharsets.UTF_8));
                }
                Object result;
                if (path.endsWith("/login")) {
                    exchange.getResponseHeaders().add("Set-Cookie","XXL_JOB_LOGIN_IDENTITY=fixture; Path=/; HttpOnly");
                    result = Map.of("code",200);
                } else if (!String.valueOf(exchange.getRequestHeaders().getFirst("Cookie")).contains("XXL_JOB_LOGIN_IDENTITY=fixture")) {
                    exchange.sendResponseHeaders(302,-1); return;
                } else if (path.endsWith("/pageList")) {
                    result = Map.of("recordsFiltered",2,"data",List.of(
                        Map.of("id",11,"jobDesc","样例","jobGroup",7,"glueType","BEAN","executorHandler","rssTemplateDispatch","executorParam","55","scheduleType","NONE","triggerStatus",0),
                        Map.of("id",12,"jobGroup",7,"glueType","BEAN","executorHandler","anotherHandler","executorParam","1")));
                } else {
                    form.put("action", path.substring(path.lastIndexOf('/') + 1));
                    commands.add(form);
                    result = Map.of("code",200,"content","11");
                }
                var bytes = json.writeValueAsBytes(result);
                exchange.sendResponseHeaders(200,bytes.length); exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        var cfg = new XxlJobProperties(true,null,new XxlJobProperties.Admin(
                "http://127.0.0.1:" + server.getAddress().getPort() + "/xxl-job-admin","fixture", UUID.randomUUID().toString(),7),null);
        jobs = new XxlJobAdminService(new AdminConsoleClient(cfg));
    }

    @AfterEach void close() { server.stop(0); }

    @Test void sendsScopedVersionedFormsAndNeverTriggersAnUnrelatedJob() {
        assertThat(jobs.create(55, "测试 + 一次", "0")).isEqualTo(11);
        assertThat(commands.get(0)).containsEntry("scheduleType","NONE").containsEntry("scheduleConf","")
                .containsEntry("jobDesc","测试 + 一次").containsEntry("executorParam","55").containsEntry("jobGroup","7");
        assertThat(jobs.list()).hasSize(1);
        assertThat(jobs.get(11).cron()).isEqualTo("0");
        jobs.update(11,55,"新标题","0 0 9 * * ?");
        assertThat(commands.get(1)).containsEntry("scheduleType","CRON").containsEntry("scheduleConf","0 0 9 * * ?");
        jobs.trigger(11);
        assertThat(commands.get(2)).containsEntry("action","trigger").containsEntry("executorParam","55");
        assertThatThrownBy(() -> jobs.trigger(12)).isInstanceOf(JobAdminException.class);
        jobs.start(11); jobs.stop(11); jobs.remove(11);
        assertThat(commands).extracting(command -> command.get("action")).containsExactly("add","update","trigger","start","stop","remove");
    }
}
