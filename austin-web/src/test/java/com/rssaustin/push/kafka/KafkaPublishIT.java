package com.rssaustin.push.kafka;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.fasterxml.jackson.databind.*;
import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.RssPushApplication;
import com.rssaustin.send.application.SendApplicationService;
import org.junit.jupiter.api.*;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class KafkaPublishIT {
    private static final String ADDRESS = "127.0.0.1:19092";
    private static final String SCRIPT = "src/test/java/com/rssaustin/push/kafka/Replay.ps1";
    private final String suffix = "-" + UUID.randomUUID();

    private ServletWebServerApplicationContext start(String address) {
        var app = new SpringApplicationBuilder(RssPushApplication.class).profiles("local-kafka");
        if (address.equals(ADDRESS)) {
            app.initializers(ctx -> ctx.getBeanFactory().addBeanPostProcessor(new BeanPostProcessor() {
                @Override public Object postProcessAfterInitialization(Object bean, String name) {
                    return bean instanceof KafkaMessagePublisher p ? spy(p) : bean;
                }
            }));
        }
        return (ServletWebServerApplicationContext) app.run("--server.address=127.0.0.1","--server.port=0",
                "--rss.kafka.enabled=true","--rss.kafka.bootstrap-servers=" + address);
    }

    private JsonNode request(int port, String id, String type, boolean invalid, int code, String status) throws Exception {
        var args = new ArrayList<>(List.of("powershell.exe","-NoProfile","-NonInteractive","-File",SCRIPT,
                "-Port",String.valueOf(port),"-Type",type,"-Id",id));
        if (invalid) args.add("-Invalid");
        System.out.println("AUDIT " + String.join(" ",args));
        var process = new ProcessBuilder(args).redirectErrorStream(true).start();
        try {
            assertTrue(process.waitFor(25,TimeUnit.SECONDS),"PowerShell timed out");
            String output = new String(process.getInputStream().readAllBytes(),StandardCharsets.UTF_8).trim();
            assertEquals(0,process.exitValue(),output);
            var result = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(output);
            System.out.println("AUDIT " + result);
            assertEquals(code,result.required("code").intValue());
            assertEquals(status,result.required("body").required("status").asText());
            if (!invalid) assertEquals(id,result.get("body").required("messageId").asText());
            return result;
        } finally {
            if (process.isAlive()) process.destroyForcibly();
        }
    }

    @Test @Order(1) void routesThenInvalid() throws Exception {
        Logger logger = (Logger) LoggerFactory.getLogger(KafkaMessagePublisher.class);
        var capture = new ListAppender<ILoggingEvent>();
        try (var ctx = start(ADDRESS)) {
            // Boot resets Logback during startup. Attach only after the context is ready.
            capture.start();
            logger.addAppender(capture);
            int port = ctx.getWebServer().getPort();
            var publisher = ctx.getBean(KafkaMessagePublisher.class);
            assertSame(publisher,ctx.getBean(SendApplicationService.class).publisher());

            try (var reader = new KafkaReadback(ADDRESS)) {
                String run = reader.fresh() ? "" : suffix;
                var rt = "rt-01"+run;
                var sum = "sum-01"+run;
                var windows = Map.of(rt,request(port,rt,"REALTIME",false,202,"ACCEPTED"),
                        sum,request(port,sum,"SUMMARY",false,202,"ACCEPTED"));
                var records = reader.read("normal");
                assertEquals(2,records.size());
                var missing = new HashSet<>(windows.keySet());
                for (var row : records) {
                    String id = row.key();
                    assertTrue(missing.remove(id));
                    var message = PushMessageJsonCodec.decode(row.value());
                    var time = windows.get(id);
                    assertTrue(message.acceptedAt() >= time.required("start").longValue()
                            && message.acceptedAt() <= time.required("end").longValue());
                    assertEquals(rt.equals(id) ? KafkaReadback.RT : KafkaReadback.SUM,row.topic());
                    assertEquals(new PushMessage(1,id,1001,"demo@example.invalid",ChannelType.EMAIL,
                            rt.equals(id) ? MessageType.REALTIME : MessageType.SUMMARY,
                            "RSS test","Line one\nLine two",message.acceptedAt()),message);
                    String token = Base64.getUrlEncoder().withoutPadding().encodeToString(id.getBytes(StandardCharsets.UTF_8));
                    String ack = "ACK "+token+" "+row.topic()+" "+row.partition()+" "+row.offset();
                    assertEquals(1,capture.list.stream().filter(e -> e.getFormattedMessage().equals(ack)).count());
                    verify(publisher).publish(message);
                    System.out.println("AUDIT read "+id+" "+message.acceptedAt()+" "+ack);
                }
                assertTrue(missing.isEmpty());
            }
            clearInvocations(publisher);
            try (var reader = new KafkaReadback(ADDRESS)) {
                request(port,"bad-01"+suffix,"REALTIME",true,400,"INVALID_REQUEST");
                verify(publisher,never()).publish(any());
                assertTrue(reader.read("invalid").isEmpty());
                assertEquals(2,capture.list.stream().filter(e -> e.getFormattedMessage().startsWith("ACK ")).count());
            }
        } finally {
            logger.detachAppender(capture);
            capture.stop();
        }
    }

    @Test @Order(2) void noKafkaProtocol() throws Exception {
        try (var socket = new ServerSocket(0,50,InetAddress.getByName("127.0.0.1"));
             var ctx = start("127.0.0.1:"+socket.getLocalPort())) {
            System.out.println("AUDIT TCP only "+socket.getLocalPort());
            request(ctx.getWebServer().getPort(),"fail-01"+suffix,"REALTIME",false,504,"UNKNOWN");
        }
    }
}
