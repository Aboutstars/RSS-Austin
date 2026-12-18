package com.rssaustin.push.consumer;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.mock.env.MockEnvironment;
import static org.junit.jupiter.api.Assertions.*;

class MockRuntimeConfigurationTests {
    MockEnvironment valid() {
        var env=new MockEnvironment();
        env.setActiveProfiles("local-kafka","local-trace","local-demo");
        for(String key:new String[]{"rss.kafka.enabled","rss.push.delivery.enabled","rss.push.mail.mock.enabled",
                "rss.push.trace.query-enabled","rss.push.trace.publish-enabled","rss.push.trace.projector-enabled"})env.setProperty(key,"true");
        env.setProperty("server.address","127.0.0.1");env.setProperty("rss.push.delivery.host","127.0.0.1");env.setProperty("rss.push.trace.redis.host","127.0.0.1");
        env.setProperty("rss.kafka.bootstrap-servers","127.0.0.1:19192");env.setProperty("rss.push.trace.bootstrap-servers","127.0.0.1:19192");
        env.setProperty("rss.kafka.realtime","rss.email.realtime");env.setProperty("rss.kafka.summary","rss.email.summary");
        env.setProperty("rss.push.delivery.port","16379");env.setProperty("rss.push.trace.redis.port","16380");return env;
    }
    @Test void disabledUnlessExplicitlyEnabled(){try(var context=new AnnotationConfigApplicationContext()){
        context.setEnvironment(valid());context.register(MockRuntimeConfiguration.class);context.refresh();
        assertTrue(context.getBeansOfType(LocalMockWorkers.class).isEmpty());}}
    @Test void permitsOnlyIsolatedMock() {assertEquals("127.0.0.1:19192",MockRuntimeConfiguration.validate(valid()));
        var e=valid();e.setProperty("rss.management.allow-real-send","true");assertThrows(IllegalArgumentException.class,()->MockRuntimeConfiguration.validate(e));
        var smtp=valid();smtp.addActiveProfile("qq-smtp");assertThrows(IllegalArgumentException.class,()->MockRuntimeConfiguration.validate(smtp));
        var feishu=valid();feishu.addActiveProfile("feishu-webhook");assertThrows(IllegalArgumentException.class,()->MockRuntimeConfiguration.validate(feishu));}
    @Test void forbidsMixedAddressesOrGroups(){
        var e=valid();e.setProperty("rss.push.delivery.port","16380");assertThrows(IllegalArgumentException.class,()->MockRuntimeConfiguration.validate(e));
        var remote=valid();remote.setProperty("rss.kafka.bootstrap-servers","broker.example:9092");assertThrows(IllegalArgumentException.class,()->MockRuntimeConfiguration.validate(remote));
        var group=valid();group.setProperty("rss.push.trace.group","another");assertThrows(IllegalArgumentException.class,()->MockRuntimeConfiguration.validate(group));
        var disabled=valid();disabled.setProperty("rss.push.trace.projector-enabled","false");assertThrows(IllegalArgumentException.class,()->MockRuntimeConfiguration.validate(disabled));}
}
