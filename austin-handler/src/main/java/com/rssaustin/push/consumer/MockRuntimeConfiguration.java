package com.rssaustin.push.consumer;

import com.rssaustin.push.trace.TraceProjector;
import com.rssaustin.push.trace.KafkaTracePublisher;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import java.util.List;

@Configuration(proxyBeanMethods=false)
@ConditionalOnProperty(name="rss.push.mock-runtime.enabled",havingValue="true")
public class MockRuntimeConfiguration {
    public static final String TRACE_GROUP=TraceProjector.GROUP+"-mock-v1";
    /** Fail during registry construction, before starting any network-enabled bean. */
    @Bean static BeanFactoryPostProcessor mockConfigurationGuard(Environment env) { return bf -> validate(env); }

    static String validate(Environment e) {
        if (!e.acceptsProfiles(Profiles.of("local-demo & local-trace & local-kafka & !qq-smtp & !feishu-webhook"))
                || SmtpDeployment.protectedMode(e) || e.getProperty("rss.management.allow-real-send",Boolean.class,false))
            throw new IllegalArgumentException("Mock runtime requires only isolated local channel profiles");
        for (String key:List.of("rss.kafka.enabled","rss.push.delivery.enabled","rss.push.mail.mock.enabled",
                "rss.push.trace.query-enabled","rss.push.trace.publish-enabled","rss.push.trace.projector-enabled"))
            if (!e.getProperty(key,Boolean.class,false)) throw new IllegalArgumentException("Mock runtime requires "+key);
        if (!"127.0.0.1".equals(e.getProperty("server.address"))
                || !"127.0.0.1".equals(e.getProperty("rss.push.delivery.host"))
                || !"127.0.0.1".equals(e.getProperty("rss.push.trace.redis.host"))
                || !"none".equalsIgnoreCase(e.getProperty("server.forward-headers-strategy","none")))
            throw new IllegalArgumentException("Mock runtime accepts direct loopback deployment only");
        var b=e.getRequiredProperty("rss.kafka.bootstrap-servers");
        if (!b.matches("127[.]0[.]0[.]1:[1-9][0-9]{0,4}") || !b.equals(e.getProperty("rss.push.trace.bootstrap-servers")))
            throw new IllegalArgumentException("Mock requires one common loopback broker");
        int bp=Integer.parseInt(b.substring(10)), dp=e.getRequiredProperty("rss.push.delivery.port",Integer.class),
                tp=e.getRequiredProperty("rss.push.trace.redis.port",Integer.class);
        for(int p:List.of(bp,dp,tp)) if(p<=0||p>65535||p==19092||p==6379) throw new IllegalArgumentException("Expected isolated non-default service port");
        if (bp==dp || bp==tp || dp==tp) throw new IllegalArgumentException("Service ports must be distinct");
        if (!TRACE_GROUP.equals(e.getProperty("rss.push.trace.group",TRACE_GROUP))
                || !"rss.email.realtime".equals(e.getProperty("rss.kafka.realtime"))
                || !"rss.email.summary".equals(e.getProperty("rss.kafka.summary")))
            throw new IllegalArgumentException("Unexpected Mock group or topic");
        return b;
    }

    @Bean(initMethod="start",destroyMethod="close")
    LocalMockWorkers localMockWorkers(Environment e,LocalListenerFactory listeners,TraceProjector projector,KafkaTracePublisher publisher) {
        return new LocalMockWorkers(validate(e),listeners,projector,publisher);
    }
}
