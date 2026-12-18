package com.rssaustin.push.trace;

import com.rssaustin.push.consumer.SmtpDeployment;
import com.rssaustin.push.mail.QqSmtpConfiguration;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import java.util.Map;
import java.util.function.Supplier;
import java.util.regex.Pattern;
import redis.clients.jedis.Jedis;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;

@Configuration(proxyBeanMethods=false)
@Profile("local-trace")
public class TraceConfiguration {
    private static final String RUN_ID_FIELD = "run_id:";
    private static final Pattern RUN_ID = Pattern.compile("[a-f0-9]{40}");
    @Bean
    @ConditionalOnProperty(name="rss.push.trace.publish-enabled",havingValue="true")
    KafkaTracePublisher tracePublisher(Environment env, ObjectProvider<SmtpDeployment> deployments) {
        String address = verifiedAddress(env, deployments);
        return new KafkaTracePublisher(() -> new KafkaProducer<>(Map.of(
                "bootstrap.servers",address,"max.block.ms",1000,"buffer.memory",1048576,
                "acks","all","delivery.timeout.ms",2500,"request.timeout.ms",1500,
                "client.id","rss-trace-publisher"),new StringSerializer(),new StringSerializer()),publisherCapacity(env));
    }

    static int publisherCapacity(Environment env) {
        if (!env.acceptsProfiles(Profiles.of("local-kafka & local-trace & local-demo & !qq-smtp & !feishu-webhook"))
                || !env.getProperty("rss.push.mock-runtime.enabled",Boolean.class,false) || SmtpDeployment.protectedMode(env))
            return KafkaTracePublisher.DEFAULT_CAPACITY;
        int capacity=env.getProperty("rss.push.mock-runtime.trace-queue-capacity",Integer.class,4096);
        if (capacity<1 || capacity>65536) throw new IllegalArgumentException("Trace queue capacity must be 1..65536");
        return capacity;
    }

    @Configuration(proxyBeanMethods=false)
    @Profile("local-trace")
    @org.springframework.boot.autoconfigure.condition.ConditionalOnExpression(
            "${rss.push.trace.projector-enabled:false} || ${rss.push.trace.query-enabled:false}")
    static class TimelineConfiguration {
        @Bean
        @org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean(name="traceRedisConnections")
        Supplier<Jedis> traceRedisConnections(Environment env,
                ObjectProvider<QqSmtpConfiguration.LocalCredentials> credentials) {
            String host = env.getRequiredProperty("rss.push.trace.redis.host");
            int port = env.getRequiredProperty("rss.push.trace.redis.port",Integer.class);
            String expected = env.getRequiredProperty("rss.push.trace.redis.run-id");
            boolean smtp = SmtpDeployment.intended(env);
            var local = SmtpDeployment.protectedMode(env) ? credentials.getIfAvailable() : null;
            if (smtp) {
                String authorization = local == null ? System.getenv("RSS_QQ_SMTP_AUTH_CODE") : local.authorization();
                if (authorization == null || authorization.isBlank()) {
                    throw new IllegalArgumentException("QQ SMTP credential required");
                }
            }
            String secret = local == null ? System.getenv("RSS_TRACE_REDIS_PASSWORD") : local.traceRedis();
            if (!host.equals("127.0.0.1") || port < 1 || port > 65535 || port == 6379 || port == 19092
                    || !RUN_ID.matcher(expected).matches() || secret == null || secret.isBlank()
                    || Integer.toString(port).equals(env.getProperty("rss.push.delivery.port"))
                    || expected.equals(env.getProperty("rss.push.delivery.run-id")))
                throw new IllegalArgumentException("Isolated trace Redis required");
            return verifiedConnections(() -> {
                var client = new Jedis(host,port,2000);
                try {
                    client.auth(secret);
                    return client;
                } catch (RuntimeException failed) {
                    client.close();
                    throw new IllegalStateException("Trace Redis identity not verified");
                }
            },expected);
        }

        @Bean
        TraceTimeline traceTimeline(@Qualifier("traceRedisConnections") Supplier<Jedis> source,
                @Qualifier("deliveryRedisConnections") ObjectProvider<Supplier<Jedis>> business) {
            var other = business.getIfAvailable();
            if (other != null) {
                try (var trace = source.get(); var state = other.get()) {
                    if (runId(trace).equals(runId(state))) throw new IllegalArgumentException("Trace Redis must be independent");
                }
            }
            return new TraceTimeline(source);
        }

        @Bean(initMethod="start",destroyMethod="close")
        @ConditionalOnProperty(name="rss.push.trace.projector-enabled",havingValue="true")
        TraceProjector traceProjector(Environment env,TraceTimeline timeline, ObjectProvider<SmtpDeployment> deployments) {
            boolean mock = env.getProperty("rss.push.mock-runtime.enabled", Boolean.class, false)
                    && env.acceptsProfiles(org.springframework.core.env.Profiles.of("local-demo & !qq-smtp & !feishu-webhook"));
            String group = env.getProperty("rss.push.trace.group",TraceProjector.GROUP + (mock ? "-mock-v1" : ""));
            return new TraceProjector(verifiedAddress(env, deployments),group,timeline,mock);
        }
    }

    /** Validates each authenticated connection before handing it to the projector or query. */
    public static Supplier<Jedis> verifiedConnections(Supplier<Jedis> authenticated,String expected) {
        if (expected == null || !RUN_ID.matcher(expected).matches())
            throw new IllegalArgumentException("Invalid trace Redis identity configuration");
        return () -> {
            var client = authenticated.get();
            try {
                if (expected.equals(runId(client))) return client;
            } catch (RuntimeException failed) {
                client.close();
                throw new IllegalStateException("Trace Redis identity not verified");
            }
            client.close();
            throw new IllegalStateException("Trace Redis identity not verified");
        };
    }

    static String parseRunId(String info) {
        var fields = info.lines().filter(s->s.startsWith(RUN_ID_FIELD)).limit(2).toList();
        if (fields.size()!=1) throw new IllegalStateException("Missing or ambiguous Redis identity");
        String value = fields.get(0).substring(RUN_ID_FIELD.length());
        if (!RUN_ID.matcher(value).matches()) throw new IllegalStateException("Malformed Redis identity");
        return value;
    }

    private static String runId(Jedis client) {
        return parseRunId(client.info("server"));
    }

    static String address(Environment env) {
        String value = env.getRequiredProperty("rss.push.trace.bootstrap-servers");
        if (!value.matches("127[.]0[.]0[.]1:[0-9]{1,5}"))
            throw new IllegalArgumentException("Isolated trace broker required");
        int port = Integer.parseInt(value.substring(10));
        if (port <= 0 || port > 65535 || port == 19092 || port == 6379)
            throw new IllegalArgumentException("Isolated trace broker required");
        return value;
    }

    private static String verifiedAddress(Environment env, ObjectProvider<SmtpDeployment> deployments) {
        String address = address(env);
        if (SmtpDeployment.protectedMode(env)) {
            SmtpDeployment.preflight(env);
            var deployment = deployments.getIfAvailable();
            if (deployment == null || !deployment.verified() || !address.equals(deployment.broker())) {
                throw new IllegalStateException("QQ SMTP deployment not verified");
            }
        }
        return address;
    }
}
