package com.rssaustin.push.kafka;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.*;
import org.springframework.core.env.Environment;
import org.springframework.beans.factory.ObjectProvider;
import com.rssaustin.push.consumer.SmtpDeployment;
import com.rssaustin.push.mail.SmtpDispatchGate;
import java.util.HashMap;

@Configuration(proxyBeanMethods = false)
@Profile("local-kafka")
@ConditionalOnProperty(name = "rss.kafka.enabled", havingValue = "true")
public class KafkaPublisherConfiguration {
    @Bean(destroyMethod = "close")
    Producer<String, String> kafkaProducer(Environment env, ObjectProvider<SmtpDeployment> deployments) {
        var address = env.getRequiredProperty("rss.kafka.bootstrap-servers");
        if (SmtpDeployment.protectedMode(env)) {
            SmtpDeployment.preflight(env);
            var deployment = deployments.getIfAvailable();
            if (deployment == null || !deployment.verified() || !address.equals(deployment.broker())) {
                throw new IllegalStateException("QQ SMTP deployment not verified");
            }
        }
        if (!address.matches("127[.]0[.]0[.]1:[0-9]{1,5}")) {
            throw new IllegalArgumentException("Local Kafka requires a loopback address");
        }
        var settings = Binder.get(env).bind("rss.kafka.producer", Bindable.mapOf(String.class, String.class)).get();
        var config = new HashMap<String, Object>(settings);
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, address);
        return new KafkaProducer<>(config, new StringSerializer(), new StringSerializer());
    }

    @Bean
    @Profile("!feishu-webhook")
    KafkaMessagePublisher kafkaPublisher(Producer<String, String> producer, Environment env,
                                         ObjectProvider<SmtpDispatchGate> gates) {
        SmtpDispatchGate gate = gates.getIfAvailable();
        if (SmtpDeployment.intended(env) && gate == null) {
            throw new IllegalStateException("QQ SMTP ingress gate not installed");
        }
        return new KafkaMessagePublisher(producer, env.getRequiredProperty("rss.kafka.realtime"),
                env.getRequiredProperty("rss.kafka.summary"), gate);
    }
}
