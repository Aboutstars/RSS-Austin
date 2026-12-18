package com.rssaustin.push.feishu;

import com.rssaustin.push.consumer.*;
import com.rssaustin.push.mail.QqSmtpConfiguration;
import com.rssaustin.push.mail.SmtpDispatchGate;
import com.rssaustin.push.rule.DeliveryConfiguration;
import com.rssaustin.push.rule.DeliveryStore;
import com.rssaustin.push.trace.TraceSink;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.function.Supplier;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.*;
import org.springframework.core.env.Environment;
import redis.clients.jedis.Jedis;

@Configuration(proxyBeanMethods = false)
@Profile("feishu-webhook & !qq-smtp & !local-demo")
@Import(DeliveryConfiguration.class)
public class FeishuConfiguration {
    static final String PREFIX = SmtpDeployment.FEISHU_PREFIX;

    /** Only an explicitly supplied test bean substitutes loopback for the packaged HTTPS endpoint. */
    @FunctionalInterface
    public interface BotSource {
        FeishuWebhook.Bot get(String alias);
    }

    record BotRegistry(Map<String, FeishuWebhook.Bot> bots) {
        @Override public String toString() { return "FeishuBotRegistry[redacted]"; }
    }

    @Bean
    BotRegistry feishuBots(Environment environment, ObjectProvider<BotSource> sources) {
        var bots = new TreeMap<String, FeishuWebhook.Bot>();
        var identities = new HashSet<String>();
        var source = sources.getIfAvailable(() -> alias -> {
            String suffix = alias.replace('-', '_').toUpperCase(Locale.ROOT);
            return FeishuWebhook.Bot.production(System.getenv("RSS_FEISHU_WEBHOOK_" + suffix),
                    System.getenv("RSS_FEISHU_SIGNING_" + suffix));
        });
        for (String alias : environment.getRequiredProperty(PREFIX + "aliases").split(",", -1)) {
            if (!FeishuMessage.validAlias(alias) || bots.containsKey(alias)) {
                throw new IllegalArgumentException("Invalid or duplicate Feishu target alias");
            }
            var bot = source.get(alias);
            if (!identities.add(bot.binding())) throw new IllegalArgumentException("Duplicate Feishu webhook binding");
            bots.put(alias, bot);
        }
        return new BotRegistry(Map.copyOf(bots));
    }

    @Bean
    SmtpDispatchGate feishuDispatchGate(BotRegistry bots) {
        return SmtpDispatchGate.forGroupAliases(bots.bots().keySet());
    }

    @Bean(destroyMethod = "close")
    SmtpDeployment feishuDeployment(Environment env, BotRegistry bots,
            ObjectProvider<QqSmtpConfiguration.LocalCredentials> credentials,
            @Qualifier("traceRedisConnections") Supplier<Jedis> trace) {
        var local = credentials.getIfAvailable(QqSmtpConfiguration::processCredentials);
        try (var business = QqSmtpConfiguration.connectBusiness(env, local.businessRedis()); var projection = trace.get()) {
            return SmtpDeployment.verify(env, fingerprint(bots), business, projection);
        }
    }

    @Bean
    Supplier<Jedis> deliveryRedisConnections(Environment env, SmtpDeployment deployment, SmtpDispatchGate gate,
                                              ObjectProvider<QqSmtpConfiguration.LocalCredentials> credentials) {
        var local = credentials.getIfAvailable(QqSmtpConfiguration::processCredentials);
        return QqSmtpConfiguration.verifiedBusiness(env, deployment, gate, local::businessRedis);
    }

    @Bean
    FeishuWebhook feishuWebhook(BotRegistry bots, SmtpDispatchGate gate,
                                 @Qualifier("deliveryRedisConnections") Supplier<Jedis> business) {
        return new FeishuWebhook(bots.bots(), gate, () -> {
            try (var redis = business.get()) { redis.ping(); }
        });
    }

    @Bean(destroyMethod = "close")
    ConsumerPools feishuPools() {
        return new ConsumerPools();
    }

    @Bean(initMethod = "start", destroyMethod = "close")
    QqSmtpRuntime feishuRuntime(Environment env, SmtpDeployment deployment, ConsumerPools pools, DeliveryStore store,
                               TraceSink trace, FeishuWebhook webhook, SmtpDispatchGate gate) {
        return QqSmtpRuntime.feishu(deployment, pools, store, trace, webhook, gate,
                env.getRequiredProperty(PREFIX + "deployment-id"));
    }

    private static String fingerprint(BotRegistry registry) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            new TreeMap<>(registry.bots()).forEach((alias, bot) ->
                    digest.update((alias + "\n" + bot.binding() + "\n").getBytes(StandardCharsets.UTF_8)));
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("Feishu policy fingerprint unavailable");
        }
    }
}
