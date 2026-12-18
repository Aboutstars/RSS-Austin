package com.rssaustin.push.mail;

import com.rssaustin.push.consumer.SmtpDeployment;
import com.rssaustin.push.consumer.QqSmtpRuntime;
import com.rssaustin.push.consumer.LocalListenerFactory;
import com.rssaustin.push.rule.DeliveryConfiguration;
import com.rssaustin.push.rule.IdempotentDelivery;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.util.Collections;
import java.util.Arrays;
import java.util.List;
import java.util.function.Supplier;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Profile;
import org.springframework.core.Ordered;
import org.springframework.core.env.Environment;
import org.springframework.web.filter.OncePerRequestFilter;
import redis.clients.jedis.Jedis;

@Configuration(proxyBeanMethods = false)
public class QqSmtpConfiguration {
    @Bean
    static BeanFactoryPostProcessor qqSmtpPreflight(Environment env) {
        return ignored -> {
            if (SmtpDeployment.protectedMode(env)) SmtpDeployment.preflight(env);
        };
    }

    public interface LocalCredentials {
        String authorization();
        String businessRedis();
        String traceRedis();
    }

    /** A test-source configuration may supply a connector; packaged configuration has no runtime override. */
    public interface TransportFactory {
        QqSmtpTransport create(String sender, String authorization, SmtpDispatchGate gate, Runnable verifyBusiness);
    }

    public static LocalCredentials processCredentials() {
        return new LocalCredentials() {
            @Override public String authorization() { return System.getenv("RSS_QQ_SMTP_AUTH_CODE"); }
            @Override public String businessRedis() { return System.getenv("RSS_DELIVERY_REDIS_PASSWORD"); }
            @Override public String traceRedis() { return System.getenv("RSS_TRACE_REDIS_PASSWORD"); }
        };
    }

    @Configuration(proxyBeanMethods = false)
    @Profile("qq-smtp & !feishu-webhook & !local-demo")
    @Import(DeliveryConfiguration.class)
    static class QqMode {
        @Bean
        SmtpDispatchGate smtpDispatchGate(Environment env) {
            return new SmtpDispatchGate(recipients(env));
        }

        @Bean(destroyMethod = "close")
        SmtpDeployment smtpDeployment(Environment env, ObjectProvider<LocalCredentials> credentials,
                                      @Qualifier("traceRedisConnections") Supplier<Jedis> trace) {
            var identity = credentials.getIfAvailable(QqSmtpConfiguration::processCredentials);
            requireSecret(identity.authorization());
            var sender = SmtpDispatchGate.canonicalAddress(env.getRequiredProperty(SmtpDeployment.PREFIX + "sender"));
            if (!sender.endsWith("@qq.com")) throw new IllegalArgumentException("QQ SMTP sender required");
            var policy = policyFingerprint(sender, recipients(env));
            try (var business = connectBusiness(env, identity.businessRedis()); var projection = trace.get()) {
                return SmtpDeployment.verify(env, policy, business, projection);
            }
        }

        @Bean
        Supplier<Jedis> deliveryRedisConnections(Environment env, SmtpDeployment deployment,
                                                  ObjectProvider<LocalCredentials> credentials,
                                                  SmtpDispatchGate gate) {
            var identity = credentials.getIfAvailable(QqSmtpConfiguration::processCredentials);
            return verifiedBusiness(env, deployment, gate, identity::businessRedis);
        }

        @Bean(destroyMethod = "close")
        QqSmtpTransport qqSmtpTransport(Environment env, ObjectProvider<LocalCredentials> credentials,
                                       ObjectProvider<TransportFactory> factories, SmtpDispatchGate gate,
                                       @Qualifier("deliveryRedisConnections") Supplier<Jedis> business) {
            String sender = env.getRequiredProperty(SmtpDeployment.PREFIX + "sender");
            String authorization = requireSecret(credentials.getIfAvailable(QqSmtpConfiguration::processCredentials).authorization());
            Runnable verify = () -> {
                try (var client = business.get()) { client.ping(); }
            };
            return factories.getIfAvailable(() -> QqSmtpTransport::forQq).create(sender, authorization, gate, verify);
        }

        @Bean
        EmailStrategy qqEmailStrategy(QqSmtpTransport transport) {
            return new EmailStrategy(transport);
        }

        @Bean
        ChannelRouter qqChannelRouter(EmailStrategy strategy) {
            return new ChannelRouter(List.of(strategy));
        }

        @Bean(initMethod = "start", destroyMethod = "close")
        QqSmtpRuntime qqSmtpRuntime(Environment env, SmtpDeployment deployment, LocalListenerFactory factory,
                                   IdempotentDelivery delivery, SmtpDispatchGate gate) {
            return new QqSmtpRuntime(deployment, factory, delivery, gate,
                    env.getRequiredProperty(SmtpDeployment.PREFIX + "deployment-id"));
        }

        private static List<String> recipients(Environment env) {
            return Arrays.asList(env.getRequiredProperty(SmtpDeployment.PREFIX + "recipients").split(",", -1));
        }

        private static String policyFingerprint(String sender, List<String> recipients) {
            try {
                String policy = sender + "\n" + String.join("\n", recipients.stream()
                        .map(SmtpDispatchGate::canonicalAddress).sorted().toList());
                return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                        .digest(policy.getBytes(StandardCharsets.UTF_8)));
            } catch (NoSuchAlgorithmException impossible) {
                throw new IllegalStateException(impossible);
            }
        }

        private static String requireSecret(String value) {
            if (value == null || value.isBlank()) throw new IllegalArgumentException("QQ SMTP credential required");
            return value;
        }
    }

    public static Jedis connectBusiness(Environment env, String secret) {
        if (secret == null || secret.isBlank()) throw new IllegalArgumentException("Business Redis credential required");
        var client = new Jedis("127.0.0.1", env.getRequiredProperty("rss.push.delivery.port", Integer.class), 2000);
        try {
            client.auth(secret);
            String expected = "run_id:" + env.getRequiredProperty("rss.push.delivery.run-id");
            if (client.info("server").lines().noneMatch(expected::equals)) throw new IllegalStateException("Wrong Redis identity");
            return client;
        } catch (RuntimeException failure) {
            client.close();
            throw new IllegalStateException("Business Redis not verified");
        }
    }

    public static Supplier<Jedis> verifiedBusiness(Environment env, SmtpDeployment deployment, SmtpDispatchGate gate,
                                                    Supplier<String> secret) {
        return () -> {
            Jedis business = null;
            try {
                business = connectBusiness(env, secret.get());
                deployment.verifyBusinessMarker(business);
                return business;
            } catch (RuntimeException failure) {
                gate.close();
                if (business != null) business.close();
                throw new IllegalStateException("Business Redis not verified");
            }
        };
    }

    @Bean
    @Profile({SmtpDeployment.PROFILE, SmtpDeployment.FEISHU_PROFILE})
    FilterRegistrationBean<LocalRequestFilter> qqSmtpLocalRequests() {
        var registration = new FilterRegistrationBean<>(new LocalRequestFilter());
        registration.addUrlPatterns("/send", "/send/feishu", "/local/trace/query");
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE);
        return registration;
    }

    static final class LocalRequestFilter extends OncePerRequestFilter {
        @Override
        protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
                throws IOException, ServletException {
            String authority = "127.0.0.1:" + request.getLocalPort();
            if (!"127.0.0.1".equals(request.getRemoteAddr())
                    || !Collections.list(request.getHeaders("Host")).equals(java.util.List.of(authority))
                    || Collections.list(request.getHeaderNames()).stream().anyMatch(name -> {
                        String key = name.toLowerCase(java.util.Locale.ROOT);
                        return key.equals("forwarded") || key.startsWith("x-forwarded-");
                    })) {
                response.setStatus(HttpServletResponse.SC_BAD_REQUEST);
                return;
            }
            var origins = Collections.list(request.getHeaders("Origin"));
            var sites = Collections.list(request.getHeaders("Sec-Fetch-Site"));
            if ((!origins.isEmpty() && !origins.equals(java.util.List.of("http://" + authority)))
                    || (!sites.isEmpty() && !sites.equals(java.util.List.of("same-origin"))
                                         && !sites.equals(java.util.List.of("none")))
                    || ("OPTIONS".equals(request.getMethod())
                            && request.getHeader("Access-Control-Request-Method") != null)) {
                response.setStatus(HttpServletResponse.SC_FORBIDDEN);
                return;
            }
            chain.doFilter(request, response);
        }
    }
}
