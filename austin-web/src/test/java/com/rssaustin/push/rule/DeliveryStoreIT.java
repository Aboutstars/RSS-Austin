package com.rssaustin.push.rule;

import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.mail.*;
import com.rssaustin.push.consumer.LocalListenerFactory;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.test.util.ReflectionTestUtils;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.*;
import java.util.*;
import java.util.concurrent.atomic.*;
import java.util.function.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static com.rssaustin.push.rule.DeliveryStore.Admission.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
public class DeliveryStoreIT {
    private final TemporaryRedis redis = new TemporaryRedis();
    public DeliveryStoreIT() throws Exception {}
    @BeforeAll void start() throws Exception { redis.start(); }
    @AfterAll void close() throws Exception { redis.close(); }

    private PushMessage sample(String id) throws Exception {
        var m = new PushMessage(1,id,1,id+"@example.invalid",ChannelType.EMAIL,MessageType.REALTIME,"title","body",1);
        for (String k : keys(m,Demo.START)) redis.register(k);
        return m;
    }

    public static List<String> keys(PushMessage m,long now) {
        return List.of(ContentKey.of(m),BusinessDay.of(m.receiver(),now).key(),DeliveryAttempt.keyOf(m.messageId()));
    }

    @Test void ownership() throws Exception {
        var m = sample("owner");
        var clock = new AtomicLong(Demo.START);
        var store = new DeliveryStore(redis::connect,300000,3,20,604800000,clock::get);
        var a = DeliveryAttempt.create(m);
        assertEquals(NEW_GRANTED,store.reserve(m,a));
        var first = store.status(m.messageId());
        clock.addAndGet(20001);
        Thread.sleep(150);
        assertTrue(store.status(m.messageId()).overdue());
        assertEquals(PROCESSING,store.reserve(m,DeliveryAttempt.create(m)));
        for (var wrong : List.of(DeliveryAttempt.create(m),new DeliveryAttempt(a.key(),"0".repeat(64),a.owner())))
            assertThrows(JedisDataException.class,()->store.finish(wrong,DeliveryStore.State.COMPLETED));
        store.finish(a,DeliveryStore.State.COMPLETED);
        assertThrows(JedisDataException.class,()->store.finish(a,DeliveryStore.State.FAILED));
        assertEquals(COMPLETED,store.reserve(m,a));
        var last = store.status(m.messageId());
        assertTrue(last.ttlMs() < first.ttlMs()-100);
        System.out.printf("CH12 ownership rejected stale, ttl=%d -> %d%n",first.ttlMs(),last.ttlMs());
    }

    @Test void expired() throws Exception {
        var m = sample("expiry");
        var store = new DeliveryStore(redis::connect,100,3,20,2000,()->Demo.START);
        var a = DeliveryAttempt.create(m);
        assertEquals(NEW_GRANTED,store.reserve(m,a));
        Thread.sleep(2150);
        assertEquals(DeliveryStore.State.ABSENT,store.status(m.messageId()).state());
        assertThrows(JedisDataException.class,()->store.finish(a,DeliveryStore.State.COMPLETED));
        var b = DeliveryAttempt.create(m);
        assertEquals(NEW_GRANTED,store.reserve(m,b));
        assertThrows(JedisDataException.class,()->store.finish(a,DeliveryStore.State.COMPLETED));
        store.finish(b,DeliveryStore.State.COMPLETED);
    }

    @Test void damaged() throws Exception {
        var db = redis.observer;
        var store = new DeliveryStore(redis::connect,300000,3,20,604800000,()->Demo.START);
        for (String change : List.of("missing","extra","persistent","wrong","reason")) {
            var m = sample(change);
            var a = DeliveryAttempt.create(m);
            assertEquals(NEW_GRANTED,store.reserve(m,a));
            switch (change) {
                case "missing" -> db.hdel(a.key(),"state");
                case "extra" -> db.hset(a.key(),"extra","1");
                case "persistent" -> db.persist(a.key());
                case "wrong" -> db.set(a.key(),"wrong");
                case "reason" -> db.hset(a.key(),"reason","LIMITED");
            }
            assertThrows(JedisDataException.class,()->store.status(m.messageId()));
            assertThrows(JedisDataException.class,()->store.reserve(m,a));
            assertThrows(JedisDataException.class,()->store.finish(a,DeliveryStore.State.COMPLETED));
        }
    }

    public static class Demo implements AutoCloseable {
        public static final long START = 1767175200000L;
        public final AtomicLong now = new AtomicLong(START);
        public final AtomicInteger finishes = new AtomicInteger();
        public final AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
        public final LocalMockTransport mock;
        public final DeliveryStore store;
        public final LocalListenerFactory factory;
        public volatile String fault = "";

        public Demo(TemporaryRedis redis, String mode, LocalMockTransport shared) {
            context.getEnvironment().setActiveProfiles("local-demo");
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("delivery",
                    Map.of("rss.push.delivery.enabled","true","rss.push.delivery.daily","20",
                            "rss.push.mail.mock.enabled","true","rss.push.mail.mock.mode",mode)));
            Supplier<Jedis> source = () -> {
                var client = redis.connect();
                if (fault.equals("offline") || (fault.equals("disconnect") && finishes.get() == 1)) {
                    redis.observer.clientKill(new redis.clients.jedis.params.ClientKillParams()
                            .id(Long.toString(client.clientId())));
                }
                return client;
            };
            context.getBeanFactory().registerSingleton("deliveryRedisConnections",source);
            context.getBeanFactory().addBeanPostProcessor(new BeanPostProcessor() {
                @Override public Object postProcessAfterInitialization(Object bean,String name) {
                    if (bean instanceof LocalMockTransport && shared != null) return shared;
                    if (!(bean instanceof DeliveryStore original)) return bean;
                    ReflectionTestUtils.setField(original,"clock",(LongSupplier) now::get);
                    var proxy = spy(original);
                    doAnswer(call -> {
                        var result = call.callRealMethod();
                        if (fault.equals("reserved")) throw new IllegalStateException("reserved");
                        return result;
                    }).when(proxy).reserve(any(),any());
                    doAnswer(call -> {
                        if (fault.equals("accepted")) throw new IllegalStateException("accepted");
                        finishes.incrementAndGet();
                        var reply = call.callRealMethod();
                        if (fault.equals("reply")) throw new IllegalStateException("reply");
                        return reply;
                    }).when(proxy).finish(any(),any());
                    return proxy;
                }
            });
            context.register(LocalMailConfiguration.class,LocalDeliveryConfiguration.class);
            context.refresh();
            assertSame(source,context.getBean("deliveryRedisConnections"));
            mock = context.getBean(LocalMockTransport.class);
            store = context.getBean(DeliveryStore.class);
            factory = context.getBean(LocalListenerFactory.class);
        }

        public void close() { context.close(); }
    }
}
