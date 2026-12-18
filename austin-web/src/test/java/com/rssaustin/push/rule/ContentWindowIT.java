package com.rssaustin.push.rule;

import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.*;
import com.rssaustin.push.mail.*;
import org.junit.jupiter.api.*;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.*;
import java.util.concurrent.*;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.mockito.Mockito.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import static org.junit.jupiter.api.Assertions.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ContentWindowIT {
    private static final int W = 300_000;
    private static final long T = 1_700_000_000_000L;
    private static final String ADDRESS = "demo@example.invalid";
    private final AtomicLong now = new AtomicLong(T);
    private TemporaryRedis redis;
    private Jedis db;
    private AnnotationConfigApplicationContext context;
    private LocalMockTransport mock;
    private String subject;

    @BeforeAll void start() throws Exception {
        redis = new TemporaryRedis();
        redis.start();
        db = redis.observer;
    }

    @AfterAll void stop() throws Exception {
        if (redis != null) redis.close();
    }

    @BeforeEach void setup(TestInfo test) {
        now.set(T);
        subject = test.getTestMethod().orElseThrow().getName();
        context = new AnnotationConfigApplicationContext();
        context.getEnvironment().setActiveProfiles("local-demo");
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("demo",
                Map.of("rss.push.mail.mock.enabled", "true", "rss.push.mail.mock.mode",
                        subject.equals("downstreamFailure") ? "FAILURE" : "SUCCESS")));
        context.register(LocalMailConfiguration.class);
        context.refresh();
        mock = context.getBean(LocalMockTransport.class);
    }

    @AfterEach void cleanup() {
        if (context != null) context.close();
    }

    private PushMessage message(String alias) {
        return new PushMessage(1, subject + "-" + alias, 1001, ADDRESS, ChannelType.EMAIL,
                MessageType.REALTIME, subject, "test", 1);
    }

    private String register(PushMessage message) throws Exception {
        var key = ContentKey.of(message);
        redis.register(key);
        return key;
    }

    private HandlerChain chain(ContentWindowRule rule) {
        return new HandlerChain(c -> HandlerNode.Continue.INSTANCE, rule, context.getBean(ChannelRouter.class));
    }

    private HandlerChain controlled() {
        return chain(new ContentWindowRule(new RedisContentWindow(redis::connect, W, 2, now::get)));
    }

    private int count(String alias) {
        return mock.attempts(message(alias).messageId()).size();
    }

    private Map<String,Long> scores(String key) {
        var result = new TreeMap<String,Long>();
        for (var tuple : db.zrangeWithScores(key, 0, -1)) {
            String id = tuple.getElement();
            assertTrue(id.startsWith(subject + "-"));
            assertEquals(Math.rint(tuple.getScore()), tuple.getScore());
            result.put(id.substring(subject.length() + 1), (long) tuple.getScore());
        }
        assertEquals(result.size(), db.zcard(key));
        return result;
    }

    private void step(HandlerChain chain, String key, String alias, String verdict,
                      Map<String,Long> expected, List<Integer> counts) {
        var result = chain.process(message(alias));
        if (verdict.equals("ALLOW")) assertInstanceOf(HandlerResult.Completed.class, result);
        else assertEquals(new HandlerResult.Rejected(verdict), result);
        var members = scores(key);
        var actual = List.of(count("A"), count("B"), count("C"), count("D"), count("E"));
        long ttl = db.pttl(key);
        assertTrue(ttl > 0 && ttl <= W);
        assertEquals(expected, members);
        assertEquals(counts, actual);
        System.out.printf("CH10 %s %s now=%d %s card=%d members=%s ttl=%d calls=%s%n",
                subject, alias, now.get(), verdict, members.size(), members, ttl, actual);
    }

    private void firstThree(HandlerChain chain, String key) {
        step(chain, key, "A", "ALLOW", Map.of("A", T), List.of(1,0,0,0,0));
        step(chain, key, "B", "ALLOW", Map.of("A", T, "B", T), List.of(1,1,0,0,0));
        step(chain, key, "C", "LIMITED", Map.of("A", T, "B", T), List.of(1,1,0,0,0));
    }

    @Test void boundary() throws Exception {
        var key = register(message("A"));
        var chain = controlled();
        firstThree(chain, key);
        var other = new PushMessage(1, subject+"-X", 1001, "other@example.invalid", ChannelType.EMAIL,
                MessageType.REALTIME, subject, "test", 1);
        var separate = register(other);
        assertInstanceOf(HandlerResult.Completed.class, chain.process(other));
        assertEquals(Map.of("X", T), scores(separate));
        assertEquals(1, count("X"));
        for (String alias : List.of("D", "E")) {
            boolean at = alias.equals("E");
            now.set(T + W - (at ? 0 : 1));
            var old = scores(key);
            assertEquals(Map.of("A", T, "B", T), old);
            long ttl = db.pttl(key);
            assertTrue(ttl > W / 2);
            System.out.printf("CH10 before %s members=%s ttl=%d other=X:1%n", alias, old, ttl);
            step(chain, key, alias, at ? "ALLOW" : "LIMITED", at ? Map.of("E", T+W) : old,
                    List.of(1,1,0,0,at ? 1 : 0));
        }
    }

    @Test void staggered() throws Exception {
        var key = register(message("A"));
        var chain = controlled();
        step(chain,key,"A","ALLOW",Map.of("A",T),List.of(1,0,0,0,0));
        now.incrementAndGet();
        step(chain,key,"B","ALLOW",Map.of("A",T,"B",T+1),List.of(1,1,0,0,0));
        now.set(T+W);
        step(chain,key,"A","ALLOW",Map.of("A",T+W,"B",T+1),List.of(2,1,0,0,0));
    }

    private record Range(long low, long high) {
        boolean overlaps(Range other) { return low <= other.high && high >= other.low; }
    }

    private Range expiry(String key) {
        long start = time();
        long ttl = db.pttl(key);
        assertTrue(ttl > 0);
        return new Range(start+ttl-1, time()+ttl+1);
    }

    @Test void renewal() throws Exception {
        var key = register(message("A"));
        var chain = controlled();
        assertInstanceOf(HandlerResult.Completed.class, chain.process(message("A")));
        for (String alias : List.of("A","B","A","C")) {
            var prior = scores(key);
            var old = expiry(key);
            Thread.sleep(100);
            now.incrementAndGet();
            long before = time();
            var result = chain.process(message(alias));
            var candidate = new Range(before+W-1, time()+W+1);
            var current = expiry(key);
            var after = scores(key);
            System.out.printf("CH10 renewal %s %s old=%s new=%s candidate=%s scores=%s%n",
                    alias,result,old,current,candidate,after);
            assertTrue(candidate.low > old.high);
            if (alias.equals("B")) {
                assertInstanceOf(HandlerResult.Completed.class,result);
                assertEquals(Map.of("A",T,"B",T+2),after);
                assertTrue(current.low > old.high && current.overlaps(candidate));
            } else {
                assertEquals(new HandlerResult.Rejected(alias.equals("A") ? "DUPLICATE" : "LIMITED"),result);
                assertEquals(prior,after);
                assertTrue(current.overlaps(old) && current.high < candidate.low);
            }
        }
    }

    @Test void naturalExpiry() throws Exception {
        var key = register(message("A"));
        assertInstanceOf(HandlerResult.Completed.class,
                chain(new ContentWindowRule(redis::connect,1000,1)).process(message("A")));
        long ttl = db.pttl(key);
        assertTrue(ttl > 0 && ttl <= 1000);
        long limit = System.nanoTime()+SECONDS.toNanos(5);
        while (db.pttl(key) != -2 && System.nanoTime() < limit) Thread.sleep(20);
        assertEquals(-2,db.pttl(key));
        assertFalse(db.exists(key));
        System.out.println("CH10 natural W=1000 ttl="+ttl+" -> -2 exists=0");
    }

    @Test void concurrent() throws Exception {
        var key = register(message("A"));
        var ids = ConcurrentHashMap.<Long>newKeySet();
        var ready = new CountDownLatch(6);
        var go = new CountDownLatch(1);
        var tasks = new TreeMap<String,Future<HandlerResult>>();
        var executor = Executors.newFixedThreadPool(6);
        try {
            for (String alias : List.of("A","B","C","D","E","F")) {
                tasks.put(alias,executor.submit(() -> {
                    try (var client = redis.connect()) {
                        assertTrue(ids.add(client.clientId()));
                        var rule = new ContentWindowRule(new RedisContentWindow(() -> client,W,2,now::get));
                        var chain = chain(rule);
                        ready.countDown();
                        assertTrue(go.await(20,SECONDS));
                        return chain.process(message(alias));
                    }
                }));
            }
            assertTrue(ready.await(20,SECONDS));
            assertEquals(6,ids.size());
            go.countDown();
            var allowed = new TreeMap<String,Long>();
            var limited = new TreeSet<String>();
            var calls = new TreeMap<String,Integer>();
            for (var entry : tasks.entrySet()) {
                String alias = entry.getKey();
                var result = entry.getValue().get(10,SECONDS);
                if (result instanceof HandlerResult.Completed) allowed.put(alias,T);
                else {
                    assertEquals(new HandlerResult.Rejected("LIMITED"),result);
                    limited.add(alias);
                }
                calls.put(alias,count(alias));
                assertEquals(allowed.containsKey(alias) ? 1 : 0,count(alias));
            }
            assertEquals(2,allowed.size());
            assertEquals(allowed,scores(key));
            long ttl = db.pttl(key);
            assertTrue(ttl > 0 && ttl <= W);
            System.out.printf("CH10 race clients=%s allowed=%s limited=%s calls=%s ttl=%d%n",ids,allowed,limited,calls,ttl);
        } finally {
            go.countDown();
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(10,SECONDS));
        }
    }

    @Test void invalidInputs() throws Exception {
        var key = register(message("A"));
        db.zadd(key,1,message("A").messageId());
        for (var args : List.of(List.of("0","2","x","500000"),List.of("1","2147483648","x","500000"),
                List.of("2147483648","1","x","500000"),List.of("1","0","x","500000"),
                List.of("1","1","","500000"),List.of("1","1","x","9007199254740992"),
                List.of("1","1","x","-1"),List.of("1","1","x","1.2"),List.of("1","1","x","1e6"),
                List.of("1","1","x"," 500000"),List.of("1","1"))) {
            assertThrows(JedisDataException.class, () -> db.eval(RedisContentWindow.SCRIPT,List.of(key),args));
            assertEquals(Map.of("A",1L),scores(key));
        }
        db.zadd(key,T+1,message("B").messageId());
        var chain = controlled();
        assertThrows(JedisDataException.class, () -> chain.process(message("C")));
        assertEquals(Map.of("A",1L,"B",T+1),scores(key));
        now.set(9007199254740991L);
        var max = new RedisContentWindow(redis::connect,Integer.MAX_VALUE,Integer.MAX_VALUE,now::get);
        assertEquals(RedisContentWindow.Verdict.ALLOW,max.decide(key,message("D").messageId()));
        assertEquals(Map.of("D",now.get()),scores(key));
        db.set(key,"sentinel");
        assertThrows(JedisDataException.class, () -> chain.process(message("C")));
        assertEquals("sentinel",db.get(key));
        assertEquals(0,count("C"));
    }

    @Test void disconnected() throws Exception {
        var key = register(message("A"));
        try (var client = redis.connect()) {
            var target = spy(client);
            long id = target.clientId();
            long observer = db.clientId();
            assertNotEquals(observer,id);
            String before = TemporaryRedis.field(db.info("stats"),"total_connections_received");
            assertEquals(1,db.clientKill(new redis.clients.jedis.params.ClientKillParams().id(Long.toString(id))));
            assertTrue(db.clientList().lines().noneMatch(s -> s.startsWith("id="+id+" ")));
            var chain = chain(new ContentWindowRule(() -> target));
            var failure = assertThrows(JedisConnectionException.class, () -> chain.process(message("A")));
            verify(target).eval(eq(RedisContentWindow.SCRIPT),eq(List.of(key)),anyList());
            assertTrue(Arrays.stream(failure.getStackTrace()).anyMatch(f -> f.getMethodName().equals("eval")));
            assertEquals(observer,db.clientId());
            String after = TemporaryRedis.field(db.info("stats"),"total_connections_received");
            assertEquals(before,after);
            assertFalse(db.exists(key));
            assertEquals(0,count("A"));
            System.out.printf("CH10 disconnect target=%d observer=%d connections=%s/%s eval=1 calls=0%n",id,observer,before,after);
        }
    }

    @Test void downstreamFailure() throws Exception {
        var key = register(message("A"));
        var chain = controlled();
        var error = assertThrows(MailTransport.DeliveryException.class, () -> chain.process(message("A")));
        assertEquals(MailTransport.Result.FAILED,error.result());
        assertEquals(Map.of("A",T),scores(key));
        now.incrementAndGet();
        step(chain,key,"A","DUPLICATE",Map.of("A",T),List.of(1,0,0,0,0));
    }

    @Test void baseline() throws Exception {
        firstThree(controlled(), register(message("A")));
    }

    private long time() {
        var t = db.time();
        return Long.parseLong(t.get(0)) * 1000 + Long.parseLong(t.get(1)) / 1000;
    }

    @Test void serverTime() throws Exception {
        var input = message("A");
        var key = register(input);
        long before = time();
        assertInstanceOf(HandlerResult.Completed.class, chain(new ContentWindowRule(redis::connect)).process(input));
        long after = time();
        long score = scores(key).get("A");
        long ttl = db.pttl(key);
        assertTrue(before <= score && score <= after);
        assertTrue(ttl > 0 && ttl <= W);
        assertEquals(1, count("A"));
        System.out.printf("CH10 TIME before=%d score=%d after=%d ttl=%d%n", before, score, after, ttl);
    }
}
