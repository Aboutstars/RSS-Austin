package com.rssaustin.push.rule;

import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.*;
import com.rssaustin.push.mail.*;
import org.junit.jupiter.api.*;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisDataException;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DailyWindowIT {
    private static final int W = 300000;
    private static final long MID = Instant.parse("2025-12-31T16:00:00Z").toEpochMilli();
    private final Set<String> registered = new HashSet<>();
    private TemporaryRedis redis;
    private Jedis db;
    private AnnotationConfigApplicationContext context;
    private LocalMockTransport mock;
    private String address;
    private long now;

    @BeforeAll void start() throws Exception {
        redis = new TemporaryRedis();
        redis.start();
        db = redis.observer;
    }

    @AfterAll void stop() throws Exception { if (redis != null) redis.close(); }

    @BeforeEach void setup(TestInfo info) {
        now = MID - 60000;
        String name = info.getTestMethod().orElseThrow().getName();
        address = name + "@example.invalid";
        String mode = switch (name) {
            case "failed" -> "FAILURE";
            case "unknown" -> "TIMEOUT";
            default -> "SUCCESS";
        };
        context = new AnnotationConfigApplicationContext();
        context.getEnvironment().setActiveProfiles("local-demo");
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("demo",
                Map.of("rss.push.mail.mock.enabled","true","rss.push.mail.mock.mode",mode)));
        context.register(LocalMailConfiguration.class);
        context.refresh();
        mock = context.getBean(LocalMockTransport.class);
    }

    @AfterEach void close() { context.close(); }

    private PushMessage input(String id) {
        boolean summary = id.startsWith("B");
        return new PushMessage(1,id,summary ? 2 : 1,address,ChannelType.EMAIL,
                summary ? MessageType.SUMMARY : MessageType.REALTIME,id.substring(0,1),"body",1);
    }

    private String day() { return BusinessDay.of(address,now).key(); }
    private String window(String id) { return ContentKey.of(input(id)); }
    private void register(String id) throws Exception {
        for (String key : List.of(day(),window(id))) if (registered.add(key)) redis.register(key);
    }

    private HandlerChain chain(ContentWindowRule rule) {
        return new HandlerChain(c -> HandlerNode.Continue.INSTANCE,rule,context.getBean(ChannelRouter.class));
    }

    private HandlerChain logical(int d) {
        return chain(new ContentWindowRule(new RedisContentWindow(redis::connect,W,1,d,() -> now)));
    }

    private int calls(String id) { return mock.attempts(id).size(); }
    private long time() {
        var t = db.time();
        return Long.parseLong(t.get(0))*1000 + Long.parseLong(t.get(1))/1000;
    }

    private record Range(long low,long high) {
        boolean overlaps(Range other) { return low <= other.high && high >= other.low; }
    }

    private Range expiry(String key) {
        long before = time();
        long ttl = db.pttl(key);
        long after = time();
        if (ttl == -2) {
            assertFalse(db.exists(key));
            return null;
        }
        assertTrue(ttl > 0);
        return new Range(before+ttl-1,after+ttl+1);
    }

    private String state(String id) {
        var scores = new TreeMap<String,Long>();
        for (var t : db.zrangeWithScores(window(id),0,-1)) scores.put(t.getElement(),(long)t.getScore());
        assertEquals(scores.size(),db.zcard(window(id)));
        return scores + "/" + db.get(day());
    }

    private void allow(String id,int limit,int expected) throws Exception {
        register(id);
        String prior = state(id);
        long start = time();
        assertInstanceOf(HandlerResult.Completed.class,logical(limit).process(input(id)));
        long end = time();
        long left = BusinessDay.of(address,now).end()-now;
        Range actual = expiry(day());
        assertTrue(actual.overlaps(new Range(start+left-1,end+left+1)));
        assertEquals("{"+id+"="+now+"}/"+expected,state(id));
        assertEquals(1,calls(id));
        System.out.printf("CH11 allow %s %s -> %s left=%d range=%s actual=%s ttl=%d/%d%n",
                id,prior,state(id),left,new Range(start+left-1,end+left+1),actual,db.pttl(window(id)),db.pttl(day()));
    }

    private void unchanged(String key,Range prior,long refresh) {
        Range after = expiry(key);
        System.out.printf("CH11 expiry %s -> %s refreshLower=%d%n",prior,after,refresh);
        if (prior == null) assertNull(after);
        else assertTrue(prior.overlaps(after) && after.high < refresh);
    }

    private void deny(String id,int limit,String reason) throws Exception {
        register(id);
        String prior = state(id);
        int count = calls(id);
        Range content = expiry(window(id)), daily = expiry(day());
        Thread.sleep(100);
        long start = time();
        assertEquals(new HandlerResult.Rejected(reason),logical(limit).process(input(id)));
        assertEquals(count,calls(id));
        assertEquals(prior,state(id));
        System.out.printf("CH11 deny %s %s %s -> %s calls=%d ttl=%d/%d%n",
                id,reason,prior,state(id),count,db.pttl(window(id)),db.pttl(day()));
        unchanged(window(id),content,start+W-1);
        unchanged(day(),daily,start+BusinessDay.of(address,now).end()-now-1);
    }

    @Test void midnight() throws Exception {
        allow("A1",1,1);
        String old = day();
        now = MID + 60000;
        assertEquals("1",db.get(old));
        assertEquals("{A1="+(MID-60000)+"}/null",state("A2"));
        deny("A2",1,"LIMITED");
        allow("B1",1,1);
        deny("C1",1,"DAILY_LIMITED");
        deny("B2",1,"LIMITED");
        deny("B1",1,"DUPLICATE");
        assertEquals("1",db.get(old));
        assertEquals("{A1="+(MID-60000)+"}/1",state("A1"));
        System.out.println("CH11 midnight old=1 new=1 A1/A2/B1/C1/B2=1/0/1/0/0");
    }

    @Test void absoluteExpiry() throws Exception {
        now = time();
        register("A1");
        long before = time();
        assertInstanceOf(HandlerResult.Completed.class,
                chain(new ContentWindowRule(redis::connect,W,1,1)).process(input("A1")));
        long after = time();
        long score = db.zscore(window("A1"),"A1").longValue();
        assertTrue(before <= score && score <= after);
        var zone = ZoneId.of("Asia/Shanghai");
        long end = Instant.ofEpochMilli(score).atZone(zone).toLocalDate().plusDays(1)
                .atStartOfDay(zone).toInstant().toEpochMilli();
        Range actual = expiry(day());
        assertTrue(actual.low <= end && end <= actual.high);
        assertEquals("1",db.get(day()));
        System.out.printf("CH11 TIME %d <= %d <= %d midnight=%d actual=%s%n",before,score,after,end,actual);
    }

    @Test void lowered() throws Exception {
        allow("A1",3,1);
        allow("B1",3,2);
        deny("C1",1,"DAILY_LIMITED");
    }

    @Test void failed() throws Exception { failure(MailTransport.Result.FAILED); }
    @Test void unknown() throws Exception { failure(MailTransport.Result.UNKNOWN); }

    private void failure(MailTransport.Result expected) throws Exception {
        register("A1");
        var chain = logical(1);
        var error = assertThrows(MailTransport.DeliveryException.class,() -> chain.process(input("A1")));
        assertEquals(expected,error.result());
        assertEquals(expected,mock.attempts("A1").get(0).result());
        assertEquals("{A1="+now+"}/1",state("A1"));
        assertEquals(1,calls("A1"));
        System.out.println("CH11 transport="+expected);
        deny("A1",1,"DUPLICATE");
    }

    @Test void competition() throws Exception {
        allow("A1",3,1);
        allow("B1",3,2);
        var ids = List.of("C1","D1","E1","F1");
        for (var id : ids) register(id);
        var clients = ConcurrentHashMap.<Long>newKeySet();
        var ready = new CountDownLatch(ids.size());
        var go = new CountDownLatch(1);
        var workers = Executors.newFixedThreadPool(ids.size());
        var tasks = new TreeMap<String,Future<HandlerResult>>();
        try {
            for (var id : ids) tasks.put(id, workers.submit(() -> {
                try (var client = redis.connect()) {
                    assertTrue(clients.add(client.clientId()));
                    var rule = new RedisContentWindow(() -> client,W,1,3,() -> now);
                    var chain = chain(new ContentWindowRule(rule));
                    ready.countDown();
                    assertTrue(go.await(20,TimeUnit.SECONDS));
                    return chain.process(input(id));
                }
            }));
            assertTrue(ready.await(20,TimeUnit.SECONDS));
            assertEquals("2",db.get(day()));
            go.countDown();
            var winners = new TreeSet<String>();
            var windows = new TreeSet<String>();
            var sent = new TreeSet<String>();
            for (var id : ids) {
                var result = tasks.get(id).get(15,TimeUnit.SECONDS);
                if (result instanceof HandlerResult.Completed) winners.add(id);
                else assertEquals(new HandlerResult.Rejected("DAILY_LIMITED"),result);
            }
            for (var id : ids) {
                if (db.exists(window(id))) {
                    windows.add(id);
                    assertEquals("{"+id+"="+now+"}/3",state(id));
                }
                if (calls(id) > 0) {
                    assertEquals(1,calls(id));
                    sent.add(id);
                }
            }
            assertEquals(1,winners.size());
            assertEquals(winners,windows);
            assertEquals(winners,sent);
            for (var id : List.of("A1","B1")) assertEquals("{"+id+"="+now+"}/3",state(id));
            System.out.printf("CH11 race clients=%s now=%d day=2->3 winners=%s windows=%s sent=%s%n",
                    clients,now,winners,windows,sent);
        } finally {
            go.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(10,TimeUnit.SECONDS));
        }
    }

    @Test void validation() throws Exception {
        register("A1");
        String key = window("A1");
        db.zadd(key,1,"old");
        db.pexpire(key,W);
        db.psetex(day(),W,"1");
        var candidate = BusinessDay.of(address,now);
        var keys = List.of(key,day());
        Range windowEnd = expiry(key), dayEnd = expiry(day());
        var args = new ArrayList<>(List.of("300000","1","new","3",Long.toString(candidate.start()),
                Long.toString(candidate.end()),Long.toString(now)));
        for (long t : new long[]{candidate.start()-1,candidate.end(),candidate.end()+1}) {
            args.set(6,Long.toString(t));
            var error = assertThrows(JedisDataException.class,() -> db.eval(RedisContentWindow.SCRIPT,keys,args));
            assertTrue(error.getMessage().contains("business day mismatch"));
            assertEquals("{old=1}/1",state("A1"));
            var w = expiry(key);
            var d = expiry(day());
            assertTrue(windowEnd.overlaps(w) && dayEnd.overlaps(d));
            System.out.printf("CH11 mismatch now=%d day=[%d,%d) old:1/1 window=%s/%s daily=%s/%s%n",
                    t,candidate.start(),candidate.end(),windowEnd,w,dayEnd,d);
        }
        args.set(6,Long.toString(now));
        assertThrows(JedisDataException.class,() -> db.eval(RedisContentWindow.SCRIPT,List.of(key,key),args));
        args.set(3,"0");
        assertThrows(JedisDataException.class,() -> db.eval(RedisContentWindow.SCRIPT,keys,args));
        assertEquals("{old=1}/1",state("A1"));
        var chain = logical(3);
        for (String bad : List.of("01","-1","2147483648","1.5")) {
            db.set(day(),bad);
            assertThrows(JedisDataException.class,() -> chain.process(input("A1")));
            assertEquals("{old=1}/"+bad,state("A1"));
        }
        db.del(day());
        db.lpush(day(),"wrong");
        assertThrows(JedisDataException.class,() -> chain.process(input("A1")));
        assertEquals("wrong",db.lindex(day(),0));
        db.set(day(),"1");
        db.zadd(key,now+1,"future");
        assertThrows(JedisDataException.class,() -> chain.process(input("A1")));
        assertEquals("{future="+(now+1)+", old=1}/1",state("A1"));
        db.set(key,"wrong");
        assertThrows(JedisDataException.class,() -> chain.process(input("A1")));
        assertEquals("wrong",db.get(key));
        assertEquals("1",db.get(day()));
        assertEquals(0,calls("A1"));
    }

    @Test void windowDenied() throws Exception {
        allow("A1",3,1);
        deny("A2",3,"LIMITED");
    }

    @Test void dayDenied() throws Exception {
        allow("A1",1,1);
        String first = state("A1");
        deny("B1",1,"DAILY_LIMITED");
        assertEquals(first,state("A1"));
        address = "other@example.invalid";
        allow("B2",1,1);
    }
}
