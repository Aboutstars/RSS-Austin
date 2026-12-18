package com.rssaustin.push.consumer;

import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.*;
import com.rssaustin.push.mail.MailTransport;
import com.rssaustin.push.rule.*;
import com.rssaustin.push.rule.DeliveryStoreIT.Demo;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.*;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.exceptions.JedisConnectionException;
import java.time.Duration;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class DeliveryReplayIT {
    private TemporaryKafka kafka;
    private TemporaryRedis redis;
    private Jedis db;
    private final Set<String> keys = new HashSet<>();
    private int partition;

    @BeforeAll void start() throws Exception {
        redis = new TemporaryRedis();
        redis.start();
        db = redis.connect();
        kafka = new TemporaryKafka();
        kafka.start(1,24);
    }

    @AfterAll void stop() throws Exception {
        try (var r = redis; var observer = db; var k = kafka) {}
    }

    private PushMessage sample(String alias) {
        return new PushMessage(1,UUID.randomUUID().toString(),1001,alias+"@example.invalid",
                ChannelType.EMAIL,MessageType.REALTIME,"title","body",1);
    }

    private PushMessage change(PushMessage m,String field) {
        return new PushMessage(1,field.equals("new") ? UUID.randomUUID().toString() : m.messageId(),
                m.templateId(),m.receiver(),m.channel(),m.messageType(),
                field.equals("title") ? "changed" : m.subject(),field.equals("body") ? "changed" : m.body(),
                field.equals("time") ? 2 : 1);
    }

    private List<String> register(PushMessage m) throws Exception {
        var list = DeliveryStoreIT.keys(m,Demo.START);
        for (String key : list) if (keys.add(key)) redis.register(key);
        return list;
    }

    private GroupProbe group() throws Exception {
        return new GroupProbe(kafka,GroupProbe.RT,partition++);
    }

    private GroupProbe produce(PushMessage m) throws Exception {
        register(m);
        var g = group();
        g.writeRedacted(m.messageId(),PushMessageJsonCodec.encode(m));
        return g;
    }

    private void check(Demo demo,PushMessage m,String state,int count,int daily,boolean member) {
        var k = DeliveryStoreIT.keys(m,Demo.START);
        var status = demo.store.status(m.messageId());
        assertEquals(state,status.state().name());
        assertEquals(count,demo.mock.attempts(m.messageId()).size());
        assertEquals(daily == 0 ? null : Integer.toString(daily),db.get(k.get(1)));
        Double score = db.zscore(k.get(0),m.messageId());
        assertEquals(member,score != null);
        long size = db.zcard(k.get(0));
        assertTrue(size <= 1);
        System.out.printf("CH12 state=%s ttl=%d reason=%s calls=%d daily=%d window=%d score=%s%n",
                state,status.ttlMs(),status.reason(),count,daily,size,score);
    }

    // Pause the owning thread only after a real poll, before handing its record to the listener.
    private final class Run implements AutoCloseable {
        final CompletableFuture<Void> hit = new CompletableFuture<>();
        final CountDownLatch gate = new CountDownLatch(1);
        final CompletableFuture<Object> outcome = new CompletableFuture<>();
        final Thread thread;
        volatile long caught;
        Run(GroupProbe g,PushMessage m,Demo demo) {
            thread = new Thread(() -> {
                try {
                    var raw = new KafkaConsumer<byte[],byte[]>(PartitionConsumer.settings(kafka.address(),g.route)) {
                        @Override public void commitSync(Map<TopicPartition,OffsetAndMetadata> offsets, Duration timeout) {
                            if (demo.fault.equals("commit")) throw new IllegalStateException("commit");
                            super.commitSync(offsets,timeout);
                        }
                        @Override public ConsumerRecords<byte[],byte[]> poll(Duration duration) {
                            var records = super.poll(duration);
                            if (!records.isEmpty()) {
                                var record = records.iterator().next();
                                assertEquals(g.target,new TopicPartition(record.topic(),record.partition()));
                                assertEquals(0,record.offset());
                                assertTrue(m.messageId().equals(new String(record.key(),StandardCharsets.UTF_8)));
                                assertTrue(m.equals(PushMessageJsonCodec.decode(new String(record.value(),StandardCharsets.UTF_8))));
                                System.out.printf("CH12 poll group=%s tp=%s offset=0 matched=true%n",g.route.group(),g.target);
                                assertTrue(hit.complete(null));
                                try { assertTrue(gate.await(40,SECONDS)); }
                                catch (InterruptedException e) { throw new AssertionError(e); }
                            }
                            return records;
                        }
                    };
                    try (var session = new PartitionConsumer(raw,demo.factory.create(g.route))) {
                        long deadline = System.nanoTime()+SECONDS.toNanos(70);
                        while (System.nanoTime()<deadline) {
                            try {
                                var result = session.pollOnce();
                                if (result.isPresent()) {
                                    outcome.complete(result.get().result());
                                    return;
                                }
                            } catch (RuntimeException e) {
                                caught = System.nanoTime();
                                outcome.complete(e);
                                return;
                            }
                        }
                        fail("Poll deadline");
                    }
                } catch (Throwable error) {
                    hit.completeExceptionally(error);
                    outcome.completeExceptionally(error);
                }
            });
            thread.start();
        }
        Object result() throws Exception {
            hit.get(30,SECONDS);
            gate.countDown();
            return outcome.get(25,SECONDS);
        }
        public void close() throws Exception {
            gate.countDown();
            thread.join(15000);
            assertFalse(thread.isAlive());
        }
    }

    private void consume(GroupProbe g,PushMessage m,Demo demo,String expected,int offset) throws Exception {
        try (var run = new Run(g,m,demo)) {
            Object result = run.result();
            switch (expected) {
                case "completed" -> assertInstanceOf(HandlerResult.Completed.class,result);
                case "offline" -> assertInstanceOf(JedisConnectionException.class,result);
                case "LIMITED" -> assertEquals(new HandlerResult.Rejected(expected),result);
                case "FAILURE","TIMEOUT" -> assertEquals(expected.equals("FAILURE") ? "FAILED" : "UNKNOWN",
                        assertInstanceOf(MailTransport.DeliveryException.class,result).result().name());
                default -> assertEquals(expected,assertInstanceOf(IllegalStateException.class,result).getMessage());
            }
        }
        g.awaitEmpty();
        g.observe(expected,offset,false);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings={"reserved","accepted","commit","disconnect","reply"})
    void interrupted(String point) throws Exception {
        var m = sample(point);
        var group = produce(m);
        boolean completed = point.equals("commit") || point.equals("reply");
        int calls = point.equals("reserved") ? 0 : 1;
        String state = completed ? "COMPLETED" : "PROCESSING";
        try (var demo = new Demo(redis,"SUCCESS",null)) {
            demo.fault = point;
            try {
                consume(group,m,demo,point.equals("disconnect") ? "offline" : point,0);
            } finally { demo.fault = ""; }
            int writes = demo.finishes.get();
            assertEquals(point.equals("reserved") || point.equals("accepted") ? 0 : 1,writes);
            if (calls == 1) assertEquals(MailTransport.Result.MOCK_ACCEPTED,
                    demo.mock.attempts(m.messageId()).get(0).result());
            System.out.printf("CH12 point=%s finishAttempts=%d%n",point,writes);
            check(demo,m,state,calls,1,true);
            consume(group,m,demo,completed ? "completed" : "PROCESSING",completed ? 1 : 0);
            check(demo,m,state,calls,1,true);
            assertEquals(writes,demo.finishes.get());
        }
    }

    @Test void contention() throws Exception {
        var m = sample("race");
        register(m);
        var g = group();
        var other = new GroupProbe(kafka,GroupProbe.RT,g.target.partition());
        g.writeRedacted(m.messageId(),PushMessageJsonCodec.encode(m));
        other.expectSharedWrite();
        try (var first = new Demo(redis,"SLOW",null); var second = new Demo(redis,"SLOW",first.mock)) {
            assertSame(first.mock,second.mock);
            assertNotSame(first.factory,second.factory);
            for (var demo : List.of(first,second)) {
                var pools = (ConsumerPools) org.springframework.test.util.ReflectionTestUtils.getField(demo.factory,"pools");
                pools.executor(MessageType.REALTIME).prestartAllCoreThreads();
                assertEquals(DeliveryStore.State.ABSENT,demo.store.status(m.messageId()).state());
            }
            try (var a = new Run(g,m,first); var b = new Run(other,m,second)) {
                try {
                    a.hit.get(30,SECONDS);
                    b.hit.get(30,SECONDS);
                    g.observe("ready",0,false);
                    other.observe("ready",0,false);
                    a.gate.countDown();
                    assertTrue(first.mock.awaitEntry(10));
                    long start = first.mock.attempts(m.messageId()).get(0).start();
                    long deadline = start+SECONDS.toNanos(10);
                    assertEquals("PROCESSING",assertInstanceOf(IllegalStateException.class,b.result()).getMessage());
                    long left = g.observe("blocked",0,false,deadline);
                    long right = other.observe("blocked",0,false,deadline);
                    check(first,m,"PROCESSING",1,1,true);
                    assertNull(first.mock.attempts(m.messageId()).get(0).result());
                    long open = System.nanoTime();
                    assertTrue(start < b.caught && b.caught < left && left <= right && right <= open && open < deadline);
                    first.mock.release();
                    assertInstanceOf(HandlerResult.Completed.class,a.result());
                    System.out.printf("CH12 race enter=%d caught=%d admin=%d/%d open=%d end=%d%n",
                            start,b.caught,left,right,open,first.mock.attempts(m.messageId()).get(0).end());
                } finally { first.mock.release(); }
            }
            g.observe("first",1,false);
            other.observe("second",0,false);
            consume(other,m,second,"completed",1);
            g.observe("final",1,false);
            check(first,m,"COMPLETED",1,1,true);
            var score = db.zscore(register(m).get(0),m.messageId());
            for (String field : List.of("title","body","time")) {
                var changed = change(m,field);
                boolean conflict = !field.equals("time");
                System.out.println("CH12 change="+field);
                consume(produce(changed),changed,first,conflict ? "CONFLICT" : "completed",conflict ? 0 : 1);
                if (conflict) assertFalse(db.exists(register(changed).get(0)));
                check(first,m,"COMPLETED",1,1,true);
                assertEquals(score,db.zscore(register(m).get(0),m.messageId()));
            }
        }
    }

    @Test void acrossWindow() throws Exception {
        try (var demo = new Demo(redis,"SUCCESS",null)) {
            var m = sample("window");
            consume(produce(m),m,demo,"completed",1);
            demo.now.addAndGet(300000);
            var next = change(m,"new");
            consume(produce(next),next,demo,"completed",1);
            check(demo,next,"COMPLETED",1,2,true);
            check(demo,m,"COMPLETED",1,2,false);
            consume(produce(m),m,demo,"completed",1);
            check(demo,next,"COMPLETED",1,2,true);
            check(demo,m,"COMPLETED",1,2,false);
        }
    }

    @Test void unavailable() throws Exception {
        try (var demo = new Demo(redis,"SUCCESS",null)) {
            var m = sample("outage");
            demo.fault = "offline";
            try { consume(produce(m),m,demo,"offline",0); }
            finally { demo.fault = ""; }
            check(demo,m,"ABSENT",0,0,false);
        }
    }

    @Test void blocked() throws Exception {
        for (String mode : List.of("FAILURE","TIMEOUT")) {
            try (var demo = new Demo(redis,mode,null)) {
                var m = sample(mode);
                var g = produce(m);
                String state = mode.equals("FAILURE") ? "FAILED" : "UNKNOWN";
                consume(g,m,demo,mode,0);
                check(demo,m,state,1,1,true);
                consume(g,m,demo,state,0);
                check(demo,m,state,1,1,true);
            }
        }
    }

    @Test void rejectedAndOrphan() throws Exception {
        try (var demo = new Demo(redis,"SUCCESS",null)) {
            var m = sample("reject");
            String key = register(m).get(0);
            for (int i=0;i<3;i++) db.zadd(key,Demo.START,"member"+i);
            consume(produce(m),m,demo,"LIMITED",1);
            assertEquals(3,db.zcard(key));
            assertEquals("LIMITED",demo.store.status(m.messageId()).reason());
            db.del(key);
            consume(produce(m),m,demo,"LIMITED",1);
            check(demo,m,"REJECTED",0,0,false);
            var orphan = sample("orphan");
            db.zadd(register(orphan).get(0),Demo.START,orphan.messageId());
            consume(produce(orphan),orphan,demo,"ORPHAN_DUPLICATE",0);
            check(demo,orphan,"ABSENT",0,0,true);
        }
    }
}
