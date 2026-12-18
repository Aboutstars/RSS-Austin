package com.rssaustin.push.consumer;

import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.*;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.parallel.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static com.rssaustin.push.consumer.GroupProbe.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
@Execution(ExecutionMode.SAME_THREAD)
class KafkaConsumptionIT {
    private TemporaryKafka cluster;

    @BeforeAll void start() throws Exception {
        Properties names = new Properties();
        try (var in = getClass().getResourceAsStream("/application-local-kafka.properties")) {
            names.load(in);
        }
        assertEquals(RT,names.getProperty("rss.kafka.realtime"));
        assertEquals(SUM,names.getProperty("rss.kafka.summary"));
        cluster = new TemporaryKafka();
        cluster.start();
    }

    @AfterAll void shutdown() throws Exception {
        if (cluster != null) cluster.close();
    }

    private PushMessage sample(String id, MessageType type) {
        return new PushMessage(1,id,1001,"demo@example.invalid",ChannelType.EMAIL,type,"RSS test",
                "Line one\nLine two",type == MessageType.REALTIME ? 1797326408994L : 1797326412208L);
    }

    private static class Steps {
        final AtomicInteger entries = new AtomicInteger();
        final AtomicInteger attempts = new AtomicInteger();
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final List<PushMessage> messages = new CopyOnWriteArrayList<>();
        volatile Thread worker;
        RuntimeException failure;
        String rejectId;

        ListenerRun run(GroupProbe group) {
            return run(group,null);
        }

        ListenerRun run(GroupProbe group, ConsumerPools pools) {
            var chain = new HandlerChain(context -> {
                entries.incrementAndGet();
                return HandlerNode.Continue.INSTANCE;
            },context -> context.message().messageId().equals(rejectId)
                    ? new HandlerNode.Reject("limit") : HandlerNode.Continue.INSTANCE,
                    message -> {
                        worker = Thread.currentThread();
                        attempts.incrementAndGet();
                        messages.add(message);
                        entered.countDown();
                        try {
                            assertTrue(release.await(30,TimeUnit.SECONDS));
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new AssertionError(interrupted);
                        }
                        if (failure != null) throw failure;
                    });
            return new ListenerRun(group,chain,release,pools);
        }

        void checkWorker(ListenerRun run, Thread expected) {
            assertSame(expected, worker);
            assertNotSame(run.thread, worker);
            System.out.println("CH08 regression " + run.thread.getName() + " worker=" + worker.getName());
        }

        void counts(int expectedEntries, int expectedAttempts) {
            assertEquals(expectedEntries,entries.get());
            assertEquals(expectedAttempts,attempts.get());
            System.out.printf("CH07 calls=%d/%d%n",entries.get(),attempts.get());
        }
    }

    private void hit(ListenerRun run, RecordMetadata written, String key, String value) {
        var record = run.hits.remove();
        assertEquals(written.topic(),record.topic());
        assertEquals(written.partition(),record.partition());
        assertEquals(written.offset(),record.offset());
        assertEquals(key,new String(record.key(),UTF_8));
        assertEquals(value,new String(record.value(),UTF_8));
        assertTrue(run.hits.isEmpty());
        String id = value.equals("[]") ? "invalid" : PushMessageJsonCodec.decode(value).messageId();
        System.out.printf("CH07 poll %s-%d@%d key=%s id=%s%n",record.topic(),record.partition(),record.offset(),key,id);
    }

    @Test @Order(1) void mappingBothRoutes() throws Exception {
        for (var topic : List.of(RT,SUM)) {
            var group = new GroupProbe(cluster,topic,0);
            String id = (topic.equals(RT) ? "rt" : "sum") + "-01-8184f23f-bdfc-4cb3-8da6-f8bc84cc9cc4";
            var message = sample(id,group.route.type());
            var json = PushMessageJsonCodec.encode(message);
            var written = group.write(0,id,json);
            var steps = new Steps();
            steps.release.countDown();
            try (var run = steps.run(group)) {
                run.check(group);
                assertInstanceOf(HandlerResult.Completed.class,run.result().result());
                hit(run,written,id,json);
                assertEquals(List.of(message),steps.messages);
            }
            steps.counts(1,1);
            group.observe("mapped",1,false);
        }
    }

    @Test @Order(2) void mappingInvalid() throws Exception {
        for (int p : List.of(4,5,6)) {
            var group = new GroupProbe(cluster,RT,p);
            String id = "invalid-" + p;
            String key = p == 4 ? "wrong" : id;
            String value = p == 5 ? "[]" : PushMessageJsonCodec.encode(
                    sample(id,p == 6 ? MessageType.SUMMARY : MessageType.REALTIME));
            var written = group.write(p,key,value);
            var steps = new Steps();
            try (var run = steps.run(group)) {
                run.check(group);
                assertInstanceOf(IllegalArgumentException.class,run.outcome.get(15,TimeUnit.SECONDS));
                hit(run,written,key,value);
            }
            group.awaitEmpty();
            steps.counts(0,0);
            group.observe("invalid",0,false);
        }
    }

    @Test @Order(3) void offsetBlocked() throws Exception {
        try (var pools = new ConsumerPools()) {
            var worker = pools.executor(MessageType.REALTIME).submit(Thread::currentThread).get(5,TimeUnit.SECONDS);
            var group = new GroupProbe(cluster,RT,1);
            var json = PushMessageJsonCodec.encode(sample("block",MessageType.REALTIME));
            var written = group.write(1,"block",json);
            var steps = new Steps();
            try (var run = steps.run(group,pools)) {
                run.check(group);
                assertTrue(steps.entered.await(15,TimeUnit.SECONDS));
                steps.checkWorker(run,worker);
                hit(run,written,"block",json);
                group.observe("blocked",0,false);
                steps.release.countDown();
                assertInstanceOf(HandlerResult.Completed.class,run.result().result());
                group.observe("completed",1,false);
            }
            steps.counts(1,1);
        }
    }

    @Test @Order(4) void offsetRejected() throws Exception {
        var group = new GroupProbe(cluster,RT,2);
        var json = PushMessageJsonCodec.encode(sample("reject",MessageType.REALTIME));
        var written = group.write(2,"reject",json);
        var steps = new Steps();
        steps.rejectId = "reject";
        steps.release.countDown();
        try (var run = steps.run(group)) {
            run.check(group);
            assertEquals(new HandlerResult.Rejected("limit"),run.result().result());
            hit(run,written,"reject",json);
            group.observe("rejected",1,false);
        }
        group.awaitEmpty();
        group.observe("rejectedStopped",1,false);
        steps.counts(1,0);
        try (var run = steps.run(group)) {
            run.check(group);
            var snapshot = run.nextPoll.get(15,TimeUnit.SECONDS);
            assertTrue(snapshot.assignment().contains(group.target));
            assertEquals(1,snapshot.position());
            System.out.println("CH07 restart poll " + snapshot);
            group.observe("rejectedRestart",1,false);
            var probe = PushMessageJsonCodec.encode(sample("probe",MessageType.REALTIME));
            var metadata = group.write(0,"probe",probe);
            var result = run.result();
            assertEquals("probe",result.id());
            assertInstanceOf(HandlerResult.Completed.class,result.result());
            hit(run,metadata,"probe",probe);
            group.observe("probe",1,true);
        }
        group.awaitEmpty();
        steps.counts(2,1);
        assertEquals("probe",steps.messages.get(0).messageId());
    }

    @Test @Order(5) void replaySameRecord() throws Exception {
        try (var pools = new ConsumerPools()) {
            var worker = pools.executor(MessageType.REALTIME).submit(Thread::currentThread).get(5,TimeUnit.SECONDS);
            var group = new GroupProbe(cluster,RT,3);
            var id = "replay-01";
            var message = sample(id,MessageType.REALTIME);
            var json = PushMessageJsonCodec.encode(message);
            group.observe("beforeWrite",0,false);
            var written = group.write(3,id,json);
            group.observe("beforeStart",0,false);

            var failed = new Steps();
            failed.failure = new IllegalStateException("deliberate dispatch failure");
            try (var run = failed.run(group,pools)) {
                run.check(group);
                assertTrue(failed.entered.await(15,TimeUnit.SECONDS));
                failed.checkWorker(run,worker);
                hit(run,written,id,json);
                failed.counts(1,1);
                group.observe("beforeFailure",0,false);
                failed.release.countDown();
                assertSame(failed.failure,run.outcome.get(15,TimeUnit.SECONDS));
                assertTrue(run.hits.isEmpty());
                assertTrue(run.results.isEmpty());
            }
            group.awaitEmpty();
            failed.counts(1,1);
            group.observe("failedAndClosed",0,false);

            var recovered = new Steps();
            try (var run = recovered.run(group,pools)) {
                run.check(group);
                assertTrue(recovered.entered.await(15,TimeUnit.SECONDS));
                recovered.checkWorker(run,worker);
                hit(run,written,id,json);
                recovered.counts(1,1);
                assertEquals(List.of(message),failed.messages);
                assertEquals(failed.messages,recovered.messages);
                group.observe("replayBlocked",0,false);
                recovered.release.countDown();
                var result = run.result();
                assertEquals(written.offset(),result.offset());
                assertEquals(group.target,result.partition());
                assertEquals(id,result.id());
                assertInstanceOf(HandlerResult.Completed.class,result.result());
            }
            group.awaitEmpty();
            recovered.counts(1,1);
            group.observe("replayComplete",1,false);
        }
    }
}
