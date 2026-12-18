package com.rssaustin.push.consumer;

import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.parallel.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static com.rssaustin.push.consumer.GroupProbe.*;
import static com.rssaustin.push.consumer.TemporaryKafka.remaining;
import static java.util.concurrent.TimeUnit.*;
import static org.junit.jupiter.api.Assertions.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@Execution(ExecutionMode.SAME_THREAD)
class ConsumerPoolsIT {
    private TemporaryKafka cluster;

    @BeforeAll void start() throws Exception {
        cluster = new TemporaryKafka();
        cluster.start(2);
    }

    @AfterAll void close() throws Exception {
        if (cluster != null) cluster.close();
    }

    private String json(GroupProbe group, String id) {
        return PushMessageJsonCodec.encode(new PushMessage(1,id,1001,"demo@example.invalid",ChannelType.EMAIL,
                group.route.type(),"RSS test","Line one\nLine two",System.currentTimeMillis()));
    }

    private static HandlerChain passing(MessageDispatcher dispatcher) {
        return new HandlerChain(c -> HandlerNode.Continue.INSTANCE,c -> HandlerNode.Continue.INSTANCE,dispatcher);
    }

    private static void await(CountDownLatch latch, long deadline) {
        try {
            assertTrue(latch.await(remaining(deadline,90),NANOSECONDS),"Gate expired");
        } catch (InterruptedException interrupted) {
            throw new AssertionError(interrupted);
        }
    }

    private static Thread warm(ConsumerPools pools, MessageType type) throws Exception {
        var worker = pools.executor(type).submit(Thread::currentThread).get(5,SECONDS);
        assertTrue(worker.getName().startsWith(type == MessageType.REALTIME ? "rss-rt-" : "rss-sum-"));
        return worker;
    }

    private static final class Events {
        final List<String> names = new ArrayList<>();
        synchronized long add(String event) {
            long at = System.nanoTime();
            names.add(event);
            System.out.printf("CH08 event %d %d %s %s%n",names.size(),at,Thread.currentThread().getName(),event);
            return at;
        }
    }

    @Test void slowSummary() throws Exception {
        var summary = new GroupProbe(cluster,SUM,0);
        var realtime = new GroupProbe(cluster,RT,0);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var exited = new CountDownLatch(1);
        var deadline = new AtomicLong();
        var events = new Events();
        try (var pools = new ConsumerPools(Duration.ofSeconds(90));
             var producer = realtime.producer()) {
            var sumWorker = warm(pools,MessageType.SUMMARY);
            var rtWorker = warm(pools,MessageType.REALTIME);
            assertNotSame(rtWorker,sumWorker);
            assertFalse(producer.partitionsFor(RT).isEmpty());
            assertFalse(producer.partitionsFor(SUM).isEmpty());
            var slow = passing(message -> {
                assertSame(sumWorker,Thread.currentThread());
                assertEquals("slow",message.messageId());
                deadline.set(events.add("slow-enter") + SECONDS.toNanos(85));
                entered.countDown();
                try {
                    await(release,deadline.get());
                    events.add("slow-done");
                } finally {
                    exited.countDown();
                }
            });
            var fast = passing(message -> {
                assertSame(rtWorker,Thread.currentThread());
                assertEquals("fast",message.messageId());
                events.add("fast-done");
            });
            try (var sum = new ListenerRun(summary,slow,release,pools);
                 var rt = new ListenerRun(realtime,fast,new CountDownLatch(0),pools)) {
                try {
                    assertSame(sum.pools,rt.pools);
                    assertNotSame(sum.thread,sumWorker);
                    assertNotSame(rt.thread,rtWorker);
                    sum.check(summary);
                    rt.check(realtime);
                    sum.nextPoll.get(15,SECONDS);
                    rt.nextPoll.get(15,SECONDS);
                    System.out.printf("CH08 listeners %s %s%n",sum.thread.getName(),rt.thread.getName());
                    summary.writeOnce(producer,0,"slow",json(summary,"slow"),Long.MAX_VALUE);
                    assertTrue(entered.await(15,SECONDS));
                    long limit = deadline.get();
                    events.add("fast-write");
                    realtime.writeOnce(producer,0,"fast",json(realtime,"fast"),limit);
                    var result = rt.results.poll(remaining(limit,85),NANOSECONDS);
                    assertNotNull(result);
                    assertInstanceOf(HandlerResult.Completed.class,result.result());
                    long rtRead = realtime.observe("fastCommitted",1,false,limit);
                    long sumRead = summary.observe("slowPending",0,false,limit);
                    events.add("verified");
                    assertEquals(1,release.getCount());
                    assertEquals(1,exited.getCount());
                    assertTrue(sum.results.isEmpty());
                    assertFalse(sum.outcome.isDone());
                    long opened = events.add("release");
                    assertTrue(rtRead < opened && sumRead < opened && opened < limit);
                    release.countDown();
                    System.out.printf("CH08 admin rt=%d sum=%d deadline=%d%n",rtRead,sumRead,limit);
                    assertInstanceOf(HandlerResult.Completed.class,sum.result().result());
                    assertEquals(0,exited.getCount());
                    summary.observe("slowCommitted",1,false);
                    assertEquals(List.of("slow-enter","fast-write","fast-done","verified","release","slow-done"),events.names);
                } finally {
                    release.countDown();
                }
            }
        }
    }

    @Test void consecutiveOffsets() throws Exception {
        var group = new GroupProbe(cluster,RT,1);
        group.writePair(json(group,"first"),json(group,"second"));
        var first = new CountDownLatch(1);
        var second = new CountDownLatch(1);
        var gate1 = new CountDownLatch(1);
        var gate2 = new CountDownLatch(1);
        var events = new Events();
        try (var pools = new ConsumerPools()) {
            var worker = warm(pools,MessageType.REALTIME);
            var chain = passing(message -> {
                assertSame(worker,Thread.currentThread());
                boolean initial = message.messageId().equals("first");
                events.add(message.messageId()+"-enter");
                (initial ? first : second).countDown();
                await(initial ? gate1 : gate2,System.nanoTime()+SECONDS.toNanos(16));
                events.add(message.messageId()+"-done");
            });
            try (var run = new ListenerRun(group,chain,gate1,pools)) {
                try {
                    run.check(group);
                    assertTrue(first.await(15,SECONDS));
                    group.observe("firstBlocked",0,false);
                    assertEquals(0,run.hits.remove().offset());
                    assertTrue(run.hits.isEmpty());
                    gate1.countDown();
                    assertTrue(second.await(15,SECONDS));
                    assertEquals("first",run.result().id());
                    assertEquals(1,run.hits.remove().offset());
                    group.observe("secondBlocked",1,false);
                    gate2.countDown();
                    assertEquals("second",run.result().id());
                    group.observe("pairDone",2,false);
                    assertEquals(List.of("first-enter","first-done","second-enter","second-done"),events.names);
                } finally {
                    gate1.countDown();
                    gate2.countDown();
                }
            }
        }
    }

    @Test void saturatedPool() throws Exception {
        var group = new GroupProbe(cluster,SUM,1);
        group.write(1,"saturated",json(group,"saturated"));
        var release = new CountDownLatch(1);
        var busy = new CountDownLatch(1);
        var entries = new AtomicInteger();
        var attempts = new AtomicInteger();
        var chain = new HandlerChain(c -> {
            entries.incrementAndGet();
            return HandlerNode.Continue.INSTANCE;
        },c -> HandlerNode.Continue.INSTANCE,m -> attempts.incrementAndGet());
        try (var pools = new ConsumerPools()) {
            var pool = pools.executor(MessageType.SUMMARY);
            var occupant = pool.submit(() -> {
                busy.countDown();
                await(release,System.nanoTime()+SECONDS.toNanos(65));
            });
            try {
                assertTrue(busy.await(5,SECONDS));
                var queued = pool.submit(Thread::currentThread);
                assertEquals(1,pool.getQueue().size());
                try (var run = new ListenerRun(group,chain,new CountDownLatch(0),pools)) {
                    run.check(group);
                    assertInstanceOf(RejectedExecutionException.class,run.outcome.get(15,SECONDS));
                    assertTrue(run.results.isEmpty());
                    assertEquals(0,run.hits.remove().offset());
                }
                assertEquals(0,entries.get());
                assertEquals(0,attempts.get());
                group.awaitEmpty();
                group.observe("poolRejected",0,false);
                release.countDown();
                queued.get(5,SECONDS);
                occupant.get(5,SECONDS);
            } finally {
                release.countDown();
            }
        }
    }

    @Test void businessRejection() throws Exception {
        var group = new GroupProbe(cluster,RT,2);
        group.write(2,"limited",json(group,"limited"));
        var entries = new AtomicInteger();
        var attempts = new AtomicInteger();
        var chain = new HandlerChain(c -> {
            entries.incrementAndGet();
            return HandlerNode.Continue.INSTANCE;
        }, c -> new HandlerNode.Reject("limit"), m -> attempts.incrementAndGet());
        try (var pools = new ConsumerPools();
             var run = new ListenerRun(group,chain,new CountDownLatch(0),pools)) {
            run.check(group);
            assertEquals(new HandlerResult.Rejected("limit"),run.result().result());
            assertEquals(1,entries.get());
            assertEquals(0,attempts.get());
            group.observe("businessRejected",1,false);
        }
    }

    @Test void lateExit() throws Exception {
        var group = new GroupProbe(cluster,RT,3);
        group.write(3,"late",json(group,"late"));
        var entered = new CountDownLatch(1);
        var interrupted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var exited = new CountDownLatch(1);
        var events = new Events();
        var enterAt = new AtomicLong();
        var attempts = new AtomicInteger();
        var entries = new AtomicInteger();
        try (var pools = new ConsumerPools(Duration.ofSeconds(2))) {
            var worker = warm(pools,MessageType.REALTIME);
            var chain = new HandlerChain(c -> {
                entries.incrementAndGet();
                return HandlerNode.Continue.INSTANCE;
            }, c -> HandlerNode.Continue.INSTANCE, m -> {
                assertSame(worker,Thread.currentThread());
                attempts.incrementAndGet();
                enterAt.set(events.add("entered"));
                entered.countDown();
                long limit = System.nanoTime()+SECONDS.toNanos(60);
                try {
                    // Simulate downstream work that cannot be stopped by interrupt.
                    try {
                        release.await(remaining(limit,60),NANOSECONDS);
                        fail("No interrupt before release");
                    } catch (InterruptedException expected) {
                        events.add("interruptSeen");
                        interrupted.countDown();
                    }
                    await(release,limit);
                    events.add("late-return");
                } finally {
                    events.add("exited");
                    exited.countDown();
                }
            });
            try {
                try (var run = new ListenerRun(group,chain,new CountDownLatch(0),pools)) {
                    run.check(group);
                    assertTrue(entered.await(15,SECONDS));
                    long readAt = group.observe("beforeTimeout",0,false,Long.MAX_VALUE);
                    assertFalse(run.outcome.isDone());
                    var failure = assertInstanceOf(ConsumerPools.WaitFailure.class,run.outcome.get(15,SECONDS));
                    assertInstanceOf(TimeoutException.class,failure.getCause());
                    assertTrue(failure.cancelled);
                    assertTrue(enterAt.get() < readAt && readAt < failure.observedAt);
                    System.out.printf("CH08 timeout enter=%d read=%d timeout=%d cancelled=%s%n",
                            enterAt.get(),readAt,failure.observedAt,failure.cancelled);
                    assertTrue(run.results.isEmpty());
                    assertTrue(interrupted.await(5,SECONDS));
                }
                group.awaitEmpty();
                group.observe("closedStillWorking",0,false);
                assertEquals(1,exited.getCount());
                events.add("allow-late-return");
                release.countDown();
                assertTrue(exited.await(5,SECONDS));
                assertSame(worker,pools.executor(MessageType.REALTIME).submit(Thread::currentThread).get(5,SECONDS));
                events.add("sentinel");
                assertEquals(List.of("entered","interruptSeen","allow-late-return","late-return","exited","sentinel"),
                        events.names);
                assertEquals(1,entries.get());
                assertEquals(1,attempts.get());
                group.observe("afterLateExit",0,false);
            } finally {
                release.countDown();
            }
        }
    }
}
