package com.rssaustin.push.consumer;

import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.push.handler.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ConsumerPoolsTests {
    static void await(CountDownLatch signal) {
        try {
            assertTrue(signal.await(8, SECONDS));
        } catch (InterruptedException interrupted) {
            throw new AssertionError(interrupted);
        }
    }

    @ParameterizedTest @EnumSource(MessageType.class)
    void boundedAndIndependent(MessageType type) throws Exception {
        var pools = new ConsumerPools();
        var pool = pools.executor(type);
        var other = pools.executor(type == MessageType.REALTIME ? MessageType.SUMMARY : MessageType.REALTIME);
        var release = new CountDownLatch(1);
        var entered = new CountDownLatch(1);
        try (pools) {
            assertEquals(Duration.ofSeconds(20), pools.budget());
            assertThrows(NullPointerException.class, () -> pools.executor(null));
            assertThrows(IllegalArgumentException.class, () -> MessageType.valueOf("OTHER"));
            assertNotSame(pool, other);
            assertNotSame(pool.getQueue(), other.getQueue());
            assertEquals(1, pool.getCorePoolSize());
            assertEquals(1, pool.getMaximumPoolSize());
            assertEquals(1, pool.getQueue().remainingCapacity());
            assertInstanceOf(ThreadPoolExecutor.AbortPolicy.class, pool.getRejectedExecutionHandler());
            var worker = pool.submit(Thread::currentThread).get(5, SECONDS);
            assertTrue(worker.getName().startsWith(type == MessageType.REALTIME ? "rss-rt-" : "rss-sum-"));
            var occupied = pool.submit(() -> {
                entered.countDown();
                await(release);
            });
            try {
                await(entered);
                var queued = pool.submit(Thread::currentThread);
                assertEquals(1, pool.getQueue().size());
                var ran = new AtomicBoolean();
                assertThrows(RejectedExecutionException.class, () -> pool.execute(() -> ran.set(true)));
                assertNotSame(worker, other.submit(Thread::currentThread).get(5, SECONDS));
                release.countDown();
                assertSame(worker, queued.get(5, SECONDS));
                assertFalse(ran.get());
            } finally {
                release.countDown();
            }
            occupied.get(5, SECONDS);
        }
        assertTrue(pool.isTerminated() && other.isTerminated());
        assertThrows(RejectedExecutionException.class, () -> pool.execute(() -> fail("must not run")));
    }

    private PushMessage message(String id) {
        return new PushMessage(1,id,1,"test@example.invalid",ChannelType.EMAIL,MessageType.REALTIME,"test","test",1);
    }

    private HandlerChain chain(MessageDispatcher dispatcher) {
        return new HandlerChain(c -> HandlerNode.Continue.INSTANCE,c -> HandlerNode.Continue.INSTANCE,dispatcher);
    }

    @ParameterizedTest @ValueSource(booleans = {false,true})
    void queuedCancellation(boolean interrupt) throws Exception {
        try (var pools = new ConsumerPools(Duration.ofSeconds(2))) {
            var worker = pools.executor(MessageType.REALTIME);
            var release = new CountDownLatch(1);
            var started = new CountDownLatch(1);
            var count = new AtomicInteger();
            var taskChain = new HandlerChain(c -> {
                count.incrementAndGet();
                return HandlerNode.Continue.INSTANCE;
            }, c -> HandlerNode.Continue.INSTANCE, m -> {});
            var blocked = worker.submit(() -> { started.countDown(); await(release); });
            var wait = new FutureTask<>(() -> {
                var error = assertThrows(ConsumerPools.WaitFailure.class, () -> pools.execute(message("queued"),taskChain));
                assertEquals(interrupt,Thread.currentThread().isInterrupted());
                return error;
            });
            var listener = new Thread(wait);
            try {
                await(started);
                listener.start();
                long deadline = System.nanoTime() + SECONDS.toNanos(1);
                while (worker.getQueue().isEmpty() && System.nanoTime() < deadline) Thread.yield();
                var queued = assertInstanceOf(Future.class,worker.getQueue().peek());
                if (interrupt) listener.interrupt();
                var failure = wait.get(5,SECONDS);
                assertEquals(interrupt ? InterruptedException.class : TimeoutException.class, failure.getCause().getClass());
                assertTrue(failure.cancelled && queued.isCancelled());
                assertTrue(worker.getQueue().isEmpty());
            } finally {
                release.countDown();
                listener.join(5000);
            }
            blocked.get(5,SECONDS);
            worker.submit(() -> {}).get(5,SECONDS);
            assertEquals(0,count.get());
        }
    }

    @Test void originalErrors() {
        try (var pools = new ConsumerPools()) {
            var error = new AssertionError();
            assertSame(error,assertThrows(AssertionError.class,
                    () -> pools.execute(message("error"),chain(m -> { throw error; }))));
            var failure = new IllegalStateException();
            assertSame(failure,assertThrows(IllegalStateException.class,
                    () -> pools.execute(message("failure"),chain(m -> { throw failure; }))));
        }
    }

    @Test void samePartitionIsSerial() throws Exception {
        try (var pools = new ConsumerPools()) {
            var events = new CopyOnWriteArrayList<String>();
            var topic = "rss.email.realtime";
            var tp = new TopicPartition(topic,1);
            var route = new ConsumerRoute(MessageType.REALTIME,topic,"rss.push.email.realtime");
            var owner = new AtomicReference<Thread>();
            var index = new AtomicInteger();
            var entered = new CountDownLatch(1);
            var release = new CountDownLatch(1);
            Consumer<byte[],byte[]> client = mock(Consumer.class, call -> {
                assertSame(owner.get(),Thread.currentThread());
                switch (call.getMethod().getName()) {
                    case "poll" -> {
                        int n = index.getAndIncrement();
                        events.add("poll" + n);
                        String id = String.valueOf(n);
                        var record = new ConsumerRecord<>(topic,1,n,id.getBytes(UTF_8),
                                PushMessageJsonCodec.encode(message(id)).getBytes(UTF_8));
                        return new ConsumerRecords<>(Map.of(tp,List.of(record)));
                    }
                    case "commitSync" -> {
                        Map<TopicPartition,OffsetAndMetadata> offsets = call.getArgument(0);
                        events.add("commit" + offsets.get(tp).offset());
                    }
                }
                return null;
            });
            var handler = chain(m -> {
                assertNotSame(owner.get(),Thread.currentThread());
                entered.countDown();
                await(release);
                events.add("done" + m.messageId());
            });
            var task = new FutureTask<>(() -> {
                owner.set(Thread.currentThread());
                try (var session = new PartitionConsumer(client,new RecordListener(route,handler,pools))) {
                    session.pollOnce();
                    session.pollOnce();
                }
                return true;
            });
            var listener = new Thread(task);
            listener.start();
            try {
                await(entered);
                assertEquals(List.of("poll0"),events);
            } finally {
                release.countDown();
                listener.join(5000);
            }
            assertTrue(task.get(5,SECONDS));
            assertEquals(List.of("poll0","done0","commit1","poll1","done1","commit2"),events);
        }
    }
}
