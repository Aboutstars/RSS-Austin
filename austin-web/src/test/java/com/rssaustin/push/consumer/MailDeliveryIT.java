package com.rssaustin.push.consumer;

import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.*;
import com.rssaustin.push.mail.*;
import com.rssaustin.push.mail.MailTransport.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.*;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.*;
import static com.rssaustin.push.consumer.GroupProbe.*;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class MailDeliveryIT {
    private TemporaryKafka cluster;
    private PushMessage accepted;

    @BeforeAll void start() throws Exception {
        cluster = new TemporaryKafka();
        cluster.start();
    }

    @AfterAll void stop() throws Exception {
        if (cluster != null) cluster.close();
    }

    private PushMessage sample(MessageType type) {
        return new PushMessage(1, UUID.randomUUID().toString(), 1001, "demo@example.invalid",
                ChannelType.EMAIL, type, "RSS test", "Line one\nLine two", 1700000000000L);
    }

    @Test @Order(1) void accept() throws Exception {
        var first = sample(MessageType.REALTIME);
        exercise("accept", first, 0, "SUCCESS", Result.MOCK_ACCEPTED);
        accepted = first;
    }

    @Test @Order(2) void timeout() throws Exception {
        assertNotNull(accepted);
        var second = sample(MessageType.REALTIME);
        assertNotEquals(accepted.messageId(), second.messageId());
        assertTrue(PushMessageJsonCodec.encode(accepted).replace(accepted.messageId(), second.messageId())
                .equals(PushMessageJsonCodec.encode(second)));
        exercise("timeout", second, 1, "TIMEOUT", Result.UNKNOWN);
    }

    @Test @Order(3) void failure() throws Exception {
        exercise("failure", sample(MessageType.REALTIME), 2, "FAILURE", Result.FAILED);
    }

    @Test @Order(4) void reject() throws Exception {
        exercise("reject", sample(MessageType.REALTIME), 3, "SUCCESS", null);
    }

    @Test @Order(5) void unknown() throws Exception {
        exercise("unknown", sample(MessageType.REALTIME), 4, "SUCCESS", null);
    }

    @Test @Order(6) void slow() throws Exception {
        exercise("slow", sample(MessageType.SUMMARY), 0, "SLOW", Result.MOCK_ACCEPTED);
    }

    private void exercise(String alias, PushMessage message, int partition, String mode, Result expected)
            throws Exception {
        boolean summary = message.messageType() == MessageType.SUMMARY;
        boolean rejected = alias.equals("reject");
        boolean unknown = alias.equals("unknown");
        var group = new GroupProbe(cluster, summary ? SUM : RT, partition);
        var id = message.messageId();
        var json = PushMessageJsonCodec.encode(message);
        if (unknown) json = json.replace("EMAIL", "UNSUPPORTED");
        try (var context = new AnnotationConfigApplicationContext(); var pools = new ConsumerPools()) {
            context.getEnvironment().setActiveProfiles("local-demo");
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("demo",
                    Map.of("rss.push.mail.mock.enabled", "true", "rss.push.mail.mock.mode", mode)));
            context.register(LocalMailConfiguration.class);
            context.refresh();
            var mock = context.getBean(LocalMockTransport.class);
            var calls = new AtomicInteger();
            var worker = new AtomicReference<>("unscheduled");
            var chain = new HandlerChain(c -> {
                calls.incrementAndGet();
                worker.set(Thread.currentThread().getName());
                assertTrue(message.equals(c.message()));
                return HandlerNode.Continue.INSTANCE;
            }, c -> rejected ? new HandlerNode.Reject("rule") : HandlerNode.Continue.INSTANCE,
                    context.getBean(ChannelRouter.class));
            var written = group.writeRedacted(id, json);
            if (expected == Result.UNKNOWN) {
                timedConsumption(group, chain, pools, written, id, mock);
            } else {
                try (var run = new ListenerRun(group, chain, new CountDownLatch(0), pools)) {
                    try {
                        run.check(group);
                        if (summary) releaseSlow(group, run, mock, id);
                        if (unknown || expected == Result.FAILED) {
                            var error = run.outcome.get(25, SECONDS);
                            if (unknown) {
                                assertInstanceOf(IllegalArgumentException.class, error);
                                assertEquals("channel: unsupported value", error.getMessage());
                            } else {
                                assertEquals(Result.FAILED, assertInstanceOf(DeliveryException.class, error).result());
                            }
                            assertTrue(run.results.isEmpty());
                        } else {
                            var handled = run.result();
                            assertTrue(id.equals(handled.id()));
                            assertEquals(group.target, handled.partition());
                            assertEquals(written.offset(), handled.offset());
                            if (rejected) assertEquals(new HandlerResult.Rejected("rule"), handled.result());
                            else assertInstanceOf(HandlerResult.Completed.class, handled.result());
                        }
                    } finally {
                        mock.release();
                    }
                    assertEquals(1, run.hits.size());
                    checkHit(run.hits.element(), written, id);
                }
            }
            group.awaitEmpty();
            long committed = rejected || expected == Result.MOCK_ACCEPTED ? 1 : 0;
            long observed = group.observe(alias, committed, false, Long.MAX_VALUE);
            assertEquals(unknown ? 0 : 1, calls.get());
            if (!unknown) assertTrue(worker.get().startsWith(summary ? "rss-sum-" : "rss-rt-"));
            var attempts = mock.attempts(id);
            assertEquals(expected == null ? 0 : 1, attempts.size());
            if (expected != null) {
                var attempt = attempts.get(0);
                assertEquals(expected, attempt.result());
                assertTrue(attempt.end() >= attempt.start());
                System.out.printf("CH09 %s start=%d end=%d elapsedNs=%d%n", alias, attempt.start(),
                        attempt.end(), attempt.end() - attempt.start());
            }
            System.out.printf("CH09 %s poll=%d worker=%s calls=%d/%d result=%s committed=%d observed=%d%n",
                    alias, written.offset(), worker.get(), calls.get(), attempts.size(),
                    unknown ? "decode-error" : rejected ? "Rejected" : expected, committed, observed);
        }
    }

    private void checkHit(ConsumerRecord<byte[], byte[]> hit, RecordMetadata written, String id) {
        assertEquals(written.topic(), hit.topic());
        assertEquals(written.partition(), hit.partition());
        assertEquals(written.offset(), hit.offset());
        assertTrue(id.equals(new String(hit.key(), StandardCharsets.UTF_8)));
    }

    private void releaseSlow(GroupProbe group, ListenerRun run, LocalMockTransport mock, String id)
            throws Exception {
        assertTrue(mock.awaitEntry(15));
        long start = mock.attempts(id).get(0).start();
        long deadline = start + SECONDS.toNanos(10);
        long observed = group.observe("slowPending", 0, false, deadline);
        assertNull(mock.attempts(id).get(0).result());
        assertTrue(run.results.isEmpty());
        assertFalse(run.outcome.isDone());
        long release = System.nanoTime();
        assertTrue(start <= observed && observed <= release && release < deadline);
        mock.release();
        System.out.printf("CH09 slow pending=%d release=%d%n", observed, release);
    }

    private void timedConsumption(GroupProbe group, HandlerChain chain, ConsumerPools pools,
                                  RecordMetadata written, String id, LocalMockTransport mock) {
        var raw = new KafkaConsumer<byte[],byte[]>(PartitionConsumer.settings(cluster.address(), group.route)) {
            long hitAt;
            @Override public ConsumerRecords<byte[],byte[]> poll(Duration timeout) {
                var records = super.poll(timeout);
                if (!records.isEmpty()) {
                    assertEquals(0, hitAt);
                    checkHit(records.iterator().next(), written, id);
                    assertEquals(group.baseline.keySet(), assignment());
                    hitAt = System.nanoTime();
                }
                return records;
            }
        };
        var listener = new RecordListener(group.route, chain, pools);
        try (var session = new PartitionConsumer(raw, listener)) {
            long limit = System.nanoTime() + SECONDS.toNanos(30);
            while (System.nanoTime() < limit) {
                try {
                    assertTrue(session.pollOnce().isEmpty());
                } catch (DeliveryException error) {
                    long caught = System.nanoTime();
                    assertEquals(Result.UNKNOWN, error.result());
                    var attempt = mock.attempts(id).get(0);
                    assertTrue(raw.hitAt != 0 && raw.hitAt <= attempt.start() && attempt.end() <= caught);
                    assertTrue(attempt.end() - attempt.start() >= SECONDS.toNanos(1));
                    assertEquals(Duration.ofSeconds(20), pools.budget());
                    assertTrue(caught - raw.hitAt < pools.budget().toNanos());
                    System.out.printf("CH09 timeout pollAt=%d start=%d end=%d catch=%d%n",
                            raw.hitAt, attempt.start(), attempt.end(), caught);
                    return;
                }
            }
            fail("Missing transport timeout");
        }
    }
}
