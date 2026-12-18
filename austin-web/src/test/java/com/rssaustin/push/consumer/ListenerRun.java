package com.rssaustin.push.consumer;

import com.rssaustin.push.handler.HandlerChain;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

final class ListenerRun implements AutoCloseable {
    record Snapshot(Set<String> subscription, Set<TopicPartition> assignment, long position) {}
    final BlockingQueue<ConsumerRecord<byte[],byte[]>> hits = new LinkedBlockingQueue<>();
    final BlockingQueue<RecordListener.Handled> results = new LinkedBlockingQueue<>();
    final CompletableFuture<Snapshot> assigned = new CompletableFuture<>();
    final CompletableFuture<Snapshot> nextPoll = new CompletableFuture<>();
    final CompletableFuture<Throwable> outcome = new CompletableFuture<>();
    final Thread thread;
    final ConsumerPools pools;
    private final CountDownLatch release;
    private volatile boolean stop;

    ListenerRun(GroupProbe group, HandlerChain chain, CountDownLatch release) {
        this(group,chain,release,null);
    }

    ListenerRun(GroupProbe group, HandlerChain chain, CountDownLatch release, ConsumerPools pools) {
        this.pools = pools;
        this.release = release;
        thread = new Thread(() -> listen(group,chain),"ch07-" + group.route.group());
        thread.start();
    }

    private void listen(GroupProbe group, HandlerChain chain) {
        try {
            var raw = new KafkaConsumer<byte[],byte[]>(PartitionConsumer.settings(group.cluster.address(),group.route)) {
                @Override public ConsumerRecords<byte[],byte[]> poll(Duration timeout) {
                    var records = super.poll(timeout);
                    records.forEach(hits::add);
                    if (assignment().contains(group.target) && !nextPoll.isDone()) {
                        var snapshot = new Snapshot(Set.copyOf(subscription()),Set.copyOf(assignment()),position(group.target));
                        if (!assigned.complete(snapshot)) nextPoll.complete(snapshot);
                    }
                    return records;
                }
            };
            var listener = pools == null ? new RecordListener(group.route,chain)
                    : new RecordListener(group.route,chain,pools);
            try (var session = new PartitionConsumer(raw,listener)) {
                while (!stop) session.pollOnce().ifPresent(results::add);
            }
            outcome.complete(null);
        } catch (Throwable failure) {
            outcome.complete(failure);
            assigned.completeExceptionally(failure);
            nextPoll.completeExceptionally(failure);
        }
    }

    Snapshot check(GroupProbe group) throws Exception {
        var snapshot = assigned.get(25,TimeUnit.SECONDS);
        assertEquals(Set.of(group.route.topic()),snapshot.subscription());
        assertEquals(group.baseline.keySet(),snapshot.assignment());
        System.out.println("CH07 " + group.route.group() + " " + snapshot);
        return snapshot;
    }

    RecordListener.Handled result() throws Exception {
        var result = results.poll(20,TimeUnit.SECONDS);
        if (result == null && outcome.isDone()) throw new AssertionError(outcome.get());
        assertNotNull(result);
        return result;
    }

    @Override public void close() throws Exception {
        stop = true;
        release.countDown();
        thread.join(20000);
        assertFalse(thread.isAlive());
        if (!outcome.isDone()) fail("Listener failed to exit");
    }
}
