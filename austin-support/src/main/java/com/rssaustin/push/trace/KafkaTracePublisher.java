package com.rssaustin.push.trace;

import org.apache.kafka.clients.producer.*;
import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

public final class KafkaTracePublisher implements TraceSink, AutoCloseable {
    public static final String TOPIC = "rss.push.trace.v1";
    static final int DEFAULT_CAPACITY = 256;
    private final int capacity;
    private final ArrayBlockingQueue<TraceEvent> queue;
    private final LongAdder confirmed = new LongAdder(), dropped = new LongAdder();
    private final Thread worker;
    private volatile boolean open = true;
    private volatile boolean inFlight;

    KafkaTracePublisher(Supplier<Producer<String,String>> factory) {
        this(factory, DEFAULT_CAPACITY);
    }

    KafkaTracePublisher(Supplier<Producer<String,String>> factory, int capacity) {
        if (capacity < 1 || capacity > 65536) throw new IllegalArgumentException("Trace queue capacity must be 1..65536");
        this.capacity=capacity;
        this.queue=new ArrayBlockingQueue<>(capacity);
        worker = new Thread(() -> run(factory),"rss-trace-publisher");
        worker.setDaemon(true);
        worker.start();
    }

    @Override public synchronized void offer(TraceEvent event) {
        if (!open || !queue.offer(event)) dropped.increment();
    }

    public record Counts(int queued, boolean inFlight, long confirmed, long dropped) {}
    public int capacity() { return capacity; }
    public Counts counts() { return new Counts(queue.size(),inFlight,confirmed.sum(),dropped.sum()); }

    private void run(Supplier<Producer<String,String>> factory) {
        Producer<String,String> producer = null;
        try {
            producer = factory.get();
            while (open || !queue.isEmpty()) {
                inFlight = true;
                var event = queue.poll(40,TimeUnit.MILLISECONDS);
                if (event != null) {
                    try {
                        producer.send(new ProducerRecord<>(TOPIC,event.messageId(),event.json()))
                                .get(3,TimeUnit.SECONDS);
                        confirmed.increment();
                    } catch (InterruptedException stopped) {
                        dropped.increment();
                        throw stopped;
                    } catch (RuntimeException | ExecutionException | TimeoutException failed) {
                        dropped.increment();
                    }
                }
                inFlight = false;
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException failed) {
            dropped.increment();
        } finally {
            stopAccepting();
            if (producer != null) {
                try { producer.close(Duration.ofSeconds(1)); }
                catch (RuntimeException failed) { dropped.increment(); }
            }
            dropped.add(queue.size());
            queue.clear();
            inFlight = false;
        }
    }

    private synchronized void stopAccepting() { open = false; }

    @Override public void close() {
        stopAccepting();
        try {
            worker.join(4000);
            if (worker.isAlive()) {
                worker.interrupt();
                worker.join(2000);
            }
        } catch (InterruptedException interrupted) {
            worker.interrupt();
            Thread.currentThread().interrupt();
        }
    }
}
