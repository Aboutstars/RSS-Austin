package com.rssaustin.push.trace;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import org.slf4j.LoggerFactory;

public final class TraceProjector implements AutoCloseable {
    public static final String GROUP = "rss.trace.timeline.v1";
    private final String address, group;
    private final boolean bootstrapMock;
    private final TraceTimeline timeline;
    private volatile boolean stopping;
    private Thread worker;

    public TraceProjector(String address,String group,TraceTimeline timeline) {
        this(address,group,timeline,false);
    }

    public TraceProjector(String address,String group,TraceTimeline timeline,boolean bootstrapMock) {
        if (bootstrapMock && !(GROUP+"-mock-v1").equals(group)) throw new IllegalArgumentException("Expected isolated Mock trace group");
        this.bootstrapMock=bootstrapMock;
        if (!(group.equals(GROUP) || group.startsWith(GROUP+"-"))) throw new IllegalArgumentException("Wrong trace group");
        this.address = address;
        this.group = group;
        this.timeline = timeline;
    }

    public record Pending(TopicPartition partition,long offset,UUID eventId) {}
    public record Observed(TopicPartition partition,long offset,UUID eventId,TraceTimeline.Write write) {}

    /** Owned by its polling thread. On failure close and restart, never skip a record. */
    public final class Session implements AutoCloseable {
        private final Consumer<byte[],byte[]> consumer;
        private boolean ready;
        private Pending pending;

        private Session() {
            consumer = new KafkaConsumer<>(Map.of("bootstrap.servers",address,"group.id",group,
                    "enable.auto.commit",false,"auto.offset.reset",bootstrapMock?"earliest":"none","allow.auto.create.topics",false,
                    "max.poll.records",1,"default.api.timeout.ms",5000,
                    "key.deserializer",ByteArrayDeserializer.class,"value.deserializer",ByteArrayDeserializer.class));
            try {
                consumer.subscribe(List.of(KafkaTracePublisher.TOPIC));
                ready = true;
            } catch (RuntimeException failed) {
                close();
                throw failed;
            }
        }

        public Optional<Observed> pollOnce() {
            if (!ready) throw new IllegalStateException("Trace session closed");
            ready = false;
            var records = consumer.poll(Duration.ofMillis(250));
            if (records.isEmpty()) {
                ready = true;
                return Optional.empty();
            }
            if (records.count()!=1) throw new IllegalStateException("Expected a single trace record");
            var record = records.iterator().next();
            var event = TraceEvent.decode(record.value());
            if (record.key() == null || !Arrays.equals(record.key(),event.messageId().getBytes(StandardCharsets.UTF_8)))
                throw new IllegalArgumentException("Inconsistent trace key");
            var tp = new TopicPartition(record.topic(),record.partition());
            pending = new Pending(tp,record.offset(),event.eventId());
            var write = timeline.project(event);
            consumer.commitSync(Map.of(tp,new OffsetAndMetadata(record.offset()+1)),Duration.ofSeconds(5));
            ready = true;
            return Optional.of(new Observed(tp,record.offset(),event.eventId(),write));
        }

        public Optional<Pending> pending() { return Optional.ofNullable(pending); }

        @Override public void close() {
            ready = false;
            consumer.close(Duration.ofSeconds(2));
        }
    }

    public Session session() { return new Session(); }

    public void start() {
        if (worker!=null) throw new IllegalStateException("Trace projector already started");
        worker = new Thread(() -> {
            try (var session = session()) {
                while (!stopping) session.pollOnce();
            } catch (RuntimeException failure) {
                if (!stopping) LoggerFactory.getLogger(TraceProjector.class)
                        .warn("Trace projection stopped: {}. Restart the same trace group after inspection",
                                failure.getClass().getSimpleName());
            }
        },"rss-trace-projector");
        worker.setDaemon(true);
        worker.start();
    }

    public boolean workerAlive() { Thread w=worker; return w!=null && w.isAlive() && !stopping; }

    @Override public void close() {
        stopping = true;
        if (worker == null) return;
        try {
            worker.join(9000);
            if (worker.isAlive()) {
                worker.interrupt();
                worker.join(3000);
            }
        } catch (InterruptedException interrupted) {
            worker.interrupt();
            Thread.currentThread().interrupt();
        }
    }
}
