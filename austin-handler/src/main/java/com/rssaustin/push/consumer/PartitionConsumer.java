package com.rssaustin.push.consumer;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import java.time.Duration;
import java.util.Map;
import java.util.Collection;
import java.util.Optional;
import java.util.Set;
import org.apache.kafka.common.TopicPartition;

/** Owned by the polling thread. A failed poll, handler or commit ends this session. */
public final class PartitionConsumer implements AutoCloseable {
    private final Consumer<byte[], byte[]> consumer;
    private final ConsumerRoute route;
    private final java.util.function.Function<ConsumerRecord<byte[], byte[]>, RecordListener.Handled> handler;
    private final boolean smtpLifecycle;
    private boolean ready;

    public static Map<String, Object> settings(String address, ConsumerRoute route) {
        return Map.of("bootstrap.servers", address, "group.id", route.group(),
                "enable.auto.commit", false, "auto.offset.reset", "none", "allow.auto.create.topics", false,
                "max.poll.records", 1, "max.poll.interval.ms", 120000, "default.api.timeout.ms", 10000,
                "key.deserializer", ByteArrayDeserializer.class, "value.deserializer", ByteArrayDeserializer.class);
    }

    /** Only the isolated Mock deployment is allowed to initialize a new group at the earliest available record. */
    static PartitionConsumer mockSession(String address, RecordListener listener) {
        var config = new java.util.HashMap<>(settings(address,listener.route()));
        if (!listener.route().group().equals("rss.push.email." + listener.route().type().name().toLowerCase(java.util.Locale.ROOT) + "-mock-v1")) {
            throw new IllegalArgumentException("Expected isolated Mock consumer group");
        }
        config.put("auto.offset.reset","earliest");
        return new PartitionConsumer(new KafkaConsumer<>(config), listener);
    }

    public PartitionConsumer(String address, RecordListener listener) {
        this(new KafkaConsumer<>(settings(address, listener.route())), listener);
    }

    PartitionConsumer(Consumer<byte[], byte[]> consumer, RecordListener listener) {
        this(consumer, listener, null);
    }

    public PartitionConsumer(String address, RecordListener listener, Runnable assignmentLost) {
        this(new KafkaConsumer<>(settings(address, listener.route())), listener, assignmentLost);
    }

    private PartitionConsumer(Consumer<byte[], byte[]> consumer, RecordListener listener, Runnable assignmentLost) {
        this(consumer, listener.route(), listener::handle, assignmentLost);
    }

    PartitionConsumer(String address, ConsumerRoute route,
                      java.util.function.Function<ConsumerRecord<byte[], byte[]>, RecordListener.Handled> handler,
                      Runnable assignmentLost) {
        this(new KafkaConsumer<>(settings(address, route)), route, handler, assignmentLost);
    }

    private PartitionConsumer(Consumer<byte[], byte[]> consumer, ConsumerRoute route,
                              java.util.function.Function<ConsumerRecord<byte[], byte[]>, RecordListener.Handled> handler,
                              Runnable assignmentLost) {
        this.consumer = consumer;
        this.route = route;
        this.handler = handler;
        this.smtpLifecycle = assignmentLost != null;
        try {
            var topics = Set.of(route.topic());
            if (assignmentLost == null) {
                consumer.subscribe(topics);
            } else {
                consumer.subscribe(topics, new ConsumerRebalanceListener() {
                    private boolean assigned;

                    @Override public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                        if (assigned) assignmentLost.run();
                    }

                    @Override public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                        if (assigned) assignmentLost.run();
                        assigned = true;
                    }
                });
            }
            ready = true;
        } catch (RuntimeException | Error error) {
            try {
                close();
            } catch (RuntimeException | Error closing) {
                error.addSuppressed(closing);
            }
            throw error;
        }
    }

    public Optional<RecordListener.Handled> pollOnce() {
        if (!ready) throw new IllegalStateException("Consumer session is not active");
        ready = false;
        var records = consumer.poll(Duration.ofMillis(250));
        if (records.count() > 1) throw new IllegalStateException("Expected max.poll.records=1");
        if (records.isEmpty()) {
            ready = true;
            return Optional.empty();
        }
        var record = records.iterator().next();
        if (smtpLifecycle) {
            org.slf4j.LoggerFactory.getLogger(PartitionConsumer.class).info("{} poll group={} topic={} partition={} offset={}",
                    route.topic().startsWith("rss.feishu.") ? "Feishu" : "QQ SMTP",
                    route.group(), record.topic(), record.partition(), record.offset());
        }
        var handled = handler.apply(record);
        // HandlerChain only returns Completed or Rejected; failures escape before this point.
        consumer.commitSync(Map.of(handled.partition(), new OffsetAndMetadata(handled.offset() + 1)),
                Duration.ofSeconds(10));
        ready = true;
        return Optional.of(handled);
    }

    boolean reached(Map<TopicPartition, Long> end) {
        if (!consumer.assignment().equals(end.keySet())) return false;
        var committed = consumer.committed(end.keySet(), Duration.ofSeconds(2));
        return end.entrySet().stream().allMatch(entry -> {
            var offset = committed.get(entry.getKey());
            return offset != null && offset.offset() >= entry.getValue();
        });
    }

    @Override public void close() {
        ready = false;
        consumer.close(Duration.ofSeconds(5));
    }
}
