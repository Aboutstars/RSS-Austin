package com.rssaustin.push.kafka;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class KafkaReadback implements AutoCloseable {
    static final String RT = "rss.email.realtime", SUM = "rss.email.summary";
    private final String group = "audit-" + UUID.randomUUID();
    private final KafkaConsumer<String,String> consumer;
    private final Map<TopicPartition,Long> start;

    KafkaReadback(String address) {
        consumer = new KafkaConsumer<>(Map.of("bootstrap.servers",address,"group.id",group,
                "enable.auto.commit",false,"allow.auto.create.topics",false,"auto.offset.reset","none",
                "default.api.timeout.ms",10000),new StringDeserializer(),new StringDeserializer());
        var partitions = partitions();
        consumer.assign(partitions);
        start = consumer.endOffsets(partitions);
        start.forEach((tp,s) -> consumer.seek(tp,s.longValue()));
    }

    boolean fresh() { return start.values().stream().allMatch(offset -> offset == 0); }

    private Set<TopicPartition> partitions() {
        var topics = consumer.listTopics();
        var result = new HashSet<TopicPartition>();
        for (String name : List.of(RT,SUM)) {
            assertFalse(topics.getOrDefault(name,List.of()).isEmpty());
            topics.get(name).forEach(p -> {
                assertNotNull(p.leader());
                assertTrue(p.inSyncReplicas().length > 0);
                result.add(new TopicPartition(name,p.partition()));
            });
        }
        return result;
    }

    List<ConsumerRecord<String,String>> read(String phase) {
        var partitions = partitions();
        assertEquals(start.keySet(),partitions);
        var end = consumer.endOffsets(partitions);
        var beginning = consumer.beginningOffsets(partitions);
        for (var tp : partitions) {
            assertTrue(beginning.get(tp) <= start.get(tp) && start.get(tp) <= end.get(tp));
        }
        var rows = new ArrayList<ConsumerRecord<String,String>>();
        long deadline = System.nanoTime() + Duration.ofSeconds(12).toNanos();
        while (partitions.stream().anyMatch(tp -> consumer.position(tp) < end.get(tp))) {
            assertTrue(System.nanoTime() < deadline,"Incomplete Kafka interval");
            for (var row : consumer.poll(Duration.ofMillis(250))) {
                var tp = new TopicPartition(row.topic(),row.partition());
                if (row.offset() >= start.get(tp) && row.offset() < end.get(tp)) rows.add(row);
            }
        }
        for (var tp : partitions) {
            long position = consumer.position(tp);
            assertTrue(position >= end.get(tp));
            System.out.printf("AUDIT %s %s %s beginning=%d S=%d E=%d position=%d%n",
                    phase,group,tp,beginning.get(tp),start.get(tp),end.get(tp),position);
        }
        return rows;
    }

    public void close() { consumer.close(Duration.ofSeconds(3)); }
}
