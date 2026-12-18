package com.rssaustin.push.consumer;

import com.rssaustin.common.enums.MessageType;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static com.rssaustin.push.consumer.TemporaryKafka.remaining;
import static org.junit.jupiter.api.Assertions.*;

final class GroupProbe {
    static final String RT = "rss.email.realtime", SUM = "rss.email.summary";
    final TemporaryKafka cluster;
    final ConsumerRoute route;
    final TopicPartition target;
    final Map<TopicPartition,Long> baseline = new TreeMap<>(Comparator.comparingInt(TopicPartition::partition));
    private final Admin admin;
    private long expectedEnd;
    private final Set<Integer> written = new HashSet<>();

    GroupProbe(TemporaryKafka cluster, String topic, int partition) throws Exception {
        this.cluster = cluster;
        admin = cluster.admin;
        target = new TopicPartition(topic,partition);
        route = new ConsumerRoute(topic.equals(RT) ? MessageType.REALTIME : MessageType.SUMMARY,
                topic,"rss.push." + topic.substring(4) + "-" + UUID.randomUUID());
        cluster.verifyIdentity();
        var groups = admin.listConsumerGroups().all().get(12,TimeUnit.SECONDS);
        assertFalse(groups.stream().anyMatch(g -> g.groupId().equals(route.group())));
        var info = admin.describeTopics(List.of(topic)).allTopicNames().get(12,TimeUnit.SECONDS).get(topic);
        for (var p : info.partitions()) {
            var tp = new TopicPartition(topic,p.partition());
            baseline.put(tp,end(tp));
        }
        assertEquals(0L,baseline.get(target));
        assertEquals(0L,offset(target,OffsetSpec.earliest()));
        var initial = new HashMap<TopicPartition,OffsetAndMetadata>();
        baseline.forEach((tp,n) -> initial.put(tp,new OffsetAndMetadata(n)));
        admin.alterConsumerGroupOffsets(route.group(),initial).all().get(12,TimeUnit.SECONDS);
        assertEquals(baseline,committed(Long.MAX_VALUE));
        System.out.println("CH07 baseline " + route.group() + " " + baseline);
    }

    private long offset(TopicPartition tp, OffsetSpec spec) throws Exception {
        return offset(tp,spec,Long.MAX_VALUE);
    }

    private long offset(TopicPartition tp, OffsetSpec spec, long deadline) throws Exception {
        return admin.listOffsets(Map.of(tp,spec)).all().get(remaining(deadline,12),TimeUnit.NANOSECONDS).get(tp).offset();
    }

    long end(TopicPartition tp) throws Exception { return offset(tp,OffsetSpec.latest()); }

    private Map<TopicPartition,Long> committed(long deadline) throws Exception {
        var result = new HashMap<TopicPartition,Long>();
        admin.listConsumerGroupOffsets(route.group()).partitionsToOffsetAndMetadata()
                .get(remaining(deadline,12),TimeUnit.NANOSECONDS).forEach((tp,m) -> result.put(tp,m.offset()));
        return result;
    }

    void observe(String phase, long expected, boolean probe) throws Exception {
        observe(phase,expected,probe,Long.MAX_VALUE);
    }

    long observe(String phase, long expected, boolean probe, long deadline) throws Exception {
        var all = new HashMap<>(baseline);
        all.put(target,expected);
        if (probe) all.compute(new TopicPartition(RT,0),(tp,n) -> n+1);
        var actual = committed(deadline);
        long end = offset(target,OffsetSpec.latest(),deadline);
        long readAt = System.nanoTime();
        System.out.printf("CH07 %s group=%s target=%s end=%d committed=%s%n",phase,route.group(),target,end,actual);
        assertEquals(all,actual);
        assertEquals(expectedEnd,end);
        return readAt;
    }

    RecordMetadata write(int partition, String key, String json) throws Exception {
        try (var producer = producer()) {
            return writeOnce(producer,partition,key,json,Long.MAX_VALUE);
        }
    }

    void expectSharedWrite() throws Exception {
        assertEquals(1L,end(target));
        expectedEnd = 1;
    }

    RecordMetadata writeRedacted(String key, String json) throws Exception {
        assertTrue(written.add(target.partition()));
        try (var producer = producer()) {
            return send(producer,target.partition(),key,json,Long.MAX_VALUE,0,false);
        }
    }

    KafkaProducer<String,String> producer() {
        var props = Map.<String,Object>of("bootstrap.servers",cluster.address(),"acks","all","max.block.ms",10000);
        return new KafkaProducer<>(props,new StringSerializer(),new StringSerializer());
    }

    RecordMetadata writeOnce(KafkaProducer<String,String> producer, int partition, String key,
                             String json, long deadline) throws Exception {
        assertTrue(written.add(partition));
        return send(producer,partition,key,json,deadline,0);
    }

    void writePair(String first, String second) throws Exception {
        assertEquals(new TopicPartition(RT,1),target);
        assertTrue(written.add(1));
        try (var producer = producer()) {
            send(producer,1,"first",first,Long.MAX_VALUE,0);
            send(producer,1,"second",second,Long.MAX_VALUE,1);
        }
    }

    private RecordMetadata send(KafkaProducer<String,String> producer, int partition, String key,
                                String json, long deadline, int delta) throws Exception {
        return send(producer,partition,key,json,deadline,delta,true);
    }

    private RecordMetadata send(KafkaProducer<String,String> producer, int partition, String key,
                                String json, long deadline, int delta, boolean showKey) throws Exception {
        cluster.verifyIdentity(deadline);
        var tp = new TopicPartition(route.topic(),partition);
        long n = baseline.get(tp) + delta;
        assertEquals(n,offset(tp,OffsetSpec.latest(),deadline));
        assertEquals(TimeUnit.SECONDS.toNanos(10),remaining(deadline,10),"Insufficient send budget");
        var record = new ProducerRecord<>(tp.topic(),partition,key,json);
        var metadata = producer.send(record).get(remaining(deadline,15),TimeUnit.NANOSECONDS);
        assertEquals(tp.topic(),metadata.topic());
        assertEquals(partition,metadata.partition());
        assertEquals(n,metadata.offset());
        assertEquals(n+1,offset(tp,OffsetSpec.latest(),deadline));
        if (tp.equals(target)) expectedEnd = n+1;
        System.out.println("CH07 write " + metadata + (showKey ? " key=" + key : "") + " end=" + (n+1));
        return metadata;
    }

    void awaitEmpty() throws Exception {
        long limit = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        do {
            var description = admin.describeConsumerGroups(List.of(route.group()))
                    .all().get(12,TimeUnit.SECONDS).get(route.group());
            if (description.members().isEmpty()) return;
        } while (System.nanoTime() < limit);
        fail("Group still active: " + route.group());
    }
}
