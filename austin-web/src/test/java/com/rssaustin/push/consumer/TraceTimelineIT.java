package com.rssaustin.push.consumer;

import com.fasterxml.jackson.databind.*;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.push.RssPushApplication;
import com.rssaustin.push.handler.HandlerResult;
import com.rssaustin.push.mail.*;
import com.rssaustin.push.rule.*;
import com.rssaustin.push.trace.*;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import redis.clients.jedis.Jedis;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import static org.junit.jupiter.api.Assertions.*;

class TraceTimelineIT {
    private static final String TOPIC = KafkaTracePublisher.TOPIC;
    private static final ObjectMapper JSON = new ObjectMapper();
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    private ServletWebServerApplicationContext app(TemporaryKafka kafka,TemporaryRedis redis,String mode,
                                                     String publisherAddress,String... extra) throws Exception {
        kafka.verifyIdentity();
        var options = new ArrayList<>(List.of("--server.address=127.0.0.1","--server.port=0",
                "--rss.kafka.enabled=true","--rss.kafka.bootstrap-servers="+kafka.address(),
                "--rss.push.delivery.enabled=true","--rss.push.delivery.daily=1",
                "--rss.push.mail.mock.enabled=true","--rss.push.mail.mock.mode="+mode,
                "--rss.push.trace.publish-enabled=true","--rss.push.trace.bootstrap-servers="+publisherAddress));
        options.addAll(List.of(extra));
        return (ServletWebServerApplicationContext) new SpringApplicationBuilder(RssPushApplication.class)
                .profiles("local-kafka","local-demo","local-trace")
                .initializers(ctx -> ctx.getBeanFactory().registerSingleton("deliveryRedisConnections",
                        (Supplier<Jedis>) redis::connect))
                .run(options.toArray(String[]::new));
    }

    private JsonNode post(ServletWebServerApplicationContext app,String path,String body,int status) throws Exception {
        var result = http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"
                        + app.getWebServer().getPort()+path)).timeout(Duration.ofSeconds(12))
                .header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(status,result.statusCode());
        return JSON.readTree(result.body());
    }

    private void accepted(ServletWebServerApplicationContext app,String id,String receiver) throws Exception {
        var value = JSON.writeValueAsString(Map.of("messageId",id,"templateId",1,"channel","EMAIL",
                "messageType","REALTIME","receiver",receiver,"subject","sample","body","body"));
        var response = post(app,"/send",value,202);
        assertEquals("ACCEPTED",response.path("status").asText());
    }

    private static TopicPartition business() { return new TopicPartition(GroupProbe.RT,0); }

    private void initial(TemporaryKafka kafka,String group,Map<TopicPartition,Long> offsets) throws Exception {
        kafka.verifyIdentity();
        assertTrue(kafka.admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(10,TimeUnit.SECONDS).isEmpty());
        var converted = new HashMap<TopicPartition,OffsetAndMetadata>();
        offsets.forEach((tp,n) -> converted.put(tp,new OffsetAndMetadata(n)));
        kafka.admin.alterConsumerGroupOffsets(group,converted).all().get(10,TimeUnit.SECONDS);
    }

    private long committed(TemporaryKafka kafka,String group,TopicPartition tp) throws Exception {
        return kafka.admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(10,TimeUnit.SECONDS).get(tp).offset();
    }

    private RecordListener.Handled poll(PartitionConsumer consumer) {
        long until = System.nanoTime()+Duration.ofSeconds(15).toNanos();
        do {
            var result = consumer.pollOnce();
            if (result.isPresent()) return result.get();
        } while (System.nanoTime()<until);
        throw new AssertionError("Missing business record");
    }

    private Map<TopicPartition,Long> end(TemporaryKafka kafka) throws Exception {
        var info = kafka.admin.describeTopics(List.of(TOPIC)).allTopicNames().get(10,TimeUnit.SECONDS).get(TOPIC);
        var specs = new HashMap<TopicPartition,OffsetSpec>();
        info.partitions().forEach(p -> specs.put(new TopicPartition(TOPIC,p.partition()),OffsetSpec.latest()));
        var ends = new HashMap<TopicPartition,Long>();
        kafka.admin.listOffsets(specs).all().get(10,TimeUnit.SECONDS).forEach((tp,value)->ends.put(tp,value.offset()));
        return ends;
    }

    private List<JsonNode> interval(TemporaryKafka kafka, Map<TopicPartition,Long> start,
                                    Map<TopicPartition,Long> finish) throws Exception {
        var all = new ArrayList<JsonNode>();
        try (var reader = new KafkaConsumer<String,String>(Map.of("bootstrap.servers",kafka.address(),
                "enable.auto.commit",false,"allow.auto.create.topics",false),new StringDeserializer(),new StringDeserializer())) {
            reader.assign(start.keySet());
            start.forEach(reader::seek);
            long until = System.nanoTime()+Duration.ofSeconds(10).toNanos();
            while (start.keySet().stream().anyMatch(tp->reader.position(tp)<finish.get(tp))) {
                assertTrue(System.nanoTime()<until,"Event interval not exhausted");
                for (var record : reader.poll(Duration.ofMillis(200))) {
                    var tp = new TopicPartition(record.topic(),record.partition());
                    if (record.offset() >= finish.get(tp)) continue;
                    var event = JSON.readTree(record.value());
                    assertTrue(record.key().equals(event.get("messageId").asText()));
                    all.add(event);
                }
            }
            finish.forEach((tp,last)->assertTrue(reader.position(tp)>=last));
        }
        assertEquals(finish.values().stream().mapToLong(Long::longValue).sum()
                - start.values().stream().mapToLong(Long::longValue).sum(),all.size());
        System.out.printf("CH13 interval start=%s end=%s nodes=%d%n",start,finish,all.size());
        return all;
    }

    private void flushed(KafkaTracePublisher publisher,long expected) throws InterruptedException {
        long until = System.nanoTime()+Duration.ofSeconds(15).toNanos();
        while (publisher.counts().confirmed()<expected && publisher.counts().dropped()==0 && System.nanoTime()<until)
            Thread.sleep(20);
        publisher.close();
        var counts = publisher.counts();
        assertEquals(expected,counts.confirmed());
        assertEquals(0,counts.dropped());
        assertEquals(0,counts.queued());
        assertFalse(counts.inFlight());
        System.out.println("CH13 publisher confirmed="+counts.confirmed()+" dropped="+counts.dropped());
    }

    private String id() { return UUID.randomUUID().toString(); }


    private static TopicPartition tracePartition(int i) { return new TopicPartition(TOPIC,i); }

    private TraceEvent event(String message,UUID attempt,TraceEvent.Stage stage,TraceEvent.Status status,long time,int seq) {
        return new TraceEvent(1,UUID.randomUUID(),message,TraceEvent.Kind.CONSUME,attempt,stage,status,time,seq);
    }

    private long clock(Jedis connection) {
        var now = connection.time();
        return Long.parseLong(now.get(0))*1000+Long.parseLong(now.get(1))/1000;
    }

    private void addTraceKeys(TemporaryRedis redis,String id) throws Exception {
        for (var k : TraceTimeline.keys(id)) redis.register(k);
    }

    private org.apache.kafka.clients.producer.RecordMetadata sendEvent(TemporaryKafka kafka,TraceEvent event,int partition)
            throws Exception {
        kafka.verifyIdentity();
        try (var producer = new KafkaProducer<String,String>(Map.of("bootstrap.servers",kafka.address(),
                "acks","all","max.block.ms",10000),new StringSerializer(),new StringSerializer())) {
            return producer.send(new ProducerRecord<>(TOPIC,partition,event.messageId(),JSON.writeValueAsString(event)))
                    .get(10,TimeUnit.SECONDS);
        }
    }

    private TraceProjector.Observed projection(TraceProjector.Session session) {
        long until = System.nanoTime()+Duration.ofSeconds(15).toNanos();
        do {
            var result = session.pollOnce();
            if (result.isPresent()) return result.get();
        } while (System.nanoTime()<until);
        throw new AssertionError("Missing trace record");
    }

    private static final String QUERY = "/local/trace/query";

    private String expectedRunId(TemporaryRedis trace) throws Exception {
        try (var observer=trace.connect()) {
            var fields=new Properties();
            fields.load(new java.io.StringReader(observer.info("server")));
            var value=fields.getProperty("run_id");
            assertNotNull(value);
            return value;
        }
    }

    private ServletWebServerApplicationContext queryApp(TemporaryRedis trace,String... extra) throws Exception {
        var verified=TraceConfiguration.verifiedConnections(trace::connect,expectedRunId(trace));
        var args=new ArrayList<>(List.of("--server.address=127.0.0.1","--server.port=0",
                "--rss.push.trace.query-enabled=true"));
        args.addAll(List.of(extra));
        return (ServletWebServerApplicationContext)new SpringApplicationBuilder(RssPushApplication.class)
                .profiles("local-trace")
                .initializers(ctx->ctx.getBeanFactory().registerSingleton("traceRedisConnections",verified))
                .run(args.toArray(String[]::new));
    }

    private JsonNode query(ServletWebServerApplicationContext server,String message,int status) throws Exception {
        return post(server,QUERY,JSON.writeValueAsString(Map.of("messageId",message)),status);
    }

    private record Bounds(long lower,long upper) {
        boolean contains(long time) { return lower<=time && time<=upper; }
    }

    private Bounds expiry(Jedis db,String key) {
        long before = clock(db);
        long ttl = db.pttl(key);
        long after = clock(db);
        assertTrue(ttl>0);
        return new Bounds(before+ttl-1,after+ttl+1);
    }

    private void expiry(Jedis db,String id,long expected) {
        var bounds = TraceTimeline.keys(id).stream().map(k->expiry(db,k)).toList();
        assertTrue(bounds.stream().allMatch(x->x.contains(expected)));
        System.out.printf("CH13 expiry expected=%d bounds=%s%n",expected,bounds);
    }

    private void projected(TraceProjector.Session session,TraceEvent input,long offset,TraceTimeline.Write write) {
        var outcome=projection(session);
        assertEquals(offset,outcome.offset());
        assertEquals(input.eventId(),outcome.eventId());
        assertEquals(write,outcome.write());
        System.out.printf("CH13 project tp=%s offset=%d result=%s%n",outcome.partition(),outcome.offset(),write);
    }

    @Test void orderedProjection() throws Exception {
        try (var kafka=new TemporaryKafka(); var redis=new TemporaryRedis()) {
            kafka.start(1,1);
            kafka.createTraceTopic(2);
            redis.start();
            try (var server=queryApp(redis); var db=redis.connect()) {
                String message=id(), rejected=id(), unknown=id(), group=TraceProjector.GROUP+"-"+id();
                for (var i : List.of(message,rejected,unknown)) addTraceKeys(redis,i);
                var tp=tracePartition(0);
                String unstarted=TraceProjector.GROUP+"-"+id();
                String wrongIdentityGroup=TraceProjector.GROUP+"-"+id();
                initial(kafka,group,Map.of(tp,0L,tracePartition(1),0L));
                initial(kafka,wrongIdentityGroup,Map.of(tp,0L,tracePartition(1),0L));
                long time=clock(db);
                var attempt=UUID.randomUUID();
                var complete=event(message,attempt,TraceEvent.Stage.CHANNEL,TraceEvent.Status.MOCK_ACCEPTED,time,2);
                var earlier=event(message,attempt,TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED,time,1);
                var limited=event(rejected,UUID.randomUUID(),TraceEvent.Stage.RULE,TraceEvent.Status.DAILY_LIMITED,time,1);
                var uncertain=event(unknown,UUID.randomUUID(),TraceEvent.Stage.CHANNEL,TraceEvent.Status.UNKNOWN,time,1);
                var reused=new TraceEvent(1,complete.eventId(),unknown,TraceEvent.Kind.CONSUME,uncertain.attemptId(),
                        uncertain.stage(),uncertain.status(),time,2);
                var contradiction=event(message,attempt,TraceEvent.Stage.CHANNEL,TraceEvent.Status.FAILED,time,3);
                var conflict=new TraceEvent(1,complete.eventId(),message,TraceEvent.Kind.CONSUME,attempt,
                        TraceEvent.Stage.CHANNEL,TraceEvent.Status.UNKNOWN,time,2);
                var timeline=server.getBean(TraceTimeline.class);
                assertEquals(0,sendEvent(kafka,complete,0).offset());
                String correct=expectedRunId(redis);
                String other=(correct.startsWith("0")?"1":"0")+correct.substring(1);
                var wrong=new TraceTimeline(TraceConfiguration.verifiedConnections(redis::connect,other));
                try (var denied=new TraceProjector(kafka.address(),wrongIdentityGroup,wrong).session()) {
                    var error=assertThrows(IllegalStateException.class,()->projection(denied));
                    assertEquals("Trace Redis identity not verified",error.getMessage());
                    assertEquals(0,denied.pending().orElseThrow().offset());
                    assertEquals(0,committed(kafka,wrongIdentityGroup,tp));
                }
                assertThrows(IllegalStateException.class,()->wrong.read(message));
                assertTrue(TraceTimeline.keys(message).stream().noneMatch(db::exists));
                var projector=new TraceProjector(kafka.address(),group,timeline);
                try (var session=projector.session()) {
                    var input=List.of(complete,earlier,complete,limited,uncertain,reused,contradiction);
                    for (int i=0;i<input.size();i++) {
                        var e=input.get(i);
                        if (i!=0) assertEquals(i,sendEvent(kafka,e,0).offset());
                        projected(session,e,i,i==2 ? TraceTimeline.Write.DUPLICATE : TraceTimeline.Write.NEW);
                        assertEquals(i+1,committed(kafka,group,tp));
                        if (i<3) {
                            var seen=query(server,message,200).path("attempts").get(0);
                            assertEquals("MOCK_ACCEPTED",seen.path("channel").asText());
                            if (i==0) System.out.println("CH13 identity actual INFO verified: correct projected and queried; wrong Admin=0 keys absent");
                            assertEquals(i==0 ? 1 : 2,seen.path("nodes").size());
                            if (i>0) assertEquals("CONSUMED",seen.path("nodes").get(0).path("stage").asText());
                            expiry(db,message,time+TraceEvent.RETENTION_MS);
                            var keys=TraceTimeline.keys(message);
                            assertEquals(i==0 ? 1 : 2,db.zcard(keys.get(0)));
                            assertEquals(db.zcard(keys.get(0)),db.hlen(keys.get(1)));
                        }
                    }
                    var filtered=query(server,rejected,200).path("attempts").get(0);
                    assertEquals("NOT_OBSERVED",filtered.path("channel").asText());
                    assertEquals("DAILY_LIMITED",filtered.path("nodes").get(0).path("status").asText());
                    assertEquals("UNKNOWN",query(server,unknown,200).path("attempts").get(0).path("channel").asText());
                    var conflicted=query(server,message,200).path("attempts").get(0);
                    assertEquals("CONFLICT",conflicted.path("channel").asText());
                    assertEquals("CONFLICT",conflicted.path("evidence").asText());
                    assertEquals("CHANNEL",conflicted.path("conflictingStages").get(0).asText());
                    var keys=TraceTimeline.keys(message);
                    var index=db.zrangeWithScores(keys.get(0),0,-1);
                    var detail=db.hgetAll(keys.get(1));
                    assertEquals(7,sendEvent(kafka,conflict,0).offset());
                    assertThrows(redis.clients.jedis.exceptions.JedisDataException.class,()->projection(session));
                    assertEquals(7,committed(kafka,group,tp));
                    assertEquals(index,db.zrangeWithScores(keys.get(0),0,-1));
                    assertEquals(detail,db.hgetAll(keys.get(1)));
                    expiry(db,message,time+TraceEvent.RETENTION_MS);
                    assertThrows(IllegalStateException.class,session::pollOnce);
                    System.out.println("CH13 ordered unique=2 channels success/filter/unknown=MOCK_ACCEPTED/NOT_OBSERVED/UNKNOWN conflict Admin=7");
                }
                try (var empty=new TraceProjector(kafka.address(),unstarted,timeline).session()) {
                    assertThrows(org.apache.kafka.clients.consumer.NoOffsetForPartitionException.class,()->projection(empty));
                }
                for (String fault : List.of("missing","wrong-type","mismatch","deadline","future")) {
                    String broken=id();
                    addTraceKeys(redis,broken);
                    long at=clock(db);
                    var observed=event(broken,UUID.randomUUID(),TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED,at,1);
                    var keys=TraceTimeline.keys(broken);
                    if (!fault.equals("future")) {
                        assertEquals(TraceTimeline.Write.NEW,timeline.project(observed));
                        switch (fault) {
                            case "missing" -> db.del(keys.get(1));
                            case "wrong-type" -> db.set(keys.get(1),"bad");
                            case "mismatch" -> db.zadd(keys.get(0),at-1,observed.eventId().toString());
                            case "deadline" -> db.pexpire(keys.get(1),1000000);
                        }
                        assertEquals("TRACE_UNAVAILABLE",query(server,broken,503).path("evidence").asText());
                    }
                    var event=event(broken,observed.attemptId(),TraceEvent.Stage.RULE,TraceEvent.Status.ALLOWED,
                            fault.equals("future") ? at+60000 : at,2);
                    String faultGroup=TraceProjector.GROUP+"-"+id();
                    var boundary=end(kafka);
                    initial(kafka,faultGroup,boundary);
                    var metadata=sendEvent(kafka,event,1);
                    assertEquals(boundary.get(tracePartition(1)),metadata.offset());
                    var before=keys.stream().map(db::dump).toList();
                    try (var failed=new TraceProjector(kafka.address(),faultGroup,timeline).session()) {
                        assertThrows(redis.clients.jedis.exceptions.JedisDataException.class,()->projection(failed));
                        assertEquals(metadata.offset(),committed(kafka,faultGroup,tracePartition(1)));
                    }
                    for (int i=0;i<keys.size();i++) assertArrayEquals(before.get(i),db.dump(keys.get(i)));
                    System.out.printf("CH13 corruption case=%s unchanged=true group Admin=%d%n",fault,metadata.offset());
                }
            }
        }
    }

    @Test void retention() throws Exception {
        try (var redis=new TemporaryRedis()) {
            redis.start();
            try (var server=queryApp(redis); var db=redis.connect()) {
                var timeline=server.getBean(TraceTimeline.class);
                String message=id();
                addTraceKeys(redis,message);
                long at=clock(db);
                var attempt=UUID.randomUUID();
                var old=event(message,attempt,TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED,
                        at-TraceEvent.RETENTION_MS+10000,1);
                var recent=event(message,attempt,TraceEvent.Stage.CHANNEL,TraceEvent.Status.MOCK_ACCEPTED,at,2);
                assertEquals(TraceTimeline.Write.NEW,timeline.project(old));
                assertEquals(TraceTimeline.Write.NEW,timeline.project(recent));
                var keys=TraceTimeline.keys(message);
                assertEquals(2,query(server,message,200).path("attempts").get(0).path("nodes").size());
                expiry(db,message,at+TraceEvent.RETENTION_MS);
                long expires=old.occurredAtMs()+TraceEvent.RETENTION_MS;
                while (clock(db)<expires) Thread.sleep(40);
                assertEquals(1,query(server,message,200).path("attempts").get(0).path("nodes").size());
                assertEquals(2,db.zcard(keys.get(0)));
                assertEquals(2,db.hlen(keys.get(1)));
                assertEquals(TraceTimeline.Write.EXPIRED,timeline.project(old));
                expiry(db,message,at+TraceEvent.RETENTION_MS);
                var next=event(message,attempt,TraceEvent.Stage.WRITEBACK,TraceEvent.Status.COMPLETED,clock(db),3);
                assertEquals(TraceTimeline.Write.NEW,timeline.project(next));
                assertNull(db.zscore(keys.get(0),old.eventId().toString()));
                assertFalse(db.hexists(keys.get(1),old.eventId().toString()));
                expiry(db,message,next.occurredAtMs()+TraceEvent.RETENTION_MS);
                System.out.println("CH13 retention fresh/over-boundary 2/1; physical old retained until next write");

                // Drive exact boundary and capacity cases through the approved Lua using one verified connection.
                String script=new org.springframework.core.io.ClassPathResource("trace/trace-timeline.lua")
                        .getContentAsString(java.nio.charset.StandardCharsets.UTF_8);
                String capacity=id();
                addTraceKeys(redis,capacity);
                long ref=clock(db);
                var cap=TraceTimeline.keys(capacity);
                var start=event(capacity,attempt,TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED,
                        ref-TraceEvent.RETENTION_MS+30000,1);
                assertEquals("NEW",db.eval(script,cap,List.of("WRITE",capacity,JSON.writeValueAsString(start))));
                for (int i=1;i<512;i++) {
                    var e=event(capacity,attempt,TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED,ref,i+1);
                    assertEquals("NEW",db.eval(script,cap,List.of("WRITE",capacity,JSON.writeValueAsString(e))));
                }
                assertEquals(512,db.zcard(cap.get(0)));
                assertEquals(512,db.hlen(cap.get(1)));
                assertEquals("DUPLICATE",db.eval(script,cap,List.of("WRITE",capacity,JSON.writeValueAsString(start))));
                var extra=event(capacity,attempt,TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED,ref,513);
                var encoded=JSON.writeValueAsString(extra);
                assertThrows(redis.clients.jedis.exceptions.JedisDataException.class,
                        ()->db.eval(script,cap,List.of("WRITE",capacity,encoded,Long.toString(ref+29999))));
                assertNull(db.zscore(cap.get(0),extra.eventId().toString()));
                assertEquals(512,db.zcard(cap.get(0)));
                assertEquals(512,db.hlen(cap.get(1)));
                expiry(db,capacity,ref+TraceEvent.RETENTION_MS);
                assertEquals("NEW",db.eval(script,cap,List.of("WRITE",capacity,encoded,Long.toString(ref+30000))));
                assertEquals(512,db.zcard(cap.get(0)));
                assertEquals(512,db.hlen(cap.get(1)));
                assertNull(db.zscore(cap.get(0),start.eventId().toString()));
                assertFalse(db.hexists(cap.get(1),start.eventId().toString()));
                String future=id();
                addTraceKeys(redis,future);
                var futureKeys=TraceTimeline.keys(future);
                for (long delta : new long[]{30000,30001}) {
                    var e=event(future,attempt,TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED,ref+delta,1);
                    var args=List.of("WRITE",future,JSON.writeValueAsString(e),Long.toString(ref));
                    if (delta==30000) assertEquals("NEW",db.eval(script,futureKeys,args));
                    else assertThrows(redis.clients.jedis.exceptions.JedisDataException.class,
                            ()->db.eval(script,futureKeys,args));
                }
                expiry(db,future,ref+30000+TraceEvent.RETENTION_MS);
                System.out.println("CH13 capacity 512 duplicate=0 overflow=no-write expired-slot=accepted future +30000/+30001=accept/reject");
            }
        }
    }


    private void registerDelivery(TemporaryRedis redis,String id,String to) throws Exception {
        var msg=new com.rssaustin.common.model.PushMessage(1,id,1,to,
                com.rssaustin.common.enums.ChannelType.EMAIL,MessageType.REALTIME,"sample","body",1);
        for (var key : DeliveryStoreIT.keys(msg,System.currentTimeMillis())) redis.register(key);
    }

    @Test void projectionRecovery() throws Exception {
        try (var kafka=new TemporaryKafka(); var businessRedis=new TemporaryRedis(); var traceRedis=new TemporaryRedis()) {
            kafka.start(1,1);
            kafka.createTraceTopic(1);
            businessRedis.start();
            traceRedis.start();
            try (var watch=traceRedis.connect(); var businessWatch=businessRedis.connect()) {
                assertNotEquals(watch.info("server").lines().filter(s->s.startsWith("run_id:")).findFirst(),
                        businessWatch.info("server").lines().filter(s->s.startsWith("run_id:")).findFirst());
                String message=id(), group=TraceProjector.GROUP+"-"+id();
                var tp=tracePartition(0);
                initial(kafka,group,Map.of(tp,0L));
                addTraceKeys(traceRedis,message);
                var record=event(message,UUID.randomUUID(),TraceEvent.Stage.CONSUMED,
                        TraceEvent.Status.OBSERVED,clock(watch),1);
                var metadata=sendEvent(kafka,record,0);
                assertEquals(0,metadata.offset());
                var killed=new java.util.concurrent.atomic.AtomicLong();
                var broken=new TraceTimeline(()->{
                    var connection=traceRedis.connect();
                    long target=connection.clientId();
                    assertNotEquals(watch.clientId(),target);
                    assertTrue(killed.compareAndSet(0,target));
                    assertEquals(1,watch.clientKill(new redis.clients.jedis.params.ClientKillParams().id(Long.toString(target))));
                    assertTrue(watch.clientList().lines().noneMatch(s->s.startsWith("id="+target+" ")));
                    return connection;
                });
                try (var failed=new TraceProjector(kafka.address(),group,broken).session()) {
                    assertThrows(redis.clients.jedis.exceptions.JedisConnectionException.class,()->projection(failed));
                    var pending=failed.pending().orElseThrow();
                    assertEquals(tp,pending.partition());
                    assertEquals(metadata.offset(),pending.offset());
                    assertEquals(record.eventId(),pending.eventId());
                    assertEquals(0,committed(kafka,group,tp));
                }
                assertTrue(killed.get()>0);
                assertTrue(TraceTimeline.keys(message).stream().noneMatch(watch::exists));
                String businessId=id(), to="while-projection-down@example.invalid";
                String businessGroup="rss.push.email.realtime-"+id();
                registerDelivery(businessRedis,businessId,to);
                initial(kafka,businessGroup,Map.of(business(),0L));
                try (var live=app(kafka,businessRedis,"SUCCESS",kafka.address())) {
                    var mock=live.getBean(LocalMockTransport.class);
                    var route=new ConsumerRoute(MessageType.REALTIME,GroupProbe.RT,businessGroup);
                    accepted(live,businessId,to);
                    try (var c=new PartitionConsumer(kafka.address(),live.getBean(LocalListenerFactory.class).create(route))) {
                        assertInstanceOf(HandlerResult.Completed.class,poll(c).result());
                    }
                    assertEquals(1,committed(kafka,businessGroup,business()));
                    assertEquals(DeliveryStore.State.COMPLETED,live.getBean(DeliveryStore.class).status(businessId).state());
                    assertEquals(1,mock.attempts(businessId).size());
                    assertEquals(0,committed(kafka,group,tp));
                    flushed(live.getBean(KafkaTracePublisher.class),6);
                    var timeline=new TraceTimeline(traceRedis::connect);
                    try (var recovered=new TraceProjector(kafka.address(),group,timeline).session()) {
                        projected(recovered,record,metadata.offset(),TraceTimeline.Write.NEW);
                        assertEquals(1,committed(kafka,group,tp));
                    }
                    assertEquals(1,timeline.read(message).attempts().get(0).nodes().size());
                    assertEquals(1,mock.attempts(businessId).size());
                    assertEquals(1,committed(kafka,businessGroup,business()));
                    System.out.printf("CH13 redis disconnect CLIENT ID=%d actual poll=%s@0 twice, trace Admin 0->1, business Admin/Mock=1/1 before and after%n",
                            killed.get(),tp);
                }
                String saved=id(), savedGroup=TraceProjector.GROUP+"-"+id();
                addTraceKeys(traceRedis,saved);
                var cursor=end(kafka);
                initial(kafka,savedGroup,cursor);
                var observed=event(saved,UUID.randomUUID(),TraceEvent.Stage.CONSUMED,
                        TraceEvent.Status.OBSERVED,clock(watch),1);
                long offset=sendEvent(kafka,observed,0).offset();
                var timeline=new TraceTimeline(traceRedis::connect);
                var lost=org.mockito.Mockito.spy(timeline);
                org.mockito.Mockito.doAnswer(c->{
                    assertEquals(TraceTimeline.Write.NEW,c.callRealMethod());
                    throw new IllegalStateException("Test cut after Redis confirmation");
                }).when(lost).project(observed);
                try (var session=new TraceProjector(kafka.address(),savedGroup,lost).session()) {
                    assertThrows(IllegalStateException.class,()->projection(session));
                    var pending=session.pending().orElseThrow();
                    assertEquals(tp,pending.partition());
                    assertEquals(offset,pending.offset());
                    assertEquals(observed.eventId(),pending.eventId());
                    assertEquals(offset,committed(kafka,savedGroup,tp));
                    assertEquals(1,timeline.read(saved).attempts().get(0).nodes().size());
                }
                long deadline=observed.occurredAtMs()+TraceEvent.RETENTION_MS;
                expiry(watch,saved,deadline);
                try (var again=new TraceProjector(kafka.address(),savedGroup,timeline).session()) {
                    projected(again,observed,offset,TraceTimeline.Write.DUPLICATE);
                    assertEquals(offset+1,committed(kafka,savedGroup,tp));
                }
                expiry(watch,saved,deadline);
                System.out.printf("CH13 confirmed-before-commit actual poll=%s@%d twice, Admin %d->%d TTL unchanged%n",
                        tp,offset,offset,offset+1);
            }
        }
    }


    @Test void boundaryAndRejectedReplay() throws Exception {
        try (var kafka=new TemporaryKafka(); var businessRedis=new TemporaryRedis(); var trace=new TemporaryRedis()) {
            kafka.start(1,1);
            kafka.createTraceTopic(1);
            businessRedis.start();
            trace.start();
            var start=end(kafka);
            String allowed=id(), rejected=id(), to="trace-rejection@example.invalid";
            registerDelivery(businessRedis,allowed,to);
            businessRedis.register(DeliveryStoreIT.keys(new com.rssaustin.common.model.PushMessage(1,rejected,1,to,
                    com.rssaustin.common.enums.ChannelType.EMAIL,MessageType.REALTIME,"sample","body",1),
                    System.currentTimeMillis()).get(2));
            String group="rss.push.email.realtime-"+id();
            initial(kafka,group,Map.of(business(),0L));
            try (var business=app(kafka,businessRedis,"SUCCESS",kafka.address()); var watch=businessRedis.connect()) {
                var route=new ConsumerRoute(MessageType.REALTIME,GroupProbe.RT,group);
                var mock=business.getBean(LocalMockTransport.class);
                try (var c=new PartitionConsumer(kafka.address(),business.getBean(LocalListenerFactory.class).create(route))) {
                    accepted(business,allowed,to);
                    assertInstanceOf(HandlerResult.Completed.class,poll(c).result());
                    accepted(business,rejected,to);
                    assertEquals(new HandlerResult.Rejected("DAILY_LIMITED"),poll(c).result());
                    var m=new com.rssaustin.common.model.PushMessage(1,allowed,1,to,
                            com.rssaustin.common.enums.ChannelType.EMAIL,MessageType.REALTIME,"sample","body",1);
                    assertEquals(1,watch.del(DeliveryStoreIT.keys(m,System.currentTimeMillis()).get(1)));
                    accepted(business,rejected,to);
                    assertEquals(new HandlerResult.Rejected("DAILY_LIMITED"),poll(c).result());
                }
                assertEquals(1,mock.attempts(allowed).size());
                assertEquals(0,mock.attempts(rejected).size());
                assertEquals(3,committed(kafka,group,business()));
                flushed(business.getBean(KafkaTracePublisher.class),12);
            }
            var finish=end(kafka);
            var count=interval(kafka,start,finish);
            var rejectedEvents=count.stream().filter(e->e.path("messageId").asText().equals(rejected)).toList();
            assertEquals(6,rejectedEvents.size());
            assertTrue(rejectedEvents.stream().noneMatch(e->e.path("stage").asText().equals("CHANNEL")));
            assertEquals(2,rejectedEvents.stream().filter(e->e.path("stage").asText().equals("RULE"))
                    .filter(e->e.path("status").asText().equals("DAILY_LIMITED")).map(e->e.path("attemptId").asText())
                    .distinct().count());
            System.out.println("CH13 rejected replay attempt count=2 same rule DAILY_LIMITED, quota released, no channel, Mock=0, business Admin=3");

            try (var watch=trace.connect()) {
                String capped=id();
                addTraceKeys(trace,capped);
                var keys=TraceTimeline.keys(capped);
                String script=new org.springframework.core.io.ClassPathResource("trace/trace-timeline.lua")
                        .getContentAsString(java.nio.charset.StandardCharsets.UTF_8);
                long now=clock(watch);
                var attempt=UUID.randomUUID();
                for (int i=1;i<=512;i++) {
                    var next=event(capped,attempt,TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED,now,i);
                    assertEquals("NEW",watch.eval(script,keys,List.of("WRITE",capped,JSON.writeValueAsString(next))));
                }
                var bad=event(capped,attempt,TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED,now,513);
                String testGroup=TraceProjector.GROUP+"-"+id();
                initial(kafka,testGroup,finish);
                long offset=sendEvent(kafka,bad,0).offset();
                assertEquals(finish.get(tracePartition(0)),offset);
                try (var p=new TraceProjector(kafka.address(),testGroup,new TraceTimeline(trace::connect)).session()) {
                    assertThrows(redis.clients.jedis.exceptions.JedisDataException.class,()->projection(p));
                    var read=p.pending().orElseThrow();
                    assertEquals(offset,read.offset());
                    assertEquals(bad.eventId(),read.eventId());
                    assertEquals(offset,committed(kafka,testGroup,tracePartition(0)));
                }
                assertEquals(512,watch.zcard(keys.get(0)));
                assertEquals(512,watch.hlen(keys.get(1)));
                assertFalse(watch.hexists(keys.get(1),bad.eventId().toString()));
                expiry(watch,capped,now+TraceEvent.RETENTION_MS);
                System.out.printf("CH13 capacity Kafka offset=%d Admin=%d entries=512 overflow absent%n",offset,offset);
            }
        }
    }

    @Test void publishIsolation() throws Exception {
        try (var kafka=new TemporaryKafka(); var redis=new TemporaryRedis(); var trace=new TemporaryRedis();
             var blocked=new java.net.ServerSocket(0,1,java.net.InetAddress.getByName("127.0.0.1"))) {
            kafka.start(1,1);
            kafka.createTraceTopic(2);
            redis.start();
            trace.start();
            int port=blocked.getLocalPort();
            assertFalse(Set.of(19092,6379).contains(port));
            String blackhole="127.0.0.1:"+port;
            var start=end(kafka);
            String first=id(), second=id();
            String to1="trace-partial@example.invalid", to2="trace-blind@example.invalid";
            addTraceKeys(trace,first);
            addTraceKeys(trace,second);
            registerDelivery(redis,first,to1);
            registerDelivery(redis,second,to2);
            try (var healthy=app(kafka,redis,"SUCCESS",kafka.address())) {
                accepted(healthy,first,to1);
                flushed(healthy.getBean(KafkaTracePublisher.class),1);
            }
            var prefix=end(kafka);
            String group="rss.push.email.realtime-"+id();
            initial(kafka,group,Map.of(business(),0L));
            try (var live=app(kafka,redis,"SUCCESS",blackhole)) {
                accepted(live,second,to2);
                var route=new ConsumerRoute(MessageType.REALTIME,GroupProbe.RT,group);
                try (var c=new PartitionConsumer(kafka.address(),live.getBean(LocalListenerFactory.class).create(route))) {
                    assertInstanceOf(HandlerResult.Completed.class,poll(c).result());
                    assertInstanceOf(HandlerResult.Completed.class,poll(c).result());
                }
                assertEquals(2,committed(kafka,group,business()));
                var mock=live.getBean(LocalMockTransport.class);
                assertEquals(1,mock.attempts(first).size());
                assertEquals(1,mock.attempts(second).size());
                var publisher=live.getBean(KafkaTracePublisher.class);
                long until=System.nanoTime()+Duration.ofSeconds(25).toNanos();
                while (publisher.counts().dropped()<11 && System.nanoTime()<until) Thread.sleep(50);
                assertEquals(11,publisher.counts().dropped());
                assertEquals(0,publisher.counts().confirmed());
            }
            var finish=end(kafka);
            assertEquals(prefix,finish);
            assertTrue(interval(kafka,prefix,finish).isEmpty());
            var observed=interval(kafka,start,finish);
            assertEquals(1,observed.size());
            assertEquals("ACCEPTED",observed.get(0).path("status").asText());
            var tg=TraceProjector.GROUP+"-"+id();
            initial(kafka,tg,start);
            try (var query=queryApp(trace);
                 var projector=new TraceProjector(kafka.address(),tg,query.getBean(TraceTimeline.class)).session()) {
                projection(projector);
                var saw=query(query,first,200).path("attempts").get(0);
                assertEquals("NOT_OBSERVED",saw.path("channel").asText());
                assertEquals("NO_VISIBLE_RECORDS",query(query,second,200).path("evidence").asText());
            }
            System.out.printf("CH13 unavailable publisher controlled port=%d no Broker, healthy topic prefix unchanged; dropped=11 HTTP=202 business Admin=2 Mock=1/1%n",port);
        }
    }

    @Test void realEvents() throws Exception {
        try (var kafka = new TemporaryKafka(); var redis = new TemporaryRedis(); var trace = new TemporaryRedis()) {
            kafka.start(1,1);
            kafka.createTraceTopic(2);
            redis.start();
            var start = end(kafka);
            String accepted = id(), filtered = id(), unknown = id();
            String group = "rss.push.email.realtime-"+id();
            var route = new ConsumerRoute(MessageType.REALTIME,GroupProbe.RT,group);
            initial(kafka,group, Map.of(business(),0L));
            String to = "trace-success@example.invalid";
            try (var app = app(kafka,redis,"SUCCESS",kafka.address())) {
                for (String id : List.of(accepted,filtered)) {
                    var msg = new com.rssaustin.common.model.PushMessage(1,id,1,to,
                            com.rssaustin.common.enums.ChannelType.EMAIL,MessageType.REALTIME,"sample","body",1);
                    for (String key : new HashSet<>(DeliveryStoreIT.keys(msg,System.currentTimeMillis()))) {
                        if (id.equals(filtered) && !key.startsWith("rss:email:id:")) continue;
                        redis.register(key);
                    }
                }
                var factory = app.getBean(LocalListenerFactory.class);
                var mock = app.getBean(LocalMockTransport.class);
                try (var consumer = new PartitionConsumer(kafka.address(),factory.create(route))) {
                    accepted(app,accepted,to);
                    assertInstanceOf(HandlerResult.Completed.class,poll(consumer).result());
                    accepted(app,filtered,to);
                    assertInstanceOf(HandlerResult.Rejected.class,poll(consumer).result());
                    accepted(app,accepted,to);
                    assertInstanceOf(HandlerResult.Completed.class,poll(consumer).result());
                }
                assertEquals(3,committed(kafka,group,business()));
                assertEquals(1,mock.attempts(accepted).size());
                assertEquals(0,mock.attempts(filtered).size());
                flushed(app.getBean(KafkaTracePublisher.class),12);
            }
            try (var app = app(kafka,redis,"TIMEOUT",kafka.address())) {
                to = "trace-unknown@example.invalid";
                var msg = new com.rssaustin.common.model.PushMessage(1,unknown,1,to,
                        com.rssaustin.common.enums.ChannelType.EMAIL,MessageType.REALTIME,"sample","body",1);
                for (String key : DeliveryStoreIT.keys(msg,System.currentTimeMillis())) redis.register(key);
                accepted(app,unknown,to);
                try (var c = new PartitionConsumer(kafka.address(),app.getBean(LocalListenerFactory.class).create(route))) {
                    assertThrows(MailTransport.DeliveryException.class,()->poll(c));
                }
                assertEquals(3,committed(kafka,group,business()));
                assertEquals(1,app.getBean(LocalMockTransport.class).attempts(unknown).size());
                flushed(app.getBean(KafkaTracePublisher.class),6);
            }
            var finish = end(kafka);
            var observed = interval(kafka,start,finish);
            assertEquals(18,observed.size());
            var sent = observed.stream().filter(e -> e.path("messageId").asText().equals(accepted)).toList();
            assertEquals(2,sent.stream().filter(e->e.path("attemptKind").asText().equals("CONSUME"))
                    .map(e->e.path("attemptId").asText()).distinct().count());
            assertEquals(1,sent.stream().filter(e->e.path("status").asText().equals("MOCK_ACCEPTED")).count());
            var denied = observed.stream().filter(e -> e.path("messageId").asText().equals(filtered)).toList();
            assertEquals(3,denied.size());
            assertTrue(denied.stream().noneMatch(e->e.path("stage").asText().equals("CHANNEL")));
            assertTrue(observed.stream().anyMatch(e->e.path("messageId").asText().equals(unknown)
                    && e.path("stage").asText().equals("CHANNEL") && e.path("status").asText().equals("UNKNOWN")));
            trace.start();
            assertEquals(18,observed.stream().map(e->e.path("eventId").asText()).distinct().count());
            for (var key : List.of(accepted,filtered,unknown)) addTraceKeys(trace,key);
            String traceGroup = TraceProjector.GROUP+"-"+id();
            initial(kafka,traceGroup,start);
            try (var query=queryApp(trace,"--rss.push.trace.projector-enabled=true",
                    "--rss.push.trace.bootstrap-servers="+kafka.address(),"--rss.push.trace.group="+traceGroup)) {
                assertNotNull(query.getBean(TraceProjector.class));
                long until=System.nanoTime()+Duration.ofSeconds(40).toNanos();
                while (true) {
                    boolean ready=true;
                    for (var tp : finish.keySet()) ready &= finish.get(tp)==committed(kafka,traceGroup,tp);
                    if (ready) break;
                    assertTrue(System.nanoTime()<until,"Configured trace projector did not exhaust the interval");
                    Thread.sleep(50);
                }
                var actualIds = new HashSet<String>();
                int[] expectedAttempts = {4,2,2};
                String[] expectedChannel = {"MOCK_ACCEPTED","NOT_OBSERVED","UNKNOWN"};
                var samples = List.of(accepted,filtered,unknown);
                for (int i=0;i<samples.size();i++) {
                    String id = samples.get(i);
                    var view = query(query,id,200).path("attempts");
                    assertEquals(expectedAttempts[i],view.size());
                    var seen=new HashSet<String>();
                    boolean channel=false;
                    for (var attempt : view) {
                        seen.add(attempt.path("attemptId").asText());
                        channel |= attempt.path("kind").asText().equals("CONSUME")
                                && expectedChannel[i].equals(attempt.path("channel").asText());
                        for (var node : attempt.path("nodes")) assertTrue(actualIds.add(node.path("eventId").asText()));
                    }
                    assertTrue(channel);
                    assertEquals(new HashSet<>(observed.stream().filter(e->e.path("messageId").asText().equals(id))
                            .map(e->e.path("attemptId").asText()).toList()),seen);
                }
                assertEquals(new HashSet<>(observed.stream().map(e->e.path("eventId").asText()).toList()),actualIds);
                for (var tp : finish.keySet()) assertEquals(finish.get(tp),committed(kafka,traceGroup,tp));
                System.out.printf("CH13 realEvents API=4 Mock accepted/filtered/unknown=1/0/1 business Admin=3 trace Admin=%s query attempts=4/2/2%n",finish);
            }
        }
    }
}
