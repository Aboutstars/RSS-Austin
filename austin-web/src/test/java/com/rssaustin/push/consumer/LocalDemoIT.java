package com.rssaustin.push.consumer;

import com.fasterxml.jackson.databind.*;
import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.RssPushApplication;
import com.rssaustin.push.handler.HandlerResult;
import com.rssaustin.push.mail.*;
import com.rssaustin.push.rule.*;
import com.rssaustin.push.trace.*;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import redis.clients.jedis.Jedis;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

class LocalDemoIT {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TopicPartition BUSINESS = new TopicPartition(GroupProbe.RT,0);
    private static final TopicPartition TRACE = new TopicPartition(KafkaTracePublisher.TOPIC,0);
    private static final ZoneId SHANGHAI = ZoneId.of("Asia/Shanghai");
    private static final long WINDOW = 300000;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
    private final List<Owned> owned = new CopyOnWriteArrayList<>();
    private final Set<String> declaredBusiness = new HashSet<>();
    private final Set<String> declaredTrace = new HashSet<>();
    private final Map<String,Set<String>> history = new HashMap<>();
    private final List<Map<String,Object>> summary = new ArrayList<>();
    private String run, businessGroup, traceGroup, phase = "startup";
    private Path output;
    private TemporaryKafka kafka;
    private TemporaryRedis business, trace;
    private LocalDate day;
    private long nextMidnight;
    private long firstScore = -1;
    private Map<String,Double> firstWindow;
    private UUID firstAttempt;

    private record Owned(String role, Path directory, Process process, Instant started,
                         String endpoint, String identity, Integer controllerPort) {
        Map<String,Object> evidence() {
            var row=new LinkedHashMap<String,Object>();
            row.put("role",role);
            row.put("directory",directory.toString());
            row.put("pid",process.pid());
            row.put("startedUtc",started.toString());
            row.put("endpoint",endpoint);
            row.put("identity",identity);
            row.put("controllerPort",controllerPort);
            row.put("alive",process.isAlive());
            return row;
        }
    }

    private static final class StopRequested extends RuntimeException {
        StopRequested() { super("This run observed stop.request"); }
    }

    @Test void runFourCases() throws Exception {
        run = Objects.requireNonNull(System.getenv("RSS_DEMO_RUN_ID"),"Start from Invoke-Demo.ps1");
        assertEquals(run,UUID.fromString(run).toString());
        Path root = Path.of("").toRealPath().getParent();
        Path evidence = root.resolve("docs/ch14/evidence").toRealPath();
        output = evidence.resolve(run);
        assertEquals(output,output.toRealPath());
        assertFalse(Files.isSymbolicLink(output));
        businessGroup = "rss.push.email.realtime-"+run;
        traceGroup = TraceProjector.GROUP+"-"+run;
        var hook = new Thread(() -> {
            for (var child : owned) if (child.process().isAlive()) child.process().destroy();
        },"ch14-owned-stop");
        Runtime.getRuntime().addShutdownHook(hook);
        Throwable failure = null;
        boolean passed = false;
        try {
            exercise();
            passed = true;
        } catch (Throwable error) {
            failure = error;
        } finally {
            Runtime.getRuntime().removeShutdownHook(hook);
            boolean stopped = failure instanceof StopRequested;
            boolean closed = owned.stream().noneMatch(x->x.process().isAlive())
                    && (failure == null || failure.getSuppressed().length == 0) && !phase.equals("closing");
            if (passed) assertTrue(closed,"Owned process remains active");
            write("live.json",owned.stream().map(Owned::evidence).toList());
            var details = new LinkedHashMap<String,Object>();
            details.put("runId",run);
            details.put("phase",phase);
            details.put("businessGroup",businessGroup);
            details.put("traceGroup",traceGroup);
            details.put("assertionsPassed",passed);
            details.put("cleanupComplete",closed);
            details.put("stopObserved",stopped);
            details.put("failureClass",failure == null ? null : failure.getClass().getSimpleName());
            details.put("resources",owned.stream().map(Owned::evidence).toList());
            write("execution.json",details);
            writeResults();
            System.out.printf("CH14 completedCases=%d stopObserved=%s phase=%s cleanup=%s%n",summary.size(),stopped,phase,closed);
        }
        if (failure instanceof Exception error) throw error;
        if (failure instanceof Error error) throw error;
    }

    private void exercise() throws Exception {
        checkpoint("before startup");
        String beforeClose;
        try (var broker = new TemporaryKafka(Path.of(System.getenv("RSS_DEMO_KAFKA_HOME")));
             var delivery = new TemporaryRedis(Path.of(System.getenv("RSS_DEMO_REDIS_SERVER")));
             var timeline = new TemporaryRedis(Path.of(System.getenv("RSS_DEMO_REDIS_SERVER")))) {
            kafka=broker;
            business=delivery;
            trace=timeline;
            startOwned("kafka",()->broker.start(1,1),broker::process,broker.directory(),
                    broker.address(),broker::clusterId,broker.controllerPort());
            checkpoint("broker ready");
            broker.createTraceTopic(1);
            startOwned("business Redis",delivery::start,delivery::process,delivery.directory(),
                    delivery.address(),delivery::runId,null);
            checkpoint("business Redis ready");
            startOwned("trace Redis",timeline::start,timeline::process,timeline.directory(),
                    timeline.address(),timeline::runId,null);
            checkpoint("trace Redis ready");
            assertNotEquals(delivery.runId(),timeline.runId());
            initialize(businessGroup,BUSINESS);
            initialize(traceGroup,TRACE);
            assertEquals(0,committed(businessGroup,BUSINESS));
            assertEquals(0,committed(traceGroup,TRACE));
            try (var watch = business.connect()) {
                long now = clock(watch);
                day = Instant.ofEpochMilli(now).atZone(SHANGHAI).toLocalDate();
                nextMidnight = day.plusDays(1).atStartOfDay(SHANGHAI).toInstant().toEpochMilli();
                assertTrue(nextMidnight-now > WINDOW+120000,"Too near Shanghai midnight; start a fresh run later");
                var a = input("a","same");
                var c = input("c","same");
                var d = input("d","different");
                declare(a,now); declare(c,now); declare(d,now);

                var success = app("SUCCESS");
                var successPublisher = success.getBean(KafkaTracePublisher.class);
                try (success; var consumer = consumer(success)) {
                    String previous = System.getenv("RSS_DEMO_PREVIOUS_ID");
                    if (previous != null && !previous.isEmpty()) {
                        var absent = query(success,previous);
                        assertEquals("NO_VISIBLE_RECORDS",absent.path("evidence").asText());
                        assertTrue(absent.path("attempts").isEmpty());
                        write("comparison.json",Map.of("priorFixtureId",previous,"evidence","NO_VISIBLE_RECORDS"));
                    }
                    step("A",a,watch,success,consumer,0,6,6,1,"COMPLETED");
                    step("B",a,watch,success,consumer,1,3,9,0,"COMPLETED");
                    step("C",c,watch,success,consumer,2,3,12,0,"REJECTED");
                    assertEquals(1,success.getBean(LocalMockTransport.class).attempts(a.messageId()).size());
                }
                assertFalse(successPublisher.counts().inFlight());
                long successBusiness=empty(businessGroup,BUSINESS);
                long successTrace=empty(traceGroup,TRACE);
                assertEquals(3,successBusiness);
                assertEquals(12,successTrace);
                assertEquals(firstWindow,window(watch,DeliveryStoreIT.keys(a,clock(watch)).get(0)));
                write("switch.json",Map.of("businessBefore",3,"traceBefore",12,
                        "businessAfter",successBusiness,"traceAfter",successTrace,"groupsEmpty",true));
                checkpoint("switch to FAILURE");
                var failed = app("FAILURE");
                var failurePublisher = failed.getBean(KafkaTracePublisher.class);
                try (failed; var consumer=consumer(failed)) {
                    assertEquals(3,committed(businessGroup,BUSINESS));
                    assertEquals(12,committed(traceGroup,TRACE));
                    step("D",d,watch,failed,consumer,3,6,6,1,"FAILED");
                }
                assertFalse(failurePublisher.counts().inFlight());
                assertEquals(3,empty(businessGroup,BUSINESS));
                assertEquals(18,empty(traceGroup,TRACE));
                write("after-d.json",Map.of("businessCommittedAfterGroupEmpty",3,"traceCommittedAfterGroupEmpty",18));
            }
            checkpoint("before cleanup");
            beforeClose = phase;
            phase = "closing";
        } catch (Exception | Error failed) {
            if (failed.getSuppressed().length==0 && phase.equals("closing")) phase="cleanup failed";
            throw failed;
        }
        if (beforeClose.equals("before cleanup")) phase = "done";
    }

    @FunctionalInterface private interface Starter { void start() throws Exception; }

    private void startOwned(String role,Starter starter,Supplier<Process> process,Path dir,
                            String endpoint,Supplier<String> identity,Integer controller) throws Exception {
        try {
            starter.start();
        } finally {
            Process child=process.get();
            if (child!=null) {
                var start=child.info().startInstant().orElseGet(Instant::now);
                owned.add(new Owned(role,dir,child,start,endpoint,identity.get(),controller));
                write("live.json",owned.stream().map(Owned::evidence).toList());
                System.out.printf("CH14 owned %s pid=%d endpoint=%s%n",role,child.pid(),endpoint);
            }
        }
    }

    private void checkpoint(String stage) {
        phase=stage;
        if (Files.isRegularFile(output.resolve("stop.request"),LinkOption.NOFOLLOW_LINKS)) throw new StopRequested();
    }

    private PushMessage input(String suffix,String subject) {
        return new PushMessage(1,run+"-"+suffix,1001,"demo-"+run+"@example.invalid",
                ChannelType.EMAIL,MessageType.REALTIME,subject,"demo",1);
    }

    private void declare(PushMessage m,long when) throws Exception {
        for (String key:DeliveryStoreIT.keys(m,when)) if (declaredBusiness.add(key)) business.register(key);
        for (String key:TraceTimeline.keys(m.messageId())) if (declaredTrace.add(key)) trace.register(key);
    }

    private void initialize(String group,TopicPartition tp) throws Exception {
        kafka.verifyIdentity();
        assertTrue(kafka.admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(8,TimeUnit.SECONDS).isEmpty());
        assertEquals(0,offset(tp,OffsetSpec.earliest()));
        assertEquals(0,offset(tp,OffsetSpec.latest()));
        kafka.admin.alterConsumerGroupOffsets(group,Map.of(tp,new OffsetAndMetadata(0))).all().get(8,TimeUnit.SECONDS);
    }

    private ServletWebServerApplicationContext app(String mode) throws Exception {
        kafka.verifyIdentity();
        return (ServletWebServerApplicationContext)new SpringApplicationBuilder(RssPushApplication.class)
                .profiles("local-kafka","local-demo","local-trace")
                .initializers(ctx->{
                    ctx.getBeanFactory().registerSingleton("deliveryRedisConnections",(Supplier<Jedis>)business::connect);
                    ctx.getBeanFactory().registerSingleton("traceRedisConnections",
                            TraceConfiguration.verifiedConnections(trace::connect,trace.runId()));
                }).run("--server.address=127.0.0.1","--server.port=0","--rss.kafka.enabled=true",
                        "--rss.kafka.bootstrap-servers="+kafka.address(),"--rss.push.delivery.enabled=true",
                        "--rss.push.delivery.limit=1","--rss.push.delivery.daily=10",
                        "--rss.push.mail.mock.enabled=true","--rss.push.mail.mock.mode="+mode,
                        "--rss.push.trace.bootstrap-servers="+kafka.address(),"--rss.push.trace.group="+traceGroup,
                        "--rss.push.trace.publish-enabled=true","--rss.push.trace.projector-enabled=true",
                        "--rss.push.trace.query-enabled=true");
    }

    private PartitionConsumer consumer(ServletWebServerApplicationContext app) {
        var route=new ConsumerRoute(MessageType.REALTIME,GroupProbe.RT,businessGroup);
        return new PartitionConsumer(kafka.address(),app.getBean(LocalListenerFactory.class).create(route));
    }

    private void step(String name,PushMessage expected,Jedis db,ServletWebServerApplicationContext app,PartitionConsumer c,
                      long n,int events,int confirmed,int increment,String state) throws Exception {
        checkpoint("before "+name);
        long now=clock(db);
        assertTrue(now<nextMidnight && Instant.ofEpochMilli(now).atZone(SHANGHAI).toLocalDate().equals(day));
        if (name.equals("C")) assertTrue(firstScore>=0 && now-firstScore<WINDOW,"C is outside A content window");
        var keys=DeliveryStoreIT.keys(expected,now);
        var store=app.getBean(DeliveryStore.class);
        var mock=app.getBean(LocalMockTransport.class);
        var before=window(db,keys.get(0));
        String dailyBefore=db.get(keys.get(1));
        int callsBefore=mock.attempts(expected.messageId()).size();
        assertEquals(n,committed(businessGroup,BUSINESS));
        assertEquals(n,offset(BUSINESS,OffsetSpec.latest()));
        long traceStart=offset(TRACE,OffsetSpec.latest());
        assertEquals(traceStart,committed(traceGroup,TRACE));

        var raw=JSON.writeValueAsString(Map.of("messageId",expected.messageId(),"templateId",expected.templateId(),
                "receiver",expected.receiver(),"channel","EMAIL","messageType","REALTIME",
                "subject",expected.subject(),"body",expected.body()));
        var accepted=request(app,"/send",raw,202);
        assertEquals("ACCEPTED",accepted.path("status").asText());
        assertTrue(expected.messageId().equals(accepted.path("messageId").asText()));
        var rows=interval(BUSINESS,n,n+1);
        assertEquals(1,rows.size());
        assertTrue(expected.messageId().equals(rows.get(0).key()));
        var actual=PushMessageJsonCodec.decode(rows.get(0).value());
        assertTrue(new PushMessage(actual.schemaVersion(),actual.messageId(),actual.templateId(),actual.receiver(),
                actual.channel(),actual.messageType(),actual.subject(),actual.body(),1).equals(expected));

        if (name.equals("D")) {
            assertEquals(MailTransport.Result.FAILED,assertThrows(MailTransport.DeliveryException.class,()->poll(c)).result());
            c.close();
            assertEquals(n,empty(businessGroup,BUSINESS));
        } else {
            var value=poll(c);
            assertTrue(expected.messageId().equals(value.id()));
            assertEquals(n,value.offset());
            assertEquals(BUSINESS,value.partition());
            if (name.equals("C")) assertEquals(new HandlerResult.Rejected("LIMITED"),value.result());
            else assertInstanceOf(HandlerResult.Completed.class,value.result());
        }
        long businessEnd=committed(businessGroup,BUSINESS);
        assertEquals(name.equals("D")?n:n+1,businessEnd);

        assertEquals(state,store.status(expected.messageId()).state().name());
        int after=mock.attempts(expected.messageId()).size();
        assertEquals(increment,after-callsBefore);
        if (increment==1) assertEquals(name.equals("D")?MailTransport.Result.FAILED:MailTransport.Result.MOCK_ACCEPTED,
                mock.attempts(expected.messageId()).get(0).result());
        var afterWindow=window(db,keys.get(0));
        String dailyAfter=db.get(keys.get(1));
        if (name.equals("A") || name.equals("D")) {
            assertTrue(before.isEmpty());
            assertEquals(Set.of(expected.messageId()),afterWindow.keySet());
            if (name.equals("A")) {
                firstWindow=afterWindow;
                firstScore=afterWindow.get(expected.messageId()).longValue();
            }
        } else assertEquals(firstWindow,afterWindow);
        assertEquals(name.equals("A")?null:"1",dailyBefore);
        assertEquals(name.equals("D")?"2":"1",dailyAfter);
        assertTrue(clock(db)<nextMidnight);
        if (name.equals("C")) assertTrue(clock(db)-firstScore<WINDOW);

        var publisher=app.getBean(KafkaTracePublisher.class);
        await(()->publisher.counts().confirmed()>=confirmed || publisher.counts().dropped()>0,"Trace publisher confirmation");
        var stats=publisher.counts();
        assertEquals(confirmed,stats.confirmed());
        assertEquals(0,stats.dropped());
        assertEquals(0,stats.queued());
        long traceEnd=offset(TRACE,OffsetSpec.latest());
        assertEquals(events,traceEnd-traceStart);
        await(()->committed(traceGroup,TRACE)>=traceEnd,"Trace group not at step boundary");
        assertEquals(traceEnd,committed(traceGroup,TRACE));
        var read=interval(TRACE,traceStart,traceEnd);
        assertEquals(events,read.size());
        var ids=new LinkedHashSet<String>();
        var attempts=new HashSet<UUID>();
        var statuses=new HashSet<String>();
        int api=0;
        for (var record:read) {
            var node=JSON.readTree(record.value());
            assertTrue(expected.messageId().equals(record.key()) && expected.messageId().equals(node.path("messageId").asText()));
            assertTrue(ids.add(node.path("eventId").asText()));
            String stage=node.path("stage").asText(), status=node.path("status").asText();
            if (stage.equals("API")) {
                assertEquals("ACCEPTED",status);
                api++;
            } else {
                attempts.add(UUID.fromString(node.path("attemptId").asText()));
                assertTrue(statuses.add(stage+":"+status));
            }
        }
        assertEquals(1,api);
        assertEquals(1,attempts.size());
        var attempt=attempts.iterator().next();
        var expectedStatuses=switch (name) {
            case "A" -> Set.of("CONSUMED:OBSERVED","RULE:ALLOWED","CHANNEL:STARTED","CHANNEL:MOCK_ACCEPTED","WRITEBACK:COMPLETED");
            case "B" -> Set.of("CONSUMED:OBSERVED","RULE:COMPLETED_REPLAY");
            case "C" -> Set.of("CONSUMED:OBSERVED","RULE:LIMITED");
            case "D" -> Set.of("CONSUMED:OBSERVED","RULE:ALLOWED","CHANNEL:STARTED","CHANNEL:FAILED","WRITEBACK:FAILED");
            default -> throw new IllegalArgumentException();
        };
        assertEquals(expectedStatuses,statuses);
        if (name.equals("A")) firstAttempt=attempt;
        if (name.equals("B")) assertNotEquals(firstAttempt,attempt);

        var seen=history.computeIfAbsent(expected.messageId(),id->new HashSet<>());
        assertTrue(Collections.disjoint(seen,ids));
        seen.addAll(ids);
        var snapshot=query(app,expected.messageId());
        var queried=new HashSet<String>();
        for (var grouped:snapshot.path("attempts")) for (var node:grouped.path("nodes")) {
            assertTrue(queried.add(node.path("eventId").asText()));
        }
        assertEquals(seen,queried);
        var info=new LinkedHashMap<String,Object>();
        info.put("case",name);
        info.put("messageId",expected.messageId());
        info.put("httpStatus",202);
        info.put("httpResult","ACCEPTED");
        info.put("topic",BUSINESS.topic());
        info.put("partition",BUSINESS.partition());
        info.put("offset",n);
        info.put("brokerKeyMatchesPayload",true);
        info.put("committedBefore",n);
        info.put("committedAfter",businessEnd);
        info.put("businessState",state);
        info.put("rule",statuses.stream().filter(x->x.startsWith("RULE:")).findFirst().orElseThrow());
        info.put("windowScoreBefore",before);
        info.put("windowScoreAfter",afterWindow);
        info.put("firstScore",firstScore);
        info.put("wallMsBefore",now);
        info.put("businessDate",day.toString());
        info.put("dailyBefore",dailyBefore);
        info.put("dailyAfter",dailyAfter);
        info.put("mockDelta",increment);
        info.put("mockBefore",callsBefore);
        info.put("mockAfter",after);
        info.put("traceTopic",TRACE.topic());
        info.put("tracePartition",TRACE.partition());
        info.put("traceStart",traceStart);
        info.put("traceEnd",traceEnd);
        info.put("traceCommitted",traceEnd);
        info.put("publisherConfirmed",stats.confirmed());
        info.put("publisherDropped",stats.dropped());
        info.put("publisherQueued",stats.queued());
        info.put("consumeAttemptId",attempt);
        info.put("newEventIds",ids);
        info.put("traceSnapshot",snapshot);
        write(name+".json",info);
        summary.add(info);
        System.out.printf("CH14 %s HTTP=202 business=%d/%d Mock=%d trace=[%d,%d) state=%s%n",
                name,n,businessEnd,increment,traceStart,traceEnd,state);
        checkpoint("after "+name);
    }

    private JsonNode request(ServletWebServerApplicationContext app,String path,String body,int status) throws Exception {
        var result=http.send(HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+app.getWebServer().getPort()+path))
                .timeout(Duration.ofSeconds(12)).header("Content-Type","application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(),HttpResponse.BodyHandlers.ofString());
        assertEquals(status,result.statusCode());
        return JSON.readTree(result.body());
    }

    private JsonNode query(ServletWebServerApplicationContext app,String id) throws Exception {
        return request(app,"/local/trace/query",JSON.writeValueAsString(Map.of("messageId",id)),200);
    }

    private long empty(String group,TopicPartition tp) throws Exception {
        await(()->kafka.admin.describeConsumerGroups(List.of(group)).all().get(8,TimeUnit.SECONDS)
                .get(group).members().isEmpty(),"Kafka group did not exit");
        return committed(group,tp);
    }

    private long committed(String group,TopicPartition tp) throws Exception {
        return kafka.admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                .get(8,TimeUnit.SECONDS).get(tp).offset();
    }

    private long offset(TopicPartition tp, OffsetSpec spec) throws Exception {
        return kafka.admin.listOffsets(Map.of(tp,spec)).all().get(8,TimeUnit.SECONDS).get(tp).offset();
    }

    private static long clock(Jedis db) {
        var time=db.time();
        return Long.parseLong(time.get(0))*1000 + Long.parseLong(time.get(1))/1000;
    }

    private static Map<String,Double> window(Jedis db,String key) {
        var values=new TreeMap<String,Double>();
        for (var pair:db.zrangeWithScores(key,0,-1)) values.put(pair.getElement(),pair.getScore());
        return values;
    }

    private RecordListener.Handled poll(PartitionConsumer consumer) {
        long limit=System.nanoTime()+Duration.ofSeconds(20).toNanos();
        while (System.nanoTime()<limit) {
            checkpoint(phase);
            var record=consumer.pollOnce();
            if (record.isPresent()) return record.get();
        }
        throw new AssertionError("Business listener did not read expected record");
    }

    @FunctionalInterface private interface Condition { boolean ready() throws Exception; }
    private void await(Condition test,String error) throws Exception {
        long limit=System.nanoTime()+Duration.ofSeconds(20).toNanos();
        while (!test.ready()) {
            checkpoint(phase);
            assertTrue(System.nanoTime()<limit,error);
            Thread.sleep(50);
        }
    }

    private List<ConsumerRecord<String,String>> interval(TopicPartition tp,long start,long end) {
        var rows=new ArrayList<ConsumerRecord<String,String>>();
        var props=Map.<String,Object>of("bootstrap.servers",kafka.address(),"enable.auto.commit",false,
                "default.api.timeout.ms",5000,"allow.auto.create.topics",false);
        try (var reader=new KafkaConsumer<>(props,new StringDeserializer(),new StringDeserializer())) {
            reader.assign(List.of(tp));
            reader.seek(tp,start);
            long limit=System.nanoTime()+Duration.ofSeconds(12).toNanos();
            while (reader.position(tp)<end) {
                checkpoint(phase);
                assertTrue(System.nanoTime()<limit,"Incomplete Kafka evidence interval");
                for (var row:reader.poll(Duration.ofMillis(200))) {
                    if (row.offset()<end) {
                        assertEquals(start+rows.size(),row.offset());
                        rows.add(row);
                    }
                }
            }
        }
        assertEquals(end-start,rows.size());
        return rows;
    }

    private void write(String file,Object data) throws IOException {
        byte[] bytes=JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(data);
        Path temp=output.resolve(file+".tmp");
        Files.write(temp,bytes,StandardOpenOption.CREATE_NEW);
        Files.move(temp,output.resolve(file),StandardCopyOption.REPLACE_EXISTING);
    }

    private void writeResults() throws IOException {
        var content=new ArrayList<String>(List.of("# 本轮四例｜"+run,"",
                "仅列已核对步骤；整轮是否通过见 run.json。",
                "",
                "| 例 | HTTP | 业务 offset | committed | 幂等 | Mock 增量 | 追踪区间 |",
                "|---|---:|---:|---:|---|---:|---|"));
        for (var row:summary) content.add("| %s | %s | %s | %s | %s | %s | [%s,%s) |".formatted(
                row.get("case"),row.get("httpStatus"),row.get("offset"),row.get("committedAfter"),row.get("businessState"),
                row.get("mockDelta"),row.get("traceStart"),row.get("traceEnd")));
        Files.write(output.resolve("results.md"),content,StandardCharsets.UTF_8,StandardOpenOption.CREATE_NEW);
    }
}
