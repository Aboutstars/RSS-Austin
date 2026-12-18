package com.rssaustin.push.consumer;

import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.RssPushApplication;
import com.rssaustin.push.handler.*;
import com.rssaustin.push.mail.*;
import com.rssaustin.push.rule.*;
import com.rssaustin.push.trace.TraceAttempt;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.mockito.AdditionalAnswers;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import redis.clients.jedis.Jedis;

import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Supplier;
import static java.util.concurrent.TimeUnit.*;
import static org.mockito.Mockito.*;
import static org.junit.jupiter.api.Assertions.*;

class IsolationBenchmarkIT {
    private static final ZoneId ZONE=ZoneId.of("Asia/Shanghai");
    private static final List<TopicPartition> PARTITIONS=List.of(new TopicPartition(GroupProbe.RT,0),
            new TopicPartition(GroupProbe.SUM,0),new TopicPartition(GroupProbe.SUM,1));
    private static final List<String> ORDER=List.of("A","B","C","B","C","A","C","A","B");
    private final AtomicInteger total=new AtomicInteger();
    private final List<Process> owned=new CopyOnWriteArrayList<>();
    private Path output;
    private long batchEnd;

    @Test void fixedBatch() throws Exception {
        String run=Objects.requireNonNull(System.getenv("RSS_BENCH_ID"),"Use Invoke-Benchmark.ps1");
        assertEquals(run,UUID.fromString(run).toString());
        Path evidence=Path.of("").toRealPath().getParent().resolve("docs/ch15/evidence").toRealPath();
        output=evidence.resolve(run);
        assertEquals(output,output.toRealPath());
        long left=Long.parseLong(System.getenv("RSS_BENCH_UNTIL"))-System.currentTimeMillis();
        assertTrue(left>0&&left<=2100000);
        batchEnd=System.nanoTime()+MILLISECONDS.toNanos(left);
        var hook=new Thread(()->owned.forEach(p->{if(p.isAlive())p.destroy();}),"ch15-owned-stop");
        Runtime.getRuntime().addShutdownHook(hook);
        var slots=new LinkedHashMap<String,Object>();
        for (String p:List.of("probe-B","probe-C")) slots.put(p,"NOT_RUN");
        for(int i=0;i<ORDER.size();i++)slots.put(slot(i), "NOT_RUN");
        String result="NOT_RUN";
        try {
            var b=trial("probe-B","B",true);
            slots.put("probe-B",b);
            if(!b.probeOk()||b.positiveOverlap()==0) { result="PROBE_B_NO_GO"; return; }
            var c=trial("probe-C","C",true);
            slots.put("probe-C",c);
            if(!c.probeOk()||!sameSupply(b,c)||c.positiveOverlap()!=0) {result="PROBE_C_NO_GO";return;}
            result="COMPLETE";
            for(int i=0;i<ORDER.size();i++) {
                if(stopping() || remaining(batchEnd)<180000) {result="STOP_OR_BUDGET";break;}
                var round=trial(slot(i),ORDER.get(i),false);
                slots.put(slot(i),round);
                if(!round.safeToContinue()) {result="ROUND_STOP";break;}
            }
        } finally {
            Runtime.getRuntime().removeShutdownHook(hook);
            BenchmarkCapture.json(output.resolve("batch-result.json"),Map.of("result",result,"requests",total.get(),
                    "resourcesClosed",owned.stream().noneMatch(Process::isAlive),"slots",slots));
            System.out.printf("CH15 batch result=%s requests=%d%n",result,total.get());
        }
    }

    private String slot(int i) {return (1+i/3)+"."+(1+i%3)+"-"+ORDER.get(i);}
    private boolean stopping() {return Files.exists(output.resolve("stop.request"))||remaining(batchEnd)<20000;}
    private static long remaining(long limiter) {return Math.max(0,NANOSECONDS.toMillis(limiter-System.nanoTime()));}

    record Round(String status,int sent,int peak,int observed,Double p95,int positiveOverlap,
                 boolean probeOk,boolean safeToContinue) {}
    private boolean sameSupply(Round b,Round c) {
        return b.sent==c.sent&&b.observed==c.observed&&b.p95!=null&&c.p95!=null&&Math.abs(b.p95-c.p95)<=10;
    }

    private Round trial(String name,String mode,boolean probe) throws Exception {
        long started=System.nanoTime(), wallStart=System.currentTimeMillis();
        int seconds=probe?4:20,warm=probe?2:8,drain=probe?12:20;
        int hard=probe?145:180;
        Path dir=output.resolve(name);
        Files.createDirectory(dir);
        var cap=new BenchmarkCapture(BenchmarkLoad.schedule(UUID.randomUUID().toString(),!mode.equals("A"),warm,seconds),
                warm,seconds,drain);
        var load=new BenchmarkLoad(total);
        var config=new LinkedHashMap<String,Object>();
        config.put("slot",name); config.put("mode",mode);config.put("probe",probe);
        config.put("startedUtc",Instant.ofEpochMilli(wallStart).toString());
        config.put("planned",cap.rows.size()); config.put("warmSeconds",warm);config.put("steadySeconds",seconds);
        config.put("maxRows",probe?72:mode.equals("A")?280:336);
        config.put("hardSeconds",hard);config.put("dailyLimit",10);config.put("poolWaitSeconds",20);
        config.put("heapMax",Runtime.getRuntime().maxMemory());config.put("processors",Runtime.getRuntime().availableProcessors());
        config.put("java",System.getProperty("java.version"));config.put("os",System.getProperty("os.name"));
        config.put("redis","5.0.14");config.put("kafka","4.3.2");
        config.put("pool",mode.equals("C")?"1+1 / 1+1":"2+2");
        assertTrue(cap.rows.size()<=(int)config.get("maxRows"));
        long hardEnd=Math.min(batchEnd,started+SECONDS.toNanos(hard));
        long initEnd=Math.min(hardEnd-SECONDS.toNanos(20+warm+seconds+drain),started+SECONDS.toNanos(100));
        var resources=new ArrayList<Map<String,Object>>();
        var failure=new AtomicReference<String>();
        boolean brokerComplete=false, assignmentOK=false, supplyOK=false, drained=false, cleanup=false;
        long drainMillis=-1;
        try {
            if(stopping()||remaining(batchEnd)<hard*1000L) throw new IllegalStateException("STOP_OR_BUDGET");
            try (var kafka=new TemporaryKafka(Path.of(System.getenv("RSS_BENCH_KAFKA")));
                 var redis=new TemporaryRedis(Path.of(System.getenv("RSS_BENCH_REDIS")))) {
                try {kafka.start(2,1);}
                finally {register(resources,"Kafka",kafka.process(),kafka.directory(),kafka.address(),
                        kafka.clusterId(),kafka.controllerPort());}
                check(initEnd);
                try {redis.start();}
                finally {register(resources,"Redis",redis.process(),redis.directory(),redis.address(),redis.runId(),null);}
                check(initEnd);
                String token=UUID.randomUUID().toString(), rt="rss.push.email.realtime-"+token, sum="rss.push.email.summary-"+token;
                config.put("groups",List.of(rt,sum));
                var outset=positions(kafka,OffsetSpec.earliest());
                assertEquals(outset,positions(kafka,OffsetSpec.latest()));
                assertTrue(outset.values().stream().allMatch(n->n==0));
                initialize(kafka,rt,PARTITIONS.subList(0,1));
                initialize(kafka,sum,PARTITIONS.subList(1,3));
                long now;
                try(var monitor=redis.connect()){now=redisTime(monitor);}
                var start=Instant.ofEpochMilli(now).atZone(ZONE);
                long midnight=start.toLocalDate().plusDays(1).atStartOfDay(ZONE).toInstant().toEpochMilli();
                if (midnight-now<180000) throw new IllegalStateException("Shanghai day boundary too close");
                Set<String> keys=new HashSet<>();
                for(var row:cap.rows) keys.addAll(DeliveryStoreIT.keys(row.message,now));
                var source=redis.benchmarkConnections(keys);
                try (var app=app(kafka,cap,source);
                     var pools=new Pools(mode,cap);
                     var listeners=new Lanes(kafka,app,pools.bridge,cap,rt,sum,failure);
                     var samples=new Samples(kafka,cap,rt,sum,failure)) {
                    listeners.start();
                    until(listeners::assigned,initEnd);
                    assignmentOK=true;
                    config.put("assignment",listeners.assignment());
                    check(initEnd);
                    check(hardEnd-SECONDS.toNanos(20L+warm+seconds+drain));
                    samples.start();
                    load.emit(app.getWebServer().getPort(),cap,()->stopping()||failure.get()!=null
                            ||remaining(hardEnd)<20000);
                    long cutoff=Math.min(cap.cutoffNs(),hardEnd-SECONDS.toNanos(20));
                    boolean sealed=false;
                    try {
                        until(load::settled,cutoff);
                        flush(app.getBean(Producer.class),cutoff);
                        sealed=true;
                    } catch (TimeoutException deadline) {failure.compareAndSet(null,"PUBLISH_NOT_SETTLED");}
                    var end=positions(kafka,OffsetSpec.latest());
                    var frozen=Map.copyOf(end);
                    try {
                        until(()->reached(kafka,rt,sum,frozen)&&listeners.active.get()==0,cutoff);
                        drained=failure.get()==null;
                    } catch (TimeoutException deadline) {failure.compareAndSet(null,"DRAIN_LIMIT");}
                    cap.anchor("drain-stop");
                    config.put("poolQueuePeak",pools.queuePeak.get());
                    config.put("poolBusyPeak",pools.busyPeak.get());
                    drainMillis=Math.max(0,NANOSECONDS.toMillis(System.nanoTime()-cap.e()));
                    samples.snapshot();
                    if(!listeners.assigned()) failure.compareAndSet(null,"ASSIGNMENT_CHANGED");
                    long readEnd=hardEnd-SECONDS.toNanos(18);
                    if(sealed&&System.nanoTime()<readEnd) {
                        brokerComplete=read(kafka,cap,outset,end,readEnd)&&end.equals(positions(kafka,OffsetSpec.latest()));
                    }
                    config.put("brokerStart",outset);config.put("brokerEnd",end);
                    try(var monitor=source.get()){
                        if(redisTime(monitor)>=midnight) failure.compareAndSet(null,"DAY_CHANGED");
                    }
                }
            }
            cleanup=true;
            supplyOK=cap.rows.stream().allMatch(r->r.sentNs!=null&&r.brokerRecords==1&&Objects.equals(r.actualPartition,r.partition));
        } catch (AssertionError|Exception error) {
            failure.compareAndSet(null,error.getClass().getSimpleName()+": "+Objects.toString(error.getMessage(),""));
            cleanup=owned.stream().noneMatch(Process::isAlive)&&error.getSuppressed().length==0;
            config.put("exceptionType",error.getClass().getSimpleName());
        } finally { load.stop(); }
        if(stopping()) failure.compareAndSet(null,"STOP_OR_BUDGET");
        if(!cleanup) failure.compareAndSet(null,"CLEANUP_UNCONFIRMED");
        if(!brokerComplete) failure.compareAndSet(null,"BROKER_RANGE_UNPROVED");
        if(System.nanoTime()>hardEnd) failure.compareAndSet(null,"ROUND_OVERRUN");
        if(cap.rows.stream().anyMatch(r->r.worker!=null && !(mode.equals("C")
                ? r.worker.startsWith(r.type.equals("REALTIME")?"rss-rt-":"rss-sum-") : r.worker.startsWith("bench-shared-"))))
            failure.compareAndSet(null,"UNEXPECTED_WORKER");
        if(!cap.clockValid()) failure.compareAndSet(null,"CLOCK_INVALID");
        if(!supplyOK) failure.compareAndSet(null,"SUPPLY_MISMATCH");
        var metric=cap.started()?cap.metrics():Map.<String,Object>of();
        Double p95=(Double)metric.get("STEADYEmitP95");
        if(p95==null||p95>20) failure.compareAndSet(null,"EMISSION_P95");
        int overlaps=(int)cap.overlaps().stream().filter(o->o.sharedNs()>=(probe?1:20000000))
                .map(o->cap.byId.get(o.firstSummary()).slotMs).distinct().count();
        String status=failure.get()==null?"OBSERVED":failure.get();
        int observed=(int)cap.rows.stream().filter(r->r.brokerRecords>0).count();
        config.put("status",status); config.put("sent",load.sent.get()); config.put("peakHttp",load.peak.get());
        config.put("assigned",assignmentOK); config.put("brokerComplete",brokerComplete);config.put("supplyOK",supplyOK);
        config.put("drainMillis",drainMillis); config.put("drained",drained); config.put("overlappingPairs",overlaps);
        config.put("cleanup",cleanup); config.put("resources",resources);
        config.put("durationMs",NANOSECONDS.toMillis(System.nanoTime()-started));
        config.put("finishedUtc",Instant.now().toString());
        cap.files(dir,config);
        System.out.printf("CH15 %s status=%s sent=%d broker=%d peak=%d overlap=%d cleanup=%s%n",
                name,status,load.sent.get(),observed,load.peak.get(),overlaps,cleanup);
        boolean identityOrBudget=!cleanup||status.contains("identity")||status.contains("ownership")
                ||status.contains("OVERRUN")||status.contains("STOP")||status.contains("TimeoutException")||stopping();
        return new Round(status,load.sent.get(),load.peak.get(),observed,p95,overlaps,
                failure.get()==null&&brokerComplete&&assignmentOK&&supplyOK&&drained,!identityOrBudget);
    }

    private void register(List<Map<String,Object>> resources,String role,Process p,Path dir,String address,String id,Integer controller)
            throws Exception {
        if(p==null)return;
        owned.add(p);
        var info=new LinkedHashMap<String,Object>();
        info.put("role",role);info.put("pid",p.pid());info.put("created",p.info().startInstant().map(Instant::toString).orElse(null));
        info.put("directory",dir.toString());info.put("endpoint",address);info.put("identity",id);info.put("controller",controller);
        resources.add(info);
        BenchmarkCapture.json(output.resolve("live.json"),resources);
    }

    private void check(long until) throws TimeoutException {
        if(stopping()) throw new IllegalStateException("STOP_OR_BUDGET");
        if(System.nanoTime()>=until) throw new TimeoutException("Stage budget elapsed");
    }
    @FunctionalInterface private interface Condition { boolean ready() throws Exception; }
    private void until(Condition c,long end) throws Exception {
        check(end);
        while(!c.ready()) {
            check(end);
            Thread.sleep(25);
        }
    }

    private static long redisTime(Jedis r) {
        var t=r.time();return Long.parseLong(t.get(0))*1000+Long.parseLong(t.get(1))/1000;
    }

    private ServletWebServerApplicationContext app(TemporaryKafka kafka,BenchmarkCapture cap,Supplier<Jedis> source) {
        return (ServletWebServerApplicationContext)new SpringApplicationBuilder(RssPushApplication.class)
                .profiles("local-kafka","local-demo")
                .initializers(ctx->{
                    ctx.getBeanFactory().registerSingleton("deliveryRedisConnections",source);
                    ctx.getBeanFactory().registerSingleton("benchmarkClock",cap.clock);
                    ((GenericApplicationContext)ctx).registerBean("benchmarkMail",MailTransport.class,
                            ()->instrumentMail(ctx.getBean(LocalMockTransport.class),cap),d->d.setPrimary(true));
                }).run("--server.address=127.0.0.1","--server.port=0","--rss.kafka.enabled=true",
                        "--rss.kafka.bootstrap-servers="+kafka.address(),"--rss.push.delivery.enabled=true",
                        "--rss.push.delivery.limit=3","--rss.push.delivery.daily=10",
                        "--rss.push.mail.mock.enabled=true","--rss.push.mail.mock.mode=SUCCESS",
                        "--logging.level.org.apache.kafka=WARN","--logging.level.com.rssaustin.push.mail.LocalMockTransport=OFF",
                        "--logging.level.com.rssaustin.push.kafka.KafkaMessagePublisher=OFF");
    }

    private MailTransport instrumentMail(LocalMockTransport actual,BenchmarkCapture cap) {
        return mail->{
            var row=Objects.requireNonNull(cap.byId.get(mail.messageId()));
            row.mockCalls++;
            row.mockStartNs=System.nanoTime();
            MailTransport.Result result;
            try {
                Thread.sleep(row.mockMs);
                result=actual.send(mail);
            } catch(InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                result=MailTransport.Result.UNKNOWN;
            }
            long nano=System.nanoTime();
            long wall=cap.clock.millis();
            row.mockEndNs=nano;
            row.mockResult(result.name(),wall,nano);
            return result;
        };
    }

    private static class Pools implements AutoCloseable {
        final ConsumerPools base=new ConsumerPools();
        final ConsumerPools bridge=spy(base);
        final ThreadPoolExecutor shared;
        final ThreadLocal<BenchmarkCapture.Row> active=new ThreadLocal<>();
        final AtomicInteger queuePeak=new AtomicInteger(),busyPeak=new AtomicInteger();
        Pools(String mode,BenchmarkCapture cap) throws Exception {
            shared=mode.equals("C")?null:new ThreadPoolExecutor(2,2,0,MILLISECONDS,new ArrayBlockingQueue<>(2),
                    new ThreadFactory() {
                        private final AtomicInteger id=new AtomicInteger();
                        public Thread newThread(Runnable work) {return new Thread(work,"bench-shared-"+id.incrementAndGet());}
                    },new ThreadPoolExecutor.AbortPolicy());
            var rt=shared==null?base.executor(MessageType.REALTIME):shared;
            var sum=shared==null?base.executor(MessageType.SUMMARY):shared;
            var real=observe(rt);
            var summary=rt==sum?real:observe(sum);
            doReturn(real).when(bridge).executor(MessageType.REALTIME);
            doReturn(summary).when(bridge).executor(MessageType.SUMMARY);
            doAnswer(call->{
                PushMessage m=call.getArgument(0);
                var row=Objects.requireNonNull(cap.byId.get(m.messageId()));
                active.set(row);
                try{return call.callRealMethod();}
                finally{active.remove();}
            }).when(bridge).execute(any(PushMessage.class),any(HandlerChain.class),any(TraceAttempt.class));
            if(shared!=null) {
                assertEquals(0,base.executor(MessageType.REALTIME).getPoolSize());
                assertEquals(0,base.executor(MessageType.SUMMARY).getPoolSize());
            }
            assertEquals(20,bridge.budget().toSeconds());
            rt.prestartAllCoreThreads();sum.prestartAllCoreThreads();
        }
        private ThreadPoolExecutor observe(ThreadPoolExecutor real) {
            var wrapper=mock(ThreadPoolExecutor.class,withSettings().defaultAnswer(AdditionalAnswers.delegatesTo(real)).stubOnly());
            doAnswer(call->{
                Objects.requireNonNull(active.get()).submitNs=System.nanoTime();
                real.execute(call.getArgument(0));
                queuePeak.accumulateAndGet(real.getQueue().size(),Math::max);
                busyPeak.accumulateAndGet(real.getActiveCount(),Math::max);
                return null;
            }).when(wrapper).execute(any(Runnable.class));
            return wrapper;
        }
        @Override public void close() throws Exception {
            try {base.close();}
            finally {
                if(shared!=null){shared.shutdownNow();assertTrue(shared.awaitTermination(4,SECONDS));}
            }
        }
    }

    private static class Lanes implements AutoCloseable {
        final AtomicInteger active=new AtomicInteger();
        private final Map<String,Set<TopicPartition>> partitions=new ConcurrentHashMap<>();
        private final List<Thread> workers=new ArrayList<>();
        private volatile boolean stop, ready;

        Lanes(TemporaryKafka kafka,ServletWebServerApplicationContext app,ConsumerPools pool,BenchmarkCapture c,
              String rt,String sum,AtomicReference<String> failure) {
            var pipeline=app.getBean(HandlerChain.class);
            var wrapped=HandlerChain.observedDelivery(ctx->HandlerNode.Continue.INSTANCE,(msg,attempt)->{
                var r=c.byId.get(msg.messageId());
                r.workerNs=System.nanoTime();
                r.worker=Thread.currentThread().getName();
                try {return pipeline.process(msg,attempt);}
                finally {r.workerEndNs=System.nanoTime();}
            });
            for(int i=0;i<3;i++){
                int lane=i;
                String name="bench-poll-"+lane;
                MessageType type=lane==0?MessageType.REALTIME:MessageType.SUMMARY;
                var route=new ConsumerRoute(type,lane==0?GroupProbe.RT:GroupProbe.SUM,lane==0?rt:sum);
                var owner=new Thread(()->{
                    AtomicReference<BenchmarkCapture.Row> current=new AtomicReference<>();
                    try{
                        var raw=new KafkaConsumer<byte[],byte[]>(PartitionConsumer.settings(kafka.address(),route)){
                            @Override public ConsumerRecords<byte[],byte[]> poll(Duration duration){
                                var rows=super.poll(duration);
                                var assigned=Set.copyOf(assignment());
                                var before=partitions.put(name,assigned);
                                if(ready&&!assigned.equals(before)) failure.compareAndSet(null,"ASSIGNMENT_CHANGED");
                                if(!rows.isEmpty()){
                                    var item=rows.iterator().next();
                                    var row=c.byId.get(new String(item.key(),StandardCharsets.UTF_8));
                                    current.set(Objects.requireNonNull(row));
                                    row.pollOffset=item.offset();
                                    active.incrementAndGet();
                                }
                                return rows;
                            }
                        };
                        try(var consumer=new PartitionConsumer(raw,new RecordListener(route,wrapped,pool))){
                            while(!stop){
                                BenchmarkCapture.Row row=null;
                                try {
                                    var done=consumer.pollOnce();
                                    row=current.get();
                                    if(done.isPresent()){
                                        var result=done.get().result();
                                        if(result instanceof HandlerResult.Rejected rejected){
                                            row.rule=rejected.reason();
                                            row.outcome="FILTERED";
                                        } else row.outcome="COMPLETED";
                                        row.commit="COMMITTED";
                                        row.outcomeNs=System.nanoTime();
                                    }
                                } catch(RuntimeException failed){
                                    row=current.get();
                                    String outcome=failed instanceof RejectedExecutionException?"POOL_REJECTED"
                                            :failed instanceof ConsumerPools.WaitFailure?"POOL_WAIT_FAILURE"
                                            :failed instanceof MailTransport.DeliveryException mail?mail.result().name():"EXECUTION_OR_COMMIT_FAILED";
                                    if(row!=null){
                                        row.outcome=outcome;row.commit="NO_CONFIRMED_COMMIT";
                                        row.outcomeNs=System.nanoTime();
                                    }
                                    failure.compareAndSet(null,outcome);
                                    break;
                                } finally {
                                    if(current.getAndSet(null)!=null)active.decrementAndGet();
                                }
                            }
                        }
                    } catch(Throwable failed){failure.compareAndSet(null,"LISTENER_ERROR");}
                },name);
                workers.add(owner);
            }
        }
        void start(){workers.forEach(Thread::start);}
        boolean assigned(){
            if(partitions.size()!=3)return false;
            if(!Set.of(PARTITIONS.get(0)).equals(partitions.get("bench-poll-0")))return false;
            var seen=new HashSet<TopicPartition>();
            for(String label:List.of("bench-poll-1","bench-poll-2")){
                var p=partitions.get(label);
                if(p==null||p.size()!=1)return false;
                seen.addAll(p);
            }
            ready=seen.equals(Set.of(PARTITIONS.get(1),PARTITIONS.get(2)));
            return ready;
        }
        Map<String,String> assignment(){
            var map=new TreeMap<String,String>();partitions.forEach((k,v)->map.put(k,v.toString()));return map;
        }
        @Override public void close() throws Exception {
            stop=true;
            long end=System.nanoTime()+SECONDS.toNanos(10);
            for(var worker:workers) {
                long wait=remaining(end);
                if(wait>0)worker.join(wait);
                if(worker.isAlive())worker.interrupt();
            }
            for(var worker:workers){if(worker.isAlive())worker.join(1500);assertFalse(worker.isAlive());}
        }
    }

    private static class Samples implements AutoCloseable {
        private final TemporaryKafka kafka;private final BenchmarkCapture cap;private final String rt,sum;
        private final AtomicReference<String> failure;
        private final ScheduledExecutorService service=Executors.newSingleThreadScheduledExecutor();
        Samples(TemporaryKafka kafka,BenchmarkCapture cap,String rt,String sum,AtomicReference<String> failure) {
            this.kafka=kafka;this.cap=cap;this.rt=rt;this.sum=sum;this.failure=failure;
        }
        void start(){service.scheduleAtFixedRate(()->{
            if(!cap.started())return;
            try{snapshot();}catch(Exception error){if(!Thread.currentThread().isInterrupted())failure.compareAndSet(null,"LAG_OBSERVATION_FAILED");}
        },0,1,SECONDS);}
        void snapshot() throws Exception {
            cap.anchor("lag");
            var endpoints=positions(kafka,OffsetSpec.latest());
            var a=committed(kafka,rt);var b=committed(kafka,sum);
            for(var tp:PARTITIONS) {
                boolean realtime=tp.topic().equals(GroupProbe.RT);
                cap.lag.add(new BenchmarkCapture.Lag(System.nanoTime(),realtime?rt:sum,tp.topic(),tp.partition(),
                        endpoints.get(tp),(realtime?a:b).get(tp)));
            }
        }
        @Override public void close() throws Exception {service.shutdownNow();assertTrue(service.awaitTermination(5,SECONDS));}
    }

    private static Map<TopicPartition,Long> positions(TemporaryKafka k,OffsetSpec spec) throws Exception {
        var query=new HashMap<TopicPartition,OffsetSpec>();
        PARTITIONS.forEach(p->query.put(p,spec));
        var values=new HashMap<TopicPartition,Long>();
        k.admin.listOffsets(query).all().get(5,SECONDS).forEach((p,v)->values.put(p,v.offset()));
        return values;
    }
    private static Map<TopicPartition,Long> committed(TemporaryKafka k,String group) throws Exception {
        var values=new HashMap<TopicPartition,Long>();
        k.admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5,SECONDS)
                .forEach((p,v)->values.put(p,v.offset()));
        return values;
    }
    private static boolean reached(TemporaryKafka k,String rt,String sum,Map<TopicPartition,Long> end) throws Exception {
        var a=committed(k,rt);var b=committed(k,sum);
        return PARTITIONS.stream().allMatch(p->Objects.equals(end.get(p),(p.topic().equals(GroupProbe.RT)?a:b).get(p)));
    }
    private static void initialize(TemporaryKafka k,String group,List<TopicPartition> partitions) throws Exception {
        assertTrue(committed(k,group).isEmpty());
        var initial=new HashMap<TopicPartition,OffsetAndMetadata>();
        partitions.forEach(p->initial.put(p,new OffsetAndMetadata(0)));
        k.admin.alterConsumerGroupOffsets(group,initial).all().get(8,SECONDS);
    }
    private static void flush(Producer<?,?> producer,long until) throws Exception {
        var task=new FutureTask<Void>(producer::flush,null);
        var worker=new Thread(task,"bench-flush");
        worker.setDaemon(true);
        worker.start();
        try{task.get(remaining(until),MILLISECONDS);}
        finally{if(!task.isDone())task.cancel(true);}
    }

    private static boolean read(TemporaryKafka k,BenchmarkCapture c,Map<TopicPartition,Long> first,
                                Map<TopicPartition,Long> last,long deadline) {
        var next=new HashMap<>(first);
        try(var reader=new KafkaConsumer<>(Map.of("bootstrap.servers",k.address(),"enable.auto.commit",false,
                "default.api.timeout.ms",5000),new StringDeserializer(),new StringDeserializer())){
            reader.assign(PARTITIONS);
            first.forEach(reader::seek);
            while(PARTITIONS.stream().anyMatch(p->next.get(p)<last.get(p))){
                if(System.nanoTime()>deadline)return false;
                for(var record:reader.poll(Duration.ofMillis(200))){
                    var tp=new TopicPartition(record.topic(),record.partition());
                    if(record.offset()>=last.get(tp))continue;
                    if(record.offset()!=next.get(tp))return false;
                    next.put(tp,record.offset()+1);
                    var msg=PushMessageJsonCodec.decode(record.value());
                    var r=c.byId.get(msg.messageId());
                    if(r==null||!msg.messageId().equals(record.key())||!msg.messageType().name().equals(r.type))return false;
                    r.brokerRecords++;
                    if(r.brokerRecords==1){r.acceptedAt=msg.acceptedAt();r.brokerOffset=record.offset();r.actualPartition=record.partition();}
                }
            }
            return true;
        }
    }
}
