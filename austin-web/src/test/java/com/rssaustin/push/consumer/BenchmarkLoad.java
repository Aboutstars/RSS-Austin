package com.rssaustin.push.consumer;

import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import org.apache.kafka.common.utils.Utils;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;

final class BenchmarkLoad {
    private final HttpClient http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final Semaphore limit=new Semaphore(4);
    private final List<CompletableFuture<?>> pending=new ArrayList<>();
    final AtomicInteger peak=new AtomicInteger(),active=new AtomicInteger(),sent=new AtomicInteger();
    private final AtomicInteger total;

    BenchmarkLoad(AtomicInteger total) {this.total=total;}

    static List<BenchmarkCapture.Row> schedule(String prefix,boolean mixed,int warmSeconds,int seconds) {
        var plan=new ArrayList<BenchmarkCapture.Row>();
        for(int i=0;i<warmSeconds+seconds;i++) {
            int at=i*1000;
            if(mixed) for(int p=0;p<2;p++) plan.add(row(prefix,at,p,warmSeconds,MessageType.SUMMARY));
            for(int d=50;d<1000;d+=100) plan.add(row(prefix,at+d,0,warmSeconds,MessageType.REALTIME));
        }
        return plan;
    }
    private static BenchmarkCapture.Row row(String prefix,int at,int partition,int warm,MessageType type) {
        String tag=type==MessageType.REALTIME?"r":"s";
        String base=prefix+"-"+tag+at+"-"+partition, id=base;
        if(type==MessageType.SUMMARY) {
            for(int salt=0;;salt++) {
                id=base+"-"+salt;
                if(Utils.toPositive(Utils.murmur2(id.getBytes(StandardCharsets.UTF_8)))%2==partition) break;
            }
        }
        var msg=new PushMessage(1,id,1001,id+"@example.invalid",ChannelType.EMAIL,type,"benchmark","simulation",1);
        return new BenchmarkCapture.Row(msg,at,partition,warm*1000,tag.equals("r")?20:300);
    }

    void emit(int port,BenchmarkCapture c,BooleanSupplier stop) throws Exception {
        var prepared=new LinkedHashMap<BenchmarkCapture.Row,HttpRequest>();
        for(var row:c.rows) {
            var m=row.message;
            String json=BenchmarkCapture.JSON.writeValueAsString(Map.of("messageId",row.id,"channel","EMAIL",
                    "messageType",row.type,"templateId",m.templateId(),"receiver",m.receiver(),"subject",m.subject(),"body",m.body()));
            prepared.put(row,HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+"/send"))
                    .timeout(Duration.ofSeconds(6)).header("Content-Type","application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(json)).build());
        }
        c.begin();
        boolean steady=false;
        for(var entry:prepared.entrySet()) {
            var row=entry.getKey();
            if(!steady && row.phase.equals("STEADY")) {
                waitUntil(c.s(),stop);
                c.anchor("steady-start");
                steady=true;
            }
            long planned=c.t()+TimeUnit.MILLISECONDS.toNanos(row.slotMs);
            waitUntil(planned,stop);
            if(stop.getAsBoolean()) {row.omitted="STOP";continue;}
            if(System.nanoTime()-planned>50_000_000) {row.omitted="LATE";continue;}
            if(!limit.tryAcquire()) {row.omitted="HTTP_CAP";continue;}
            if(total.incrementAndGet()>3000) {
                total.decrementAndGet();
                limit.release();
                throw new IllegalStateException("Batch request ceiling reached");
            }
            sent.incrementAndGet();
            peak.accumulateAndGet(active.incrementAndGet(),Math::max);
            row.sentNs=System.nanoTime();
            try {
                pending.add(http.sendAsync(entry.getValue(),HttpResponse.BodyHandlers.ofString()).whenComplete((resp,error)->{
                    try {
                        if(error!=null) row.httpOutcome="UNKNOWN";
                        else {
                            row.http=resp.statusCode();
                            if(resp.statusCode()==202) {
                                var fields=BenchmarkCapture.JSON.readTree(resp.body());
                                row.httpOutcome=row.id.equals(fields.path("messageId").asText())
                                        &&"ACCEPTED".equals(fields.path("status").asText())?"ACCEPTED":"INVALID";
                            } else row.httpOutcome=resp.statusCode()>=500?"UNKNOWN":"REJECTED";
                        }
                    } catch(Exception decode) { row.httpOutcome="INVALID"; }
                    finally {active.decrementAndGet();limit.release();}
                }));
            } catch (RuntimeException failure) {
                row.httpOutcome="UNKNOWN";
                active.decrementAndGet();
                limit.release();
            }
        }
        waitUntil(c.e(),stop);
        c.anchor("steady-end");
    }

    static void waitUntil(long until,BooleanSupplier stop) {
        long left;
        while((left=until-System.nanoTime())>0&&!stop.getAsBoolean()) LockSupport.parkNanos(Math.min(left,10_000_000L));
    }

    boolean settled() {return pending.stream().allMatch(CompletableFuture::isDone);}
    void stop() {pending.forEach(f->f.cancel(true));}
}
