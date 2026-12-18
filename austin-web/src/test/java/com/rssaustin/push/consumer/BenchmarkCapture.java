package com.rssaustin.push.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rssaustin.common.model.PushMessage;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Predicate;

final class BenchmarkCapture {
    static final ObjectMapper JSON = new ObjectMapper();

    static final class Row {
        final PushMessage message;
        public final String id, type, phase;
        public final int slotMs, partition, mockMs;
        public volatile Long sentNs, acceptedAt, brokerOffset, pollOffset, submitNs, workerNs, workerEndNs, mockStartNs, mockEndNs;
        public volatile Long firstSuccessMs, firstSuccessNs, outcomeNs;
        public volatile Integer http, actualPartition;
        public volatile String httpOutcome, omitted, rule, outcome, mock, commit;
        public volatile String worker;
        public volatile int brokerRecords, mockCalls, repeatedSuccesses;
        Row(PushMessage message, int offset, int partition, int warmMs, int mockMs) {
            this.message=message;
            id=message.messageId();
            type=message.messageType().name();
            slotMs=offset;
            this.partition=partition;
            phase=offset<warmMs?"WARM":"STEADY";
            this.mockMs=mockMs;
        }
        synchronized void mockResult(String result,long wall,long mono) {
            mock=result;
            if (result.equals("MOCK_ACCEPTED")) {
                if (firstSuccessMs==null) {firstSuccessMs=wall; firstSuccessNs=mono;}
                else repeatedSuccesses++;
            }
        }
    }

    record Anchor(String name,long beforeNs,long wallMs,long afterNs) {
        long mono() { return beforeNs+(afterNs-beforeNs)/2; }
    }
    record Lag(long nano,String group,String topic,int partition,long end,Long committed) {}
    record Overlap(String realtime,String firstSummary,String secondSummary,String workerOne,String workerTwo,
                   long rtSubmit,long rtStart,long firstStart,long firstEnd,long secondStart,long secondEnd,long sharedNs) {}
    final Clock clock = Clock.systemUTC();
    final List<Row> rows;
    final Map<String,Row> byId=new HashMap<>();
    final List<Anchor> anchors=new CopyOnWriteArrayList<>();
    final List<Lag> lag=new CopyOnWriteArrayList<>();
    final int warmSeconds, sampleSeconds, drainSeconds;
    private volatile Anchor origin;

    BenchmarkCapture(List<Row> rows,int warmSeconds,int sampleSeconds,int drainSeconds) {
        this.rows=rows;
        this.warmSeconds=warmSeconds; this.sampleSeconds=sampleSeconds; this.drainSeconds=drainSeconds;
        for (var row:rows) byId.put(row.id,row);
    }

    Anchor anchor(String label) {
        long a=System.nanoTime(); long w=clock.millis(); long b=System.nanoTime();
        var x=new Anchor(label,a,w,b);
        anchors.add(x);
        return x;
    }
    void begin() { origin=anchor("T"); }
    boolean started() { return origin!=null; }
    long t() { return origin.mono(); }
    long s() { return t()+TimeUnit.SECONDS.toNanos(warmSeconds); }
    long e() { return s()+TimeUnit.SECONDS.toNanos(sampleSeconds); }
    long cutoffNs() { return e()+TimeUnit.SECONDS.toNanos(drainSeconds); }
    long startMs() { return origin.wallMs()+1000L*warmSeconds; }
    long endMs() { return startMs()+1000L*sampleSeconds; }
    long cutoffMs() { return endMs()+1000L*drainSeconds; }
    long offset(Row row) { return row.sentNs-t()-TimeUnit.MILLISECONDS.toNanos(row.slotMs); }

    boolean clockValid() {
        if (!started()) return false;
        Anchor prior=origin;
        for (Anchor a:anchors.stream().sorted(Comparator.comparingLong(Anchor::mono)).toList()) {
            if (a.afterNs-a.beforeNs>2_000_000) return false;
            if (Math.abs(a.wallMs-prior.wallMs-(a.mono()-prior.mono())/1e6)>20
                    ||Math.abs(a.wallMs-origin.wallMs-(a.mono()-origin.mono())/1e6)>20) return false;
            prior=a;
        }
        return rows.stream().noneMatch(r->r.acceptedAt!=null&&r.firstSuccessMs!=null&&r.firstSuccessMs<r.acceptedAt);
    }

    static Double percentile(List<Double> values,double p) {
        if (values.isEmpty()) return null;
        var v=values.stream().sorted().toList();
        return v.get((int)Math.ceil(p*v.size())-1);
    }

    Map<String,Object> metrics() {
        var out=new LinkedHashMap<String,Object>();
        long complete=rows.stream().filter(r->r.firstSuccessMs!=null&&r.firstSuccessMs>=startMs()&&r.firstSuccessMs<endMs()).count();
        long warm=rows.stream().filter(r->r.acceptedAt!=null&&r.acceptedAt<startMs()&&r.firstSuccessMs!=null
                &&r.firstSuccessMs>=startMs()&&r.firstSuccessMs<endMs()).count();
        var cohort=rows.stream().filter(r->r.type.equals("REALTIME")&&r.acceptedAt!=null
                &&r.acceptedAt>=startMs()&&r.acceptedAt<endMs()).toList();
        var success=cohort.stream().filter(r->r.firstSuccessMs!=null&&r.firstSuccessMs<cutoffMs()
                &&r.firstSuccessNs<cutoffNs()).toList();
        var latency=success.stream().map(r->(double)(r.firstSuccessMs-r.acceptedAt)).toList();
        out.put("steadyMockSuccess",complete); out.put("steadyMockFromPreWarmBoundary",warm);
        out.put("tps",complete/(double)sampleSeconds);
        out.put("realtimeAccepted",cohort.size()); out.put("realtimeSuccess",success.size());
        out.put("realtimeUnfinishedAtCutoff",cohort.stream().filter(r->r.firstSuccessNs==null||r.firstSuccessNs>=cutoffNs())
                .filter(r->r.outcomeNs==null||r.outcomeNs>=cutoffNs()).count());
        out.put("realtimeLateSuccess",cohort.stream().filter(r->r.firstSuccessNs!=null&&
                (r.firstSuccessNs>=cutoffNs()||r.firstSuccessMs>=cutoffMs())).count());
        out.put("realtimeRank",success.isEmpty()?null:(int)Math.ceil(.99*success.size()));
        out.put("realtimeP99",percentile(latency,.99));
        for(String phase:List.of("WARM","STEADY")) {
            var emitted=rows.stream().filter(r->r.phase.equals(phase)&&r.sentNs!=null).toList();
            out.put(phase+"Early",emitted.stream().filter(r->offset(r)<0).count());
            out.put(phase+"EmitP95",percentile(emitted.stream().map(r->Math.abs(offset(r))/1e6).toList(),.95));
        }
        return out;
    }

    List<Overlap> overlaps() {
        if(!started()) return List.of();
        var sums=rows.stream().filter(r->r.type.equals("SUMMARY")&&r.mockStartNs!=null&&r.mockEndNs!=null&&r.worker!=null).toList();
        var found=new ArrayList<Overlap>();
        for (Row rt:rows) {
            if (!rt.type.equals("REALTIME")||rt.submitNs==null||rt.workerNs==null) continue;
            for (Row a:sums) for (Row b:sums) {
                if(a.partition!=0||b.partition!=1||a.slotMs!=b.slotMs||a.worker.equals(b.worker)) continue;
                long left=Math.max(s(),Math.max(rt.submitNs,Math.max(a.mockStartNs,b.mockStartNs)));
                long right=Math.min(e(),Math.min(rt.workerNs,Math.min(a.mockEndNs,b.mockEndNs)));
                if(right>left) found.add(new Overlap(rt.id,a.id,b.id,a.worker,b.worker,rt.submitNs,rt.workerNs,
                        a.mockStartNs,a.mockEndNs,b.mockStartNs,b.mockEndNs,right-left));
            }
        }
        return found;
    }

    void files(Path dir,Map<String,Object> config) throws Exception {
        Files.createDirectories(dir);
        if (started()) {
            config.put("tNano",t()); config.put("sNano",s()); config.put("eNano",e()); config.put("cutoffNano",cutoffNs());
            config.put("startMs",startMs()); config.put("endMs",endMs());config.put("cutoffMs",cutoffMs());
            config.put("clockValid",clockValid());config.put("metrics",metrics());
        }
        json(dir.resolve("config.json"),config);
        lines(dir.resolve("samples.jsonl"),rows);
        lines(dir.resolve("lag.jsonl"),lag);
        lines(dir.resolve("clock.jsonl"),anchors);
        lines(dir.resolve("overlap.jsonl"),overlaps());
    }
    static void json(Path file,Object value) throws Exception {
        Path temp=file.resolveSibling(file.getFileName()+".tmp");
        Files.writeString(temp,JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value),StandardCharsets.UTF_8);
        Files.move(temp,file,StandardCopyOption.REPLACE_EXISTING);
    }
    static void lines(Path file,Collection<?> values) throws Exception {
        List<String> result=new ArrayList<>();
        for(var item:values) result.add(JSON.writeValueAsString(item));
        Files.write(file,result,StandardCharsets.UTF_8);
    }
}
