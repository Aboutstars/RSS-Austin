package com.rssaustin.push.consumer;

import com.rssaustin.common.enums.MessageType;
import com.rssaustin.push.trace.KafkaTracePublisher;
import com.rssaustin.push.trace.TraceProjector;
import org.apache.kafka.clients.admin.Admin;
import org.slf4j.LoggerFactory;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/** Per-lane owning thread. Uncertain, failed or malformed records are not committed and are never silently skipped. */
public final class LocalMockWorkers implements AutoCloseable {
    private final String broker;
    private final LocalListenerFactory listeners;
    private final TraceProjector projector;
    private final KafkaTracePublisher publisher;
    private final List<Lane> lanes=List.of(new Lane(MessageType.REALTIME),new Lane(MessageType.SUMMARY));
    private volatile boolean stopping;
    static final class Lane {
        final ConsumerRoute route; final AtomicLong processed=new AtomicLong();
        volatile String state="STARTING"; Thread thread;
        Lane(MessageType type) {
            String suffix=type.name().toLowerCase(Locale.ROOT);
            route=new ConsumerRoute(type,"rss.email."+suffix,"rss.push.email."+suffix+"-mock-v1");
        }
    }
    LocalMockWorkers(String broker,LocalListenerFactory listeners,TraceProjector projector,KafkaTracePublisher publisher) {
        this.broker=broker;this.listeners=listeners;this.projector=projector;this.publisher=publisher;
    }
    public record Status(String mode,boolean traceWorkerAlive,int traceQueueCapacity,KafkaTracePublisher.Counts tracePublisher,List<LaneStatus> lanes) {}
    public record LaneStatus(String topic,String group,String state,long committedRecords) {}
    public Status status(){return new Status("MOCK_ONLY",projector.workerAlive(),publisher.capacity(),publisher.counts(),lanes.stream()
            .map(l->new LaneStatus(l.route.topic(),l.route.group(),l.state,l.processed.get())).toList());}

    public void start() {
        verifyBroker();
        for(var lane:lanes) {
            lane.thread=new Thread(()->consume(lane),"rss-mock-"+lane.route.type().name().toLowerCase(Locale.ROOT));
            lane.thread.setDaemon(true);lane.thread.start();
        }
    }
    private void verifyBroker() {
        Admin admin=Admin.create(Map.of("bootstrap.servers",broker,"default.api.timeout.ms",5000,"request.timeout.ms",3000,
                "client.id","rss-mock-preflight"));
        try {
            var nodes=admin.describeCluster().nodes().get(6,TimeUnit.SECONDS);
            if(nodes.size()!=1 || nodes.stream().anyMatch(n->!("127.0.0.1".equals(n.host()) && ("127.0.0.1:"+n.port()).equals(broker))))
                throw new IllegalStateException("Mock requires a single loopback-advertised broker");
            var topics=List.of("rss.email.realtime","rss.email.summary",KafkaTracePublisher.TOPIC);
            var descriptions=admin.describeTopics(topics).allTopicNames().get(6,TimeUnit.SECONDS);
            if(descriptions.size()!=3||descriptions.values().stream().anyMatch(t->t.partitions().isEmpty()))
                throw new IllegalStateException("Missing Mock topics");
        }catch(InterruptedException e){Thread.currentThread().interrupt();throw new IllegalStateException("Interrupted while checking Mock broker",e);}
        catch(ExecutionException|TimeoutException e){throw new IllegalStateException("Mock broker or topics are not ready",e);}
        finally{admin.close(Duration.ofSeconds(1));}
    }
    private void consume(Lane lane) {
        try(var session=PartitionConsumer.mockSession(broker,listeners.create(lane.route))) {
            lane.state="POLLING";
            while(!stopping) if(session.pollOnce().isPresent()) lane.processed.incrementAndGet();
            lane.state="STOPPED";
        }catch(RuntimeException failure){
            if(stopping){lane.state="STOPPED";return;}
            lane.state="STOPPED_ON_ERROR";
            LoggerFactory.getLogger(LocalMockWorkers.class).warn("Mock lane {} stopped; inspect then restart with same group. Failure: {}",
                    lane.route.topic(),failure.getClass().getSimpleName());
        }
    }
    @Override public void close() {
        stopping=true;
        long deadline=System.nanoTime()+Duration.ofSeconds(12).toNanos();
        for(var l:lanes) if(l.thread!=null) try{
            long left=Math.max(1,TimeUnit.NANOSECONDS.toMillis(deadline-System.nanoTime()));
            l.thread.join(left);
            if(l.thread.isAlive()) l.thread.interrupt();
        }catch(InterruptedException e){Thread.currentThread().interrupt();break;}
    }
}
