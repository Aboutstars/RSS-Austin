package com.rssaustin.push.management.service.impl;

import com.rssaustin.push.management.dto.ManagementOutput.*;
import com.rssaustin.push.trace.*;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import java.time.Duration;
import java.util.*;

@Component
public class ChannelEvidence {
    private final ObjectProvider<TraceTimeline> timelines;
    private final boolean enabled;
    public ChannelEvidence(ObjectProvider<TraceTimeline> timelines,@Value("${rss.push.trace.query-enabled:false}") boolean enabled){
        this.timelines=timelines;this.enabled=enabled;
    }
    /** At most 100 lookups, stopping after the time budget or the first datastore failure. */
    public List<ObservedRow> enrich(List<TraceRow> source){
        var timeline=enabled?timelines.getIfAvailable():null;
        var result=new ArrayList<ObservedRow>(source.size());
        long deadline=System.nanoTime()+Duration.ofSeconds(3).toNanos();int queries=0;boolean unavailable=false;
        for(var row:source){
            String state;
            if(timeline==null) state="TRACE_DISABLED";
            else if(unavailable)state="TRACE_UNAVAILABLE";
            else if(queries>=100||System.nanoTime()>deadline)state="NOT_QUERIED";
            else{
                queries++;try{state=observed(timeline.read(row.messageId()),row.channel());}
                catch(RuntimeException offline){unavailable=true;state="TRACE_UNAVAILABLE";}
            }
            result.add(new ObservedRow(row.messageId(),row.templateId(),row.channel(),row.receiver(),row.stage(),row.at(),state));
        }return result;
    }
    static String observed(TraceTimeline.Snapshot snapshot,String channel){
        if(snapshot.attempts().isEmpty())return "NO_VISIBLE_RECORDS";
        var outcomes=new LinkedHashSet<String>();
        for(var attempt:snapshot.attempts()){
            if(!attempt.conflictingStages().isEmpty())return "CONFLICT";
            for(var n:attempt.nodes()){
                if(n.stage()!=TraceEvent.Stage.CHANNEL||n.status()==TraceEvent.Status.STARTED)continue;
                String status=n.status().name();
                if((status.equals("SMTP_ACCEPTED")&&!channel.equals("EMAIL"))
                   ||(status.equals("FEISHU_ACCEPTED")&&!channel.equals("FEISHU"))
                   ||(status.equals("MOCK_ACCEPTED")&&!channel.equals("EMAIL")))return "CONFLICT";
                outcomes.add(status);
            }
        }
        if(outcomes.isEmpty())return "RESULT_NOT_OBSERVED";
        return outcomes.size()==1?outcomes.iterator().next():"MULTIPLE_OUTCOMES";
    }
}
