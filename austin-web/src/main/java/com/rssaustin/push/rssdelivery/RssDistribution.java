package com.rssaustin.push.rssdelivery;

import com.rssaustin.push.cron.service.RssDistributionTasks;
import com.rssaustin.push.management.service.impl.ChannelSubmission;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.stereotype.Service;
import java.time.*;
import java.util.Set;

@Service
public final class RssDistribution implements RssDistributionTasks {
    private final RssDeliveryStore db; private final ChannelSubmission sender; private final String channel;
    public RssDistribution(RssDeliveryStore db, ChannelSubmission sender, Environment env){
        this.db=db;this.sender=sender;
        channel=env.acceptsProfiles(Profiles.of("feishu-webhook"))?"FEISHU":"EMAIL";
    }
    /** All rows not listed here are left for a later Admin run, never retried in a busy loop. */
    public String dispatch(){
        long now=db.now();int unknown=db.expire(now,channel),published=0,rejected=0;
        for(String id:db.due(channel,now)){
            var p=db.claim(id);if(p==null)continue;
            String outcome;
            try{outcome=sender.publish(id,p.channel(),p.payload()).status();}
            catch(RuntimeException failure){outcome="UNKNOWN";}
            if(!Set.of("KAFKA_ACCEPTED","REJECTED","UNKNOWN").contains(outcome))outcome="UNKNOWN";
            db.finish(id,outcome);
            switch(outcome){case "KAFKA_ACCEPTED"->published++;case "REJECTED"->rejected++;default->unknown++;}
        }
        var summary="channel="+channel+", accepted="+published+", rejected="+rejected+", unknown="+unknown;
        if(rejected>0||unknown>0)throw new IllegalStateException(summary+"; inspect original delivery records; no automatic requeue");
        return summary;
    }
    public String closeDaily(String arg){
        var today=Instant.ofEpochMilli(db.now()).atZone(RssRules.ZONE).toLocalDate();
        LocalDate cutoff=arg==null||arg.isBlank()?today.minusDays(1):LocalDate.parse(arg.trim());
        if(cutoff.isAfter(today))throw new IllegalArgumentException("不能提前关闭未来日期");
        int n=0;for(var group:db.candidates(cutoff))if(db.closeDigest(group))n++;
        return "through="+cutoff+", created="+n;
    }
}
