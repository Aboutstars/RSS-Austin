package com.rssaustin.push.management.service.impl;
import com.rssaustin.push.trace.*;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
class ChannelEvidenceTests {
    private TraceTimeline.Attempt attempt(TraceEvent.Status status){
        return new TraceTimeline.Attempt(TraceEvent.Kind.CONSUME,UUID.randomUUID(),TraceEvent.Stage.CHANNEL,status.name(),
                "OBSERVED_ONLY",Set.of(),List.of(new TraceTimeline.Node(UUID.randomUUID(),1,TraceEvent.Stage.CHANNEL,status,1)));
    }
    @Test void onlyObservedChannelNodesCount(){
        var accepted=attempt(TraceEvent.Status.SMTP_ACCEPTED);
        assertEquals("NO_VISIBLE_RECORDS",ChannelEvidence.observed(new TraceTimeline.Snapshot("NO_VISIBLE_RECORDS",List.of()),"EMAIL"));
        assertEquals("SMTP_ACCEPTED",ChannelEvidence.observed(new TraceTimeline.Snapshot("OBSERVED_ONLY",List.of(accepted)),"EMAIL"));
        assertEquals("CONFLICT",ChannelEvidence.observed(new TraceTimeline.Snapshot("OBSERVED_ONLY",List.of(accepted)),"FEISHU"));
        assertEquals("MULTIPLE_OUTCOMES",ChannelEvidence.observed(new TraceTimeline.Snapshot("OBSERVED_ONLY",List.of(accepted,attempt(TraceEvent.Status.FAILED))),"EMAIL"));
        assertEquals("RESULT_NOT_OBSERVED",ChannelEvidence.observed(new TraceTimeline.Snapshot("OBSERVED_ONLY",List.of(attempt(TraceEvent.Status.STARTED))),"EMAIL"));
    }
}
