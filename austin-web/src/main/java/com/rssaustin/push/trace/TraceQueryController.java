package com.rssaustin.push.trace;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Profile;
import org.springframework.core.env.Environment;
import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;
import java.util.Map;

@RestController
@Profile("local-trace")
@ConditionalOnProperty(name="rss.push.trace.query-enabled",havingValue="true")
public class TraceQueryController {
    private final TraceTimeline timeline;

    public TraceQueryController(TraceTimeline timeline,Environment env) {
        if (!"127.0.0.1".equals(env.getProperty("server.address")))
            throw new IllegalArgumentException("Trace query requires explicit loopback binding");
        this.timeline = timeline;
    }

    @PostMapping(path="/local/trace/query",consumes=MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<?> query(@RequestBody Map<String,Object> request) {
        if (request.size()!=1 || !(request.get("messageId") instanceof String id) || !TraceEvent.idAllowed(id))
            return ResponseEntity.badRequest().body(Map.of("evidence","INVALID_ID"));
        try {
            return ResponseEntity.ok(timeline.read(id));
        } catch (RuntimeException unavailable) {
            return ResponseEntity.status(503).body(Map.of("evidence","TRACE_UNAVAILABLE"));
        }
    }
}
