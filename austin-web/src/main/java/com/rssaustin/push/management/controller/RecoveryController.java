package com.rssaustin.push.management.controller;

import com.rssaustin.push.management.dao.RunLedger;
import com.rssaustin.push.management.dto.ManagementOutput.Delivery;
import com.rssaustin.push.management.service.impl.SqlManagementService;
import org.springframework.web.bind.annotation.*;
import java.util.List;
import java.util.Map;

/** Local-only management filter covers every route. No operation republishes an unknown message. */
@RestController
@RequestMapping("/api/manage")
public class RecoveryController {
    private final SqlManagementService service;
    public RecoveryController(SqlManagementService service){this.service=service;}
    @GetMapping("/templates/{id}/runs")
    public List<RunLedger.Run> runs(@PathVariable long id,@RequestParam(defaultValue="20") int limit){return service.runs(id,limit);}
    @GetMapping("/templates/{id}/runs/{key}")
    public List<RunLedger.Row> details(@PathVariable long id,@PathVariable String key){return service.rows(id,key);}
    @PostMapping("/templates/{id}/runs/{key}/resume")
    public Map<String,Integer> resume(@PathVariable long id,@PathVariable String key){return Map.of("processed",service.resume(id,key));}
    @PostMapping("/templates/{id}/runs/{key}/rows/{row}/retry")
    public Delivery retry(@PathVariable long id,@PathVariable String key,@PathVariable int row){return service.retry(id,key,row);}
    @PostMapping("/recovery/stale-submissions")
    public Map<String,Integer> stale(){return Map.of("markedUnknown",service.markStale());}
    @GetMapping("/recovery/schedules")
    public List<SqlManagementService.ScheduleDifference> audit(){return service.reconcileSchedules();}
    @PostMapping("/recovery/schedules/{templateId}/bind/{jobId}")
    public org.springframework.http.ResponseEntity<Void> bind(@PathVariable long templateId,@PathVariable int jobId){
        service.repairBinding(templateId,jobId);return org.springframework.http.ResponseEntity.noContent().build();
    }
}
