package com.rssaustin.push.management.controller;
import com.rssaustin.push.consumer.LocalMockWorkers;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;
@RestController
@ConditionalOnProperty(name="rss.push.mock-runtime.enabled",havingValue="true")
public class MockRuntimeStatusController {
    private final LocalMockWorkers workers;
    public MockRuntimeStatusController(LocalMockWorkers workers){this.workers=workers;}
    @GetMapping("/api/manage/mock-runtime") public LocalMockWorkers.Status status(){return workers.status();}
}
