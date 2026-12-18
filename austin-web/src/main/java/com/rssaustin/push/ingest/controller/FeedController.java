package com.rssaustin.push.ingest.controller;

import com.rssaustin.push.ingest.dao.FeedStore;
import com.rssaustin.push.ingest.service.FeedIngestion;
import java.util.List;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/manage/rss")
public class FeedController {
    private final FeedIngestion service;
    public FeedController(FeedIngestion service) { this.service=service; }
    @GetMapping("/sources") public FeedIngestion.Sources sources() { return service.sources(); }
    @GetMapping("/items") public List<FeedStore.ItemView> items(@RequestParam String sourceId,
            @RequestParam(defaultValue="20") int limit) {
        if (limit<1 || limit>100) throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Limit must be 1–100");
        if (!service.known(sourceId)) throw new ResponseStatusException(HttpStatus.NOT_FOUND,"Unknown source");
        return service.items(sourceId,limit);
    }
}
