package com.rssaustin.push.ingest.service;

import com.rssaustin.push.cron.service.FeedRefresh;
import com.rssaustin.push.feed.FeedReader;
import com.rssaustin.push.ingest.config.FeedSettings;
import com.rssaustin.push.ingest.dao.FeedStore;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.springframework.stereotype.Service;

@Service
public final class FeedIngestion implements FeedRefresh {
    private final FeedSettings config; private final FeedStore db; private final FeedReader reader;
    public FeedIngestion(FeedSettings config, FeedStore db, FeedReader reader) {this.config=config;this.db=db;this.reader=reader;}
    public record Sources(boolean enabled,List<FeedStore.SourceView> sources) {}
    public Sources sources() {return new Sources(config.enabled(),db.sources(config.sources()));}
    public boolean known(String sourceId) {return config.sources().stream().anyMatch(s->s.id().equals(sourceId));}
    public List<FeedStore.ItemView> items(String sourceId,int limit) {return db.items(sourceId,limit);}
    @Override public Outcome refresh() {
        if (!config.enabled()) return new Outcome("RSS ingest disabled",true);
        var notes=new ArrayList<String>(); boolean failed=false;
        for (var src:config.sources()) {
            if (Thread.currentThread().isInterrupted()) { notes.add(src.id()+":SKIPPED_INTERRUPTED");failed=true;continue; }
            FeedStore.Lease lease=null;
            try {
                lease=db.claim(src);
                if (lease==null) { notes.add(src.id()+":BUSY");continue; }
                var response=reader.read(src.url(),lease.etag(),lease.lastModified());
                var counts=db.commit(lease,response);
                notes.add(src.id()+":"+(response.notModified()?"NOT_MODIFIED":"OK")+"(new="+counts.inserted()+",duplicate="+counts.duplicates()+")");
            } catch (FeedStore.ChangedSource changed) {
                notes.add(src.id()+":CONFIG_MISMATCH"); failed=true;
            } catch (FeedStore.LostLease lost) {
                notes.add(src.id()+":LEASE_LOST"); failed=true;
            } catch (IOException | RuntimeException | InterruptedException problem) {
                String status=problem instanceof InterruptedException?"INTERRUPTED":"FAILED";
                if (problem instanceof InterruptedException) Thread.currentThread().interrupt();
                if (lease!=null) try {db.fail(lease,status);} catch (RuntimeException unavailable) {status+="_WRITEBACK_FAILED";}
                // Do not leak feed URLs, credentials, response content or exception messages in job logs.
                notes.add(src.id()+":"+status);failed=true;
            }
        }
        return new Outcome(String.join("; ",notes),failed);
    }
}
