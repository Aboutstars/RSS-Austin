package com.rssaustin.push.ingest.dao;

import com.rssaustin.push.feed.FeedReader;
import com.rssaustin.push.ingest.config.FeedSettings.Source;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Map;
import java.util.List;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

@Repository
public class FeedStore {
    public record Lease(String id, String token, String etag, String lastModified) {}
    public record Counts(int inserted, int duplicates) {}
    public record SourceView(String id, String status, Long lastAttemptMs, Long lastSuccessMs, int inserted, int duplicates) {}
    public record ItemView(String sourceId, String itemHash, String title, String link, String summary, Long publishedMs, long collectedMs) {}
    public static class ChangedSource extends RuntimeException {}
    public static class LostLease extends RuntimeException {}
    private final JdbcTemplate db;
    private final TransactionTemplate tx;
    private final com.rssaustin.push.rssdelivery.RssDeliveryStore delivery;

    public FeedStore(JdbcTemplate db, TransactionTemplate tx, com.rssaustin.push.rssdelivery.RssDeliveryStore delivery) { this.db=db; this.tx=tx; this.delivery=delivery; }
    private long databaseTime() {
        // Request an epoch rather than interpreting the database session wall clock in a JDBC time zone.
        return db.queryForObject("SELECT UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3))",
                (r,i)->r.getBigDecimal(1).movePointRight(3).longValue());
    }
    private static String hash(String s) {
        try { return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(s.getBytes(StandardCharsets.UTF_8))); }
        catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }
    private static String cut(String s,int max) {
        if (s==null || s.length()<=max) return s;
        int end=max;
        if (Character.isHighSurrogate(s.charAt(end-1))) end--;
        return s.substring(0,end);
    }
    /** No DB transaction is held during network I/O. All hosts share the DB clock. */
    public Lease claim(Source source) {
        String fingerprint=hash(source.url().toASCIIString());
        if (db.queryForObject("select count(*) from rss_feed_state where source_id=?",Integer.class,source.id())==0) {
            try { db.update("insert into rss_feed_state(source_id,url_hash,last_status) values(?,?,'UNSEEN')",source.id(),fingerprint); }
            catch (DuplicateKeyException alreadyCreated) { /* Another worker initialized this source. */ }
        }
        return tx.execute(s-> {
            var previous=db.queryForMap("select url_hash,lease_until,etag,last_modified from rss_feed_state where source_id=? for update",source.id());
            if (!fingerprint.equals(previous.get("url_hash"))) throw new ChangedSource();
            long now=databaseTime();
            Number until=(Number)previous.get("lease_until");
            if (until!=null && until.longValue()>now) return null;
            String token=UUID.randomUUID().toString();
            db.update("update rss_feed_state set lease_token=?,lease_until=?,last_attempt_ms=?,last_status='RUNNING',last_inserted=0,last_duplicate=0 where source_id=?",
                    token,now+120_000,now,source.id());
            return new Lease(source.id(),token,(String)previous.get("etag"),(String)previous.get("last_modified"));
        });
    }
    /** Lock/check the fence before all inserts; HTTP validators and item inserts commit together. */
    public Counts commit(Lease lease,FeedReader.Result result) {
        return tx.execute(s-> {
            var ownership=db.queryForMap("select lease_token,lease_until from rss_feed_state where source_id=? for update",lease.id());
            long now=databaseTime();
            if (!lease.token().equals(ownership.get("lease_token")) || ((Number)ownership.get("lease_until")).longValue()<=now) throw new LostLease();
            if (result.notModified() && lease.etag()==null && lease.lastModified()==null)
                throw new IllegalArgumentException("Unexpected 304 without validators");
            int inserted=0,duplicates=0;
            if (!result.notModified()) {
                var subscriptions=delivery.activeForIngest(lease.id());
                for (var item: result.items()) {
                    try {
                        db.update("insert into rss_feed_item(source_id,item_hash,title,link,summary,published_ms,collected_ms) values(?,?,?,?,?,?,?)",
                                lease.id(),hash(item.identifier()),cut(item.title()==null?"":item.title(),512),cut(item.link(),8192),cut(item.summary(),4000),
                                item.publishedAt()==null?null:item.publishedAt().toEpochMilli(),now);
                        inserted++;
                    } catch (DuplicateKeyException existing) { duplicates++; continue; }
                    delivery.onItem(subscriptions,lease.id(),hash(item.identifier()),item.title(),item.link(),item.summary(),now);
                }
            }
            String etag=result.etag()==null&&result.notModified()?lease.etag():result.etag();
            String modified=result.lastModified()==null&&result.notModified()?lease.lastModified():result.lastModified();
            // Never truncate a validator: a different value is not equivalent.
            if (etag!=null && etag.length()>512) etag=null;
            if (modified!=null && modified.length()>128) modified=null;
            db.update("update rss_feed_state set etag=?,last_modified=?,last_status=?,last_success_ms=?,last_inserted=?,last_duplicate=?,lease_token=null,lease_until=null where source_id=? and lease_token=?",
                    etag,modified,result.notModified()?"NOT_MODIFIED":"OK",now,inserted,duplicates,lease.id(),lease.token());
            return new Counts(inserted,duplicates);
        });
    }
    public void fail(Lease lease,String status) {
        db.update("update rss_feed_state set last_status=?,lease_token=null,lease_until=null where source_id=? and lease_token=?",status,lease.id(),lease.token());
    }
    /** Resolve the complete configured catalog in a bounded query, preserving operator ordering. */
    public List<SourceView> sources(List<Source> configured) {
        if (configured.isEmpty()) return List.of();
        Map<String,String> fingerprints=new HashMap<>();
        for (var src:configured) fingerprints.put(src.id(),hash(src.url().toASCIIString()));
        var markers=String.join(",",Collections.nCopies(configured.size(),"?"));
        long now=databaseTime();
        var rows=db.query("select * from rss_feed_state where source_id in ("+markers+")",(r,n)->{
            String id=r.getString("source_id"), status=r.getString("last_status");
            if (!fingerprints.get(id).equals(r.getString("url_hash"))) status="CONFIG_MISMATCH";
            else if ("RUNNING".equals(status)) status=r.getLong("lease_until")>now?"BUSY":"LEASE_EXPIRED";
            return new SourceView(id,status,r.getObject("last_attempt_ms",Long.class),r.getObject("last_success_ms",Long.class),
                    r.getInt("last_inserted"),r.getInt("last_duplicate"));
        },configured.stream().map(Source::id).toArray());
        Map<String,SourceView> states=new HashMap<>();
        for (var row:rows) states.put(row.id(),row);
        return configured.stream().map(s->states.getOrDefault(s.id(),new SourceView(s.id(),"UNSEEN",null,null,0,0))).toList();
    }
    public SourceView source(Source source) { return sources(List.of(source)).get(0); }
    public List<ItemView> items(String id,int limit) {
        return db.query("select source_id,item_hash,title,link,summary,published_ms,collected_ms from rss_feed_item where source_id=? order by collected_ms desc,item_hash limit ?",
                (r,n)->new ItemView(r.getString(1),r.getString(2),r.getString(3),r.getString(4),r.getString(5),r.getObject(6,Long.class),r.getLong(7)),id,limit);
    }
}
