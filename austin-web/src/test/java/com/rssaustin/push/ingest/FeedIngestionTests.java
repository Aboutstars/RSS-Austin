package com.rssaustin.push.ingest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rssaustin.push.RssPushApplication;
import com.rssaustin.push.cron.job.FeedIngestJob;
import com.rssaustin.push.feed.FeedReader;
import com.rssaustin.push.ingest.config.FeedSettings;
import com.rssaustin.push.ingest.dao.FeedStore;
import com.rssaustin.push.ingest.service.FeedIngestion;
import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes={RssPushApplication.class,FeedIngestionTests.Fixture.class},
        webEnvironment=SpringBootTest.WebEnvironment.RANDOM_PORT,properties={
        "rss.ingest.enabled=true",
        "rss.ingest.sources[0].id=tech","rss.ingest.sources[0].url=https://tech.example.test/feed",
        "rss.ingest.sources[1].id=late","rss.ingest.sources[1].url=https://late.example.test/feed",
        "rss.ingest.sources[2].id=broken","rss.ingest.sources[2].url=https://broken.example.test/feed",
        "rss.ingest.sources[3].id=news","rss.ingest.sources[3].url=https://news.example.test/feed"})
@ActiveProfiles("rss-ingest-test")
class FeedIngestionTests {
    @Profile("rss-ingest-test") @TestConfiguration(proxyBeanMethods=false)
    static class Fixture {
        @Bean @Primary FakeReader testReader(){return new FakeReader();}
    }
    static FeedReader.Item item(String id,String title) {
        return new FeedReader.Item(id,title,"https://articles.example.test/item","example",Instant.parse("2026-01-03T03:00:00Z"));
    }
    static class FakeReader implements FeedReader {
        volatile boolean fail, unchanged, changeTitle;
        public Result read(URI uri,String etag,String lastModified) throws IOException {
            if (fail && uri.getHost().startsWith("late")) throw new HttpTimeoutException("fixture timeout");
            if (fail && uri.getHost().startsWith("broken")) throw new IOException("fixture parse error");
            if (unchanged && etag!=null) return new Result(true,null,null,List.of());
            return new Result(false,"\"etag1\"",null,List.of(item("id:a",changeTitle?"edited":"first"),item("id:b","second")));
        }
    }
    @Autowired FeedIngestion ingest; @Autowired FeedStore store; @Autowired FeedSettings settings;
    @Autowired FeedIngestJob job; @Autowired FakeReader reader; @Autowired JdbcTemplate jdbc; @Autowired ObjectMapper json;
    @LocalServerPort int port;
    private FeedSettings.Source tech(){return settings.sources().get(0);}
    @BeforeEach void clear(){
        jdbc.update("delete from rss_feed_item");jdbc.update("delete from rss_feed_state");
        reader.fail=false;reader.unchanged=false;reader.changeTitle=false;
    }
    private HttpResponse<String> get(String path)throws Exception {
        URI url=URI.create("http://127.0.0.1:"+port+"/api/manage/rss/"+path);
        return HttpClient.newHttpClient().send(HttpRequest.newBuilder(url).GET().build(),HttpResponse.BodyHandlers.ofString());
    }
    @Test void handlerToSqlToReadOnlyHttpAndCurrentValidators()throws Exception{
        job.ingest();
        assertEquals(8,jdbc.queryForObject("select count(*) from rss_feed_item",Integer.class));
        reader.changeTitle=true;job.ingest();
        assertEquals(2,store.source(tech()).duplicates());
        var view=get("items?sourceId=tech&limit=2");
        assertEquals(200,view.statusCode());
        var result=json.readTree(view.body());
        assertEquals(2,result.size());assertFalse(view.body().contains("edited"));
        assertTrue(view.body().contains("first"));
        reader.unchanged=true;job.ingest();
        var sources=json.readTree(get("sources").body());
        assertEquals(4,sources.path("sources").size());
        assertTrue(Math.abs(System.currentTimeMillis()-sources.at("/sources/0/lastSuccessMs").asLong())<10_000, "DB time is a UTC epoch");
        assertEquals("NOT_MODIFIED",sources.at("/sources/0/status").asText()); assertTrue(sources.path("enabled").asBoolean());
        assertEquals("\"etag1\"",jdbc.queryForObject("select etag from rss_feed_state where source_id='tech'",String.class));
        assertEquals(8,jdbc.queryForObject("select count(*) from rss_feed_item",Integer.class));
        assertEquals(404,get("items?sourceId=missing").statusCode());assertEquals(400,get("items?sourceId=tech&limit=101").statusCode());
    }
    @Test void isolateFailedSourcesAndReportPartialFailure(){
        reader.fail=true;
        var failure=assertThrows(IllegalStateException.class,job::ingest);
        assertTrue(failure.getMessage().contains("broken:FAILED"));assertTrue(failure.getMessage().contains("late:FAILED"));
        assertEquals(2,ingest.items("news",10).size()); // configured after both failures
        assertNull(store.source(settings.sources().get(1)).lastSuccessMs());
        reader.fail=false;job.ingest();assertEquals(8,jdbc.queryForObject("select count(*) from rss_feed_item",Integer.class));
    }
    @Test void parallelClaimsAndExpiredOwnerCannotWriteOrClearNewOwner()throws Exception{
        var start=new CountDownLatch(1);var pool=Executors.newFixedThreadPool(2);
        Callable<FeedStore.Lease> claim=()->{start.await();return store.claim(tech());};
        FeedStore.Lease old;
        try{
            var first=pool.submit(claim);var second=pool.submit(claim);start.countDown();
            var a=first.get(5,TimeUnit.SECONDS);var b=second.get(5,TimeUnit.SECONDS);
            assertNotEquals(a==null,b==null);old=a==null?b:a;
        }finally{pool.shutdownNow();}
        jdbc.update("update rss_feed_state set lease_until=0 where source_id='tech'");
        var fresh=store.claim(tech());assertNotNull(fresh);assertNotEquals(old.token(),fresh.token());
        var r=new FeedReader.Result(false,"\"current\"",null,List.of(item("id:r","row"),item("id:r","same row")));
        assertThrows(FeedStore.LostLease.class,()->store.commit(old,r));
        store.fail(old,"FAILED");assertEquals("BUSY",store.source(tech()).status());
        var counts=store.commit(fresh,r);assertEquals(1,counts.inserted());assertEquals(1,counts.duplicates());
        assertEquals(1,ingest.items("tech",100).size());
    }
    @Test void failingPageRollsBackInsertsAndValidators(){
        var lease=store.claim(tech());
        var invalid=new FeedReader.Result(false,"\"new\"",null,List.of(item("id:good","first"),item(null,"bad")));
        assertThrows(RuntimeException.class,()->store.commit(lease,invalid));store.fail(lease,"FAILED");
        assertEquals(0,ingest.items("tech",100).size());
        assertNull(store.claim(tech()).etag());
    }
    @Test void sourceIdsCannotSilentlyChangeUrlOrReuseValidators(){
        job.ingest();
        var replacement=new FeedSettings.Source("tech",URI.create("https://other.example.test/feed"));
        assertThrows(FeedStore.ChangedSource.class,()->store.claim(replacement));
        assertEquals("CONFIG_MISMATCH",store.source(replacement).status());
    }
    @Test void disabledJobDoesNotFetchOrTouchSql(){
        var disabled=new FeedIngestion(new FeedSettings(false,List.of(tech())),store,
                (u,e,l)->{throw new AssertionError("disabled reader invoked");});
        assertTrue(disabled.refresh().failed());
        assertEquals(0,jdbc.queryForObject("select count(*) from rss_feed_state",Integer.class));
    }
}
