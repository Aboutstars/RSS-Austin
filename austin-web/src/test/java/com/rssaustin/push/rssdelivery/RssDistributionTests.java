package com.rssaustin.push.rssdelivery;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rssaustin.push.RssPushApplication;
import com.rssaustin.push.feed.FeedReader;
import com.rssaustin.push.ingest.config.FeedSettings;
import com.rssaustin.push.ingest.dao.FeedStore;
import com.rssaustin.push.management.dto.ManagementOutput.Delivery;
import com.rssaustin.push.management.service.ManagementError;
import com.rssaustin.push.management.service.impl.ChannelSubmission;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.jdbc.core.JdbcTemplate;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

@SpringBootTest(classes=RssPushApplication.class,properties={
    "rss.ingest.sources[0].id=updates","rss.ingest.sources[0].url=https://updates.example.test/atom",
    "spring.datasource.url=jdbc:h2:mem:rssdist;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"})
class RssDistributionTests {
    @Autowired RssDeliveryStore db;
    @Autowired FeedStore feeds;
    @Autowired FeedSettings settings;
    @Autowired RssDistribution service;
    @Autowired JdbcTemplate jdbc;
    @MockBean ChannelSubmission sender;
    @Autowired ObjectMapper json;
    @BeforeEach void reset(){
        for(String t:List.of("rss_outbox","rss_digest_member","rss_subscription","rss_sub_guard","rss_feed_item","rss_feed_state"))jdbc.update("delete from "+t);
        when(sender.publish(anyString(),anyString(),anyString())).thenAnswer(x->new Delivery(x.getArgument(0),"KAFKA_ACCEPTED","fake publish acknowledgement"));
    }
    SubscriptionForm rule(String to,String key,String mode,boolean quiet){return new SubscriptionForm("reader","updates",key,mode,"EMAIL",to,quiet,true);}
    void ingest(String key,String title){
        var lease=feeds.claim(settings.sources().get(0));
        feeds.commit(lease,new FeedReader.Result(false,null,null,List.of(new FeedReader.Item("id:"+key,title,"https://example.test/read","市场 ＡＩ research",Instant.ofEpochMilli(10000)))));
    }
    @Test void perRecipientNotGlobalAndNoDuplicateOnReplay() throws Exception{
        db.save(null,rule("a@example.test","ai","REALTIME",false));db.save(null,rule("b@example.test","研究","REALTIME",false));db.save(null,rule("c@example.test","不会命中","REALTIME",false));
        ingest("one","研究动态");ingest("one","别名");
        var rows=db.deliveries(null,10);assertEquals(2,rows.size());assertEquals(2,rows.stream().map(RssDelivery::messageId).distinct().count());
        service.dispatch();service.dispatch();verify(sender,times(2)).publish(anyString(),eq("EMAIL"),anyString());
        assertTrue(db.deliveries(null,10).stream().allMatch(r->r.state().equals("KAFKA_ACCEPTED")&&r.attempts()==1));
        assertThrows(ManagementError.class,()->db.retry(rows.get(0).messageId()));
    }
    @Test void digestCloseIsStableAndLatePicksRollForward() throws Exception{
        var sub=db.save(null,rule("a@example.test","","DAILY",false));ingest("a","alpha");ingest("b","beta");
        String today=Instant.ofEpochMilli(db.now()).atZone(RssRules.ZONE).toLocalDate().toString();service.closeDaily(today);service.closeDaily(today);ingest("late","late arrival");
        var rows=db.deliveries(sub.id(),10);assertEquals(1,rows.size());assertEquals(2,rows.get(0).itemCount());
        var captured=org.mockito.ArgumentCaptor.forClass(String.class);service.dispatch();
        verify(sender,times(1)).publish(eq(rows.get(0).messageId()),eq("EMAIL"),captured.capture());
        var payload=json.readTree(captured.getValue());assertEquals("SUMMARY",payload.path("messageType").asText());assertTrue(payload.path("body").asText().contains("alpha"));
        assertEquals(LocalDate.parse(today).plusDays(1),jdbc.queryForObject("select bucket_date from rss_digest_member",(r,i)->r.getDate(1).toLocalDate()));
    }
    @Test void knownFailureOnlyAndSameIdOnExplicitRetry(){
        db.save(null,rule("a@example.test","","REALTIME",false));ingest("a","A");
        String id=db.deliveries(null,1).get(0).messageId();AtomicInteger calls=new AtomicInteger();
        when(sender.publish(eq(id),anyString(),anyString())).thenAnswer(x->new Delivery(id,calls.incrementAndGet()==1?"REJECTED":"UNKNOWN","test"));
        assertThrows(IllegalStateException.class,service::dispatch);assertEquals("REJECTED",db.deliveries(null,1).get(0).state());
        assertEquals("PENDING",db.retry(id).state());assertThrows(IllegalStateException.class,service::dispatch);
        assertThrows(ManagementError.class,()->db.retry(id));service.dispatch();assertEquals(2,calls.get());assertEquals(2,db.deliveries(null,1).get(0).attempts());
    }
    @Test void crashedClaimBecomesUnknownAndCannotBeRedispatched(){
        db.save(null,rule("a@example.test","","REALTIME",false));ingest("a","A");
        var row=db.deliveries(null,1).get(0);assertNotNull(db.claim(row.messageId()));
        jdbc.update("update rss_outbox set started_ms=1");assertThrows(IllegalStateException.class,service::dispatch);
        assertEquals("UNKNOWN",db.deliveries(null,1).get(0).state());assertThrows(ManagementError.class,()->db.retry(row.messageId()));verifyNoInteractions(sender);
    }
    @Test void quietBoundariesUseShanghai(){
        LocalDate day=LocalDate.of(2026,12,18);java.util.function.Function<String,Long> time=h->day.atTime(LocalTime.parse(h)).atZone(RssRules.ZONE).toInstant().toEpochMilli();
        assertEquals(time.apply("09:00"),RssRules.due(time.apply("00:00"),true));assertEquals(time.apply("09:00"),RssRules.due(time.apply("09:00"),true));
        assertEquals(time.apply("21:59"),RssRules.due(time.apply("21:59"),true));assertEquals(time.apply("09:00")+86400000L,RssRules.due(time.apply("22:00"),true));
        assertEquals(time.apply("23:59"),RssRules.due(time.apply("23:59"),false));
    }
    @Test void editPauseDeleteAndRuleIdentityProtectPendingRows(){
        var a=db.save(null,rule("a@example.test","","REALTIME",false));assertThrows(ManagementError.class,()->db.save(null,rule("a@example.test","other","REALTIME",false)));ingest("a","A");
        var pause=new SubscriptionForm("paused",a.sourceId(),a.keyword(),a.mode(),a.channel(),a.receiver(),true,false);db.save(a.id(),pause);
        assertEquals("CANCELLED",db.deliveries(null,1).get(0).state());ingest("b","B");service.dispatch();verifyNoInteractions(sender);
        db.delete(a.id());assertThrows(ManagementError.class,()->db.subscription(a.id()));assertNotNull(db.save(null,rule("a@example.test","","REALTIME",false)));
    }
    @Test void concurrentDrainPublishesOnlyOnce() throws Exception{
        db.save(null,rule("a@example.test","","REALTIME",false));ingest("one","news");
        var pool=Executors.newFixedThreadPool(2);
        try{var a=pool.submit(service::dispatch);var b=pool.submit(service::dispatch);a.get(5,TimeUnit.SECONDS);b.get(5,TimeUnit.SECONDS);}finally{pool.shutdownNow();}
        verify(sender,times(1)).publish(anyString(),anyString(),anyString());
    }
    @Test void invalidSubscriptionCannotSupplyArbitrarySourceOrRemoteTarget(){
        assertThrows(ManagementError.class,()->db.save(null,new SubscriptionForm("x","https://wrong.example.test","", "REALTIME","EMAIL","a@example.test",true,true)));
        assertThrows(ManagementError.class,()->db.save(null,new SubscriptionForm("x","updates","","REALTIME","FEISHU","https://wrong.example.test",true,true)));
    }
}
