package com.rssaustin.push.management;

import com.fasterxml.jackson.databind.*;
import com.rssaustin.push.RssPushApplication;
import com.rssaustin.push.cron.service.*;
import com.rssaustin.push.management.service.impl.SqlManagementService;
import com.rssaustin.send.application.*;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.*;
import com.rssaustin.send.support.ControlledMessagePublisher;
import java.net.URI;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;



/** Real HTTP and H2 SQL; external job admin and broker admission are isolated. */
@org.springframework.test.context.ActiveProfiles("management-http-test")
@SpringBootTest(classes={RssPushApplication.class,ManagementHttpTests.Fixtures.class}, webEnvironment=SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties={"spring.datasource.url=jdbc:h2:mem:mghttp;MODE=MySQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1","spring.sql.init.mode=always","xxl.job.enabled=false"})
class ManagementHttpTests {
    @LocalServerPort int port;
    @Autowired ObjectMapper json;
    @Autowired SqlManagementService service;
    @Autowired TestAdmin admin;
    @Autowired ControlledMessagePublisher publisher;
    @org.springframework.context.annotation.Profile("management-http-test")
    @TestConfiguration(proxyBeanMethods=false)
    static class Fixtures {
        @Bean @Primary TestAdmin fixtureAdmin(){return new TestAdmin();}
        @Bean ControlledMessagePublisher fixturePublisher(){return new ControlledMessagePublisher();}
    }
    static class TestAdmin implements JobAdminService {
        final List<String> operations=new ArrayList<>();
        JobSnapshot snapshot;
        public int create(long id,String name,String cron){operations.add("create:"+id);snapshot=new JobSnapshot(77,name,cron,false,0);return 77;}
        public void update(int j,long id,String name,String cron){snapshot=new JobSnapshot(j,name,cron,false,0);}
        public void start(int j){operations.add("start:"+j);}
        public void stop(int j){operations.add("stop:"+j);}
        public void trigger(int j){operations.add("trigger:"+j);}
        public void remove(int j){operations.add("remove:"+j);}
        public JobSnapshot get(int j){return snapshot;}
        public List<JobSnapshot> list(){return snapshot==null?List.of():List.of(snapshot);}
    }
    final HttpClient http=HttpClient.newHttpClient();
    record Answer(int status,JsonNode json){}
    Answer call(String method,String path,Object input)throws Exception{
        String payload=input==null?"":json.writeValueAsString(input);
        var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+"/api/manage"+path)).header("Content-Type","application/json")
                .method(method,HttpRequest.BodyPublishers.ofString(payload)).build();
        var res=http.send(req,HttpResponse.BodyHandlers.ofString());
        return new Answer(res.statusCode(),res.body().isEmpty()?null:json.readTree(res.body()));
    }
    long successfulId(Answer a){assertEquals(200,a.status(),()->String.valueOf(a.json()));return a.json().required("id").asLong();}
    Map<String,Object> form(long account,String mode){
        var f=new HashMap<String,Object>(); f.put("name","newsletter");f.put("owner","R&D");f.put("mode",mode);f.put("receiverType","EMAIL");
        f.put("channel","EMAIL");f.put("category","NOTICE");f.put("shield","NONE");f.put("accountId",account);
        f.put("subject","Hello {$person}");f.put("body","{$body}");if(mode.equals("SCHEDULED"))f.put("cron","0");return f;
    }
    @Test void accountTemplateCrudTestRecallAndLocalEvidence()throws Exception{
        String ref="qq-smtp"; var f=Map.of("name","account-"+UUID.randomUUID(),"channel","EMAIL","configRef",ref);
        assertEquals(400,call("POST","/accounts",Map.of("name","invalid","channel","EMAIL","configRef","arbitrary-value")).status());
        long aid=successfulId(call("POST","/accounts",f));
        assertEquals(ref,call("GET","/accounts/"+aid,null).json().path("configRef").asText());
        var data=new HashMap<>(f);data.put("name",f.get("name")+"-renamed");assertEquals(200,call("PUT","/accounts/"+aid,data).status());
        long id=successfulId(call("POST","/templates",form(aid,"REALTIME")));
        assertEquals(409,call("DELETE","/accounts/"+aid,null).status());
        var edited=form(aid,"REALTIME");edited.put("name","edited-unique");assertEquals(200,call("PUT","/templates/"+id,edited).status());
        assertEquals(1,call("GET","/templates?q=edited-unique",null).json().size());
        assertEquals(400,call("POST","/templates/"+id+"/test",Map.of("receiver","reader@example.com","variables",Map.of("person","A"))).status());
        publisher.reset();
        var sample=Map.of("receiver","reader@example.com","variables",Map.of("person","Reader","body","actual text"));
        var accepted=call("POST","/templates/"+id+"/test",sample);
        assertEquals(202,accepted.status());assertEquals("KAFKA_ACCEPTED",accepted.json().path("status").asText());
        String mid=accepted.json().path("messageId").asText();
        assertEquals("Hello Reader",publisher.messages.get(0).subject());assertEquals("actual text",publisher.messages.get(0).body());
        var trace=call("GET","/traces/template?templateId="+id+"&date="+LocalDate.now(ZoneOffset.UTC),null);
        assertEquals(200,trace.status(),()->String.valueOf(trace.json()));assertEquals(1,trace.json().at("/counts/KAFKA_ACCEPTED").asInt());
        assertEquals(mid,trace.json().at("/rows/0/messageId").asText());
        long clone=successfulId(call("POST","/templates/"+id+"/copy",null));assertNotEquals(clone,id);
        assertEquals("RECALLED",call("POST","/templates/"+id+"/recall",null).json().path("status").asText());
        assertEquals(409,call("POST","/templates/"+id+"/test",sample).status());
        assertEquals(204,call("POST","/templates/batch-delete",Map.of("ids",List.of(id,clone))).status());
        assertEquals(404,call("GET","/templates/"+id,null).status());assertEquals(204,call("DELETE","/accounts/"+aid,null).status());
    }
    @Test void adminOnlyScheduleAudienceAndDispatch()throws Exception{
        long aid=successfulId(call("POST","/accounts",Map.of("name","scheduled-account","channel","EMAIL","configRef","qq-smtp")));
        long id=successfulId(call("POST","/templates",form(aid,"SCHEDULED")));assertTrue(admin.operations.contains("create:"+id));
        var sched=call("GET","/templates/"+id+"/schedule",null);
        assertEquals("0",sched.json().path("cron").asText());assertEquals(409,call("POST","/templates/"+id+"/trigger",null).status());
        String boundary="rssboundary", csv="userId,person,body\r\nreader@example.com,Reader,\"quoted, text\"\r\n";
        String content="--"+boundary+"\r\nContent-Disposition: form-data; name=\"file\"; filename=\"sample.csv\"\r\nContent-Type: text/csv\r\n\r\n"+csv+"\r\n--"+boundary+"--\r\n";
        var req=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+"/api/manage/templates/"+id+"/audience"))
                .header("X-RSS-Client","RSS-Austin").header("Content-Type","multipart/form-data; boundary="+boundary)
                .POST(HttpRequest.BodyPublishers.ofString(content)).build();
        var res=http.send(req,HttpResponse.BodyHandlers.ofString());assertEquals(200,res.statusCode(),res::body);assertEquals(1,json.readTree(res.body()).path("rows").asInt());
        assertEquals(409,call("POST","/templates/"+id+"/start",null).status());assertEquals(204,call("POST","/templates/"+id+"/trigger",null).status());assertTrue(admin.operations.contains("trigger:77"));
        publisher.reset();
        service.dispatch(id);assertEquals("quoted, text",publisher.messages.get(0).body());assertEquals(1,call("GET","/traces/template?templateId="+id,null).json().at("/counts/KAFKA_ACCEPTED").asInt());
        call("POST","/templates/"+id+"/recall",null);assertTrue(admin.operations.contains("stop:77"));call("DELETE","/templates/"+id,null);assertTrue(admin.operations.contains("remove:77"));
    }
    @Test void crossOriginCannotMutateManagement()throws Exception{
        var request=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+"/api/manage/accounts")).header("Origin","https://elsewhere.invalid")
                .header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString("{}")).build();
        assertEquals(403,http.send(request,HttpResponse.BodyHandlers.ofString()).statusCode());
    }
    @Autowired org.springframework.jdbc.core.JdbcTemplate sql;
    @Test void partialRunResumesOnlyUnclaimedAndExplicitRetryKeepsIdAcrossRestart()throws Exception{
        long aid=successfulId(call("POST","/accounts",Map.of("name","ledger-"+UUID.randomUUID(),"channel","EMAIL","configRef","qq-smtp")));
        long id=successfulId(call("POST","/templates",form(aid,"SCHEDULED")));
        service.saveAudience(id,"safe.csv","userId,person,body\na@example.test,A,frozen\nb@example.test,B,frozen\nc@example.test,C,frozen".getBytes(StandardCharsets.UTF_8));
        publisher.reset();
        var index=new java.util.concurrent.atomic.AtomicInteger();
        publisher.next=()->switch(index.incrementAndGet()){
            case 1->java.util.concurrent.CompletableFuture.completedFuture(com.rssaustin.send.publish.PublishResult.CONFIRMED);
            case 2->java.util.concurrent.CompletableFuture.completedFuture(com.rssaustin.send.publish.PublishResult.REJECTED);
            default->java.util.concurrent.CompletableFuture.failedFuture(new IllegalStateException("fixture-uncertain"));
        };
        String key="xxl-77-12345", base="/templates/"+id+"/runs/"+key;
        assertThrows(RuntimeException.class,()->service.dispatch(id,key));
        var rows=call("GET",base,null).json();assertEquals(3,rows.size());
        assertEquals("KAFKA_ACCEPTED",rows.get(0).path("state").asText());
        assertEquals("REJECTED",rows.get(1).path("state").asText());
        assertEquals("UNKNOWN",rows.get(2).path("state").asText());
        service.saveAudience(id,"changed.csv","userId,person,body\nnew@example.test,Z,changed".getBytes(StandardCharsets.UTF_8));
        assertThrows(RuntimeException.class,()->service.dispatch(id,key));
        assertEquals(0,call("POST",base+"/resume",Map.of()).json().path("processed").intValue());
        assertEquals(409,call("POST",base+"/rows/1/retry",Map.of()).status());assertEquals(409,call("POST",base+"/rows/3/retry",Map.of()).status());
        assertEquals(3,publisher.messages.size());publisher.next=()->java.util.concurrent.CompletableFuture.completedFuture(com.rssaustin.send.publish.PublishResult.CONFIRMED);
        var retry=call("POST",base+"/rows/2/retry",Map.of());assertEquals(200,retry.status());
        assertEquals(rows.get(1).path("messageId").asText(),retry.json().path("messageId").asText());
        assertEquals("b@example.test",publisher.messages.get(3).receiver());assertEquals("frozen",publisher.messages.get(3).body());
        assertEquals(2,call("GET",base,null).json().get(1).path("attempts").intValue());
        assertEquals(409,call("POST",base+"/rows/2/retry",Map.of()).status());
        String staleId=rows.get(2).path("messageId").asText();
        sql.update("update mg_delivery set stage='SUBMITTING' where message_id=?",staleId);
        sql.update("insert into mg_submit_claim(message_id,claimed_ms) values(?,1)",staleId);
        assertEquals(1,call("POST","/recovery/stale-submissions",Map.of()).json().path("markedUnknown").intValue());
        assertEquals(409,call("POST",base+"/rows/3/retry",Map.of()).status());
        assertEquals(4,publisher.messages.size());assertEquals(200,call("GET","/templates/"+id+"/runs",null).status());
        assertEquals(204,call("DELETE","/templates/"+id,null).status());assertEquals(204,call("DELETE","/accounts/"+aid,null).status());
    }
    @Test void reconciliationDetectsDriftAndOnlyRelinksUniqueOwnedJob()throws Exception{
        long aid=successfulId(call("POST","/accounts",Map.of("name","audit-"+UUID.randomUUID(),"channel","EMAIL","configRef","qq-smtp")));
        long id=successfulId(call("POST","/templates",form(aid,"SCHEDULED")));
        admin.snapshot=new JobSnapshot(77,"wrong","0",false,0,"999999");
        assertTrue(service.reconcileSchedules().stream().anyMatch(f->f.kind().equals("WRONG_TEMPLATE")&&f.templateId()==id));
        assertEquals(409,call("POST","/templates/"+id+"/stop",Map.of()).status());
        admin.snapshot=new JobSnapshot(78,"valid","0",false,0,String.valueOf(id));
        var kinds=service.reconcileSchedules().stream().map(SqlManagementService.ScheduleDifference::kind).toList();
        assertTrue(kinds.contains("MISSING_JOB"));assertTrue(kinds.contains("ORPHAN_JOB"));
        assertEquals(409,call("POST","/recovery/schedules/"+id+"/bind/77",Map.of()).status());
        assertEquals(204,call("POST","/recovery/schedules/"+id+"/bind/78",Map.of()).status());
        assertFalse(service.reconcileSchedules().stream().anyMatch(f->Objects.equals(f.templateId(),id)||Objects.equals(f.jobId(),78)));
        assertEquals(204,call("DELETE","/templates/"+id,null).status());assertEquals(204,call("DELETE","/accounts/"+aid,null).status());
    }
    @Test void interruptedUntouchedSnapshotCanResumeWithoutNewIdsOrDuplicatePublishes()throws Exception{
        long aid=successfulId(call("POST","/accounts",Map.of("name","snapshot-"+UUID.randomUUID(),"channel","EMAIL","configRef","qq-smtp")));
        long id=successfulId(call("POST","/templates",form(aid,"SCHEDULED")));
        service.saveAudience(id,"safe.csv","userId,person,body\noriginal@example.test,A,original".getBytes(StandardCharsets.UTF_8));
        publisher.reset();String key="xxl-77-111", base="/templates/"+id+"/runs/"+key;
        service.snapshotRun(id,key);assertEquals(0,publisher.messages.size());
        var row=call("GET",base,null).json().get(0);assertEquals("READY",row.path("state").asText());
        service.saveAudience(id,"changed.csv","userId,person,body\nother@example.test,B,changed".getBytes(StandardCharsets.UTF_8));
        assertEquals(1,call("POST",base+"/resume",Map.of()).json().path("processed").intValue());
        service.dispatch(id,key);assertEquals(1,publisher.messages.size());
        assertEquals(row.path("messageId").asText(),publisher.messages.get(0).messageId());
        assertEquals("original",publisher.messages.get(0).body());assertEquals("original@example.test",publisher.messages.get(0).receiver());
        assertEquals(204,call("DELETE","/templates/"+id,null).status());assertEquals(204,call("DELETE","/accounts/"+aid,null).status());
    }
}
