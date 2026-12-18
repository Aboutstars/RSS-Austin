package com.rssaustin.send;

import com.rssaustin.push.RssPushApplication;
import com.rssaustin.send.support.*;
import com.rssaustin.send.publish.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.*;
import java.util.concurrent.*;
import java.util.stream.Stream;
import static com.rssaustin.send.SendRequestParserTests.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes={RssPushApplication.class,SendTestConfiguration.class})
@AutoConfigureMockMvc
class SendHttpTests {
    @Autowired MockMvc mvc;
    @Autowired ControlledMessagePublisher publisher;

    @BeforeEach void reset() { publisher.reset(); }

    ResultActions send(String raw) throws Exception {
        return mvc.perform(post("/send").contentType("application/json").content(raw));
    }

    MvcResult expect(String raw, int code, String label, int count) throws Exception {
        var result = send(raw).andExpect(status().is(code)).andExpect(jsonPath("$.status").value(label))
                .andExpect(jsonPath("$.messageId").value("msg-rss-kafka-0001")).andReturn();
        assertEquals(count,publisher.messages.size());
        return result;
    }

    @ParameterizedTest @ValueSource(strings={"realtime","summary"})
    void mapping(String type) throws Exception {
        expect(request(type).toString(),202,"ACCEPTED",1);
        assertEquals(sample(type),publisher.messages.get(0));
    }

    static Stream<String> bad() throws Exception {
        var node = request("realtime");
        return Stream.concat(invalid(),Stream.of(
                node.deepCopy().put("templateId",0),node.deepCopy().put("templateId",-1),
                node.deepCopy().put("messageId"," "),node.deepCopy().put("messageId",""),
                node.deepCopy().put("body"," "),node.deepCopy().put("subject"," "),
                node.deepCopy().put("receiver","bad"),node.deepCopy().put("receiver"," a@example.com"),
                node.deepCopy().put("receiver","Demo <a@example.com>"),
                node.deepCopy().put("receiver","a@example.com,b@example.com")).map(Object::toString));
    }

    @ParameterizedTest @MethodSource("bad")
    void zero(String raw) throws Exception {
        send(raw).andExpect(status().isBadRequest()).andExpect(jsonPath("$.status").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.messageId").doesNotExist()).andExpect(jsonPath("$.trace").doesNotExist());
        assertTrue(publisher.messages.isEmpty());
    }

    @Test void continuousAndLate() throws Exception {
        var node = request("realtime");
        String raw = node.toString();
        expect(raw,202,"ACCEPTED",1);
        var original = new CompletableFuture<PublishResult>();
        publisher.next = () -> original;
        var response = expect(raw,504,"UNKNOWN",2).getResponse();
        String before = response.getContentAsString();
        assertSame(original,publisher.futures.get(1));
        assertNotSame(original,publisher.futures.get(0));
        assertEquals(publisher.messages.get(0).messageId(),publisher.messages.get(1).messageId());
        send(node.put("receiver","demo@example.invalid,other@example.invalid").toString())
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.status").value("INVALID_REQUEST"))
                .andExpect(jsonPath("$.field").value("receiver"));
        assertEquals(2,publisher.messages.size());
        assertFalse(original.isDone());
        assertFalse(original.isCancelled());
        assertTrue(original.complete(PublishResult.CONFIRMED));
        assertEquals(PublishResult.CONFIRMED,original.join());
        assertEquals(504,response.getStatus());
        assertEquals(before,response.getContentAsString());
        assertEquals(2,publisher.messages.size());
    }

    @Test void pending() throws Exception {
        var future = new ControlledMessagePublisher.Signal();
        publisher.next = () -> future;
        var pool = Executors.newSingleThreadExecutor();
        try {
            var result = pool.submit(() -> expect(request("realtime").toString(),202,"ACCEPTED",1));
            assertTrue(publisher.entered.await(5,TimeUnit.SECONDS));
            assertTrue(future.waiting.await(5,TimeUnit.SECONDS));
            assertFalse(result.isDone());
            assertEquals(1,publisher.messages.size());
            assertTrue(future.complete(PublishResult.CONFIRMED));
            result.get(5,TimeUnit.SECONDS);
        } finally {
            future.cancel(false);
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5,TimeUnit.SECONDS));
        }
    }

    @ParameterizedTest
    @CsvSource({"reject,503","syncReject,503","asyncReject,503","sync,502","async,502","argument,502",
            "cancel,502","timeout,504","wrapReject,503","wrapTimeout,504","wrapOther,502","interrupt,502"})
    void failures(String kind,int code) throws Exception {
        publisher.next = () -> switch (kind) {
            case "reject" -> CompletableFuture.completedFuture(PublishResult.REJECTED);
            case "syncReject" -> throw new PublishRejectedException();
            case "asyncReject" -> CompletableFuture.failedFuture(new PublishRejectedException());
            case "sync" -> throw new IllegalStateException();
            case "argument" -> throw new IllegalArgumentException();
            case "cancel" -> {
                var f = new CompletableFuture<PublishResult>();
                f.cancel(false);
                yield f;
            }
            case "timeout" -> CompletableFuture.failedFuture(new TimeoutException());
            case "wrapReject" -> wrapped(new PublishRejectedException());
            case "wrapTimeout" -> wrapped(new TimeoutException());
            case "wrapOther" -> wrapped(new IllegalStateException());
            case "interrupt" -> new CompletableFuture<>() {
                @Override public PublishResult get(long n,TimeUnit unit) throws InterruptedException {
                    throw new InterruptedException();
                }
            };
            default -> CompletableFuture.failedFuture(new IllegalStateException());
        };
        try {
            expect(request("realtime").toString(),code,code==503?"REJECTED":"UNKNOWN",1);
        } finally {
            if (kind.equals("interrupt")) Thread.interrupted();
        }
    }

    static CompletableFuture<PublishResult> wrapped(Exception cause) {
        return CompletableFuture.failedFuture(new CompletionException(new CompletionException(cause)));
    }
}
