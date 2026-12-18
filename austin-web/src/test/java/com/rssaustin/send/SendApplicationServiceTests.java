package com.rssaustin.send;

import com.rssaustin.send.application.*;
import com.rssaustin.send.web.*;
import com.rssaustin.send.publish.*;
import com.rssaustin.send.support.*;
import java.time.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SendApplicationServiceTests {
    @Test void timeBeforeParse() throws Exception {
        var clock = mock(Clock.class);
        when(clock.millis()).thenReturn(101L,102L);
        var parser = spy(new SendRequestParser());
        var publisher = new ControlledMessagePublisher();
        var service = new SendApplicationService(clock,parser,publisher,Duration.ofSeconds(3));
        byte[] bytes = SendRequestParserTests.request("realtime").put("receiver","Demo@Example.invalid")
                .toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        service.send(bytes);
        service.send(bytes);
        var order = inOrder(clock,parser);
        for (int i=0;i<2;i++) {
            order.verify(clock).millis();
            order.verify(parser).parse(bytes);
            var message = publisher.messages.get(i);
            assertEquals(101+i,message.acceptedAt());
            assertEquals("Demo@Example.invalid",message.receiver());
            assertEquals("msg-rss-kafka-0001",message.messageId());
        }
        verify(clock,times(2)).millis();
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans={false,true})
    void waitSignal(boolean interrupt) throws Exception {
        var signal = new ControlledMessagePublisher.Signal();
        var publisher = new ControlledMessagePublisher();
        publisher.next = () -> signal;
        var service = new SendApplicationService(Clock.systemUTC(),new SendRequestParser(),publisher,Duration.ofSeconds(3));
        var worker = new java.util.concurrent.atomic.AtomicReference<Thread>();
        var pool = Executors.newSingleThreadExecutor();
        byte[] raw = SendRequestParserTests.request("realtime").toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
        try {
            var task = pool.submit(() -> {
                worker.set(Thread.currentThread());
                var outcome = service.send(raw);
                assertEquals(interrupt,Thread.currentThread().isInterrupted());
                return outcome.state();
            });
            assertTrue(signal.waiting.await(5,TimeUnit.SECONDS));
            assertEquals(3000,signal.millis);
            if (interrupt) worker.get().interrupt();
            else assertTrue(signal.completeExceptionally(new TimeoutException()));
            assertEquals(interrupt ? SendOutcome.State.UNKNOWN : SendOutcome.State.TIMEOUT,task.get(5,TimeUnit.SECONDS));
            assertEquals(1,publisher.messages.size());
        } finally {
            signal.cancel(false);
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5,TimeUnit.SECONDS));
        }
    }
}
