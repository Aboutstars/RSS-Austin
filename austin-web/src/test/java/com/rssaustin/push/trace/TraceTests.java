package com.rssaustin.push.trace;

import java.nio.charset.StandardCharsets;
import java.util.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import com.rssaustin.send.application.SendApplicationService;
import com.rssaustin.send.application.SendOutcome;
import com.rssaustin.send.publish.PublishResult;
import com.rssaustin.send.web.SendRequestParser;
import java.time.*;
import java.util.concurrent.*;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

class TraceTests {
    private static final String MESSAGE = """
            {"messageId":"demo","templateId":1,"channel":"EMAIL","messageType":"REALTIME",
            "receiver":"demo@example.invalid","subject":"sample","body":"body"}
            """;

    @Test void apiOutcomeUnaffectedByObservation() {
        var service = new SendApplicationService(Clock.systemUTC(),new SendRequestParser(),
                message -> CompletableFuture.completedFuture(PublishResult.CONFIRMED),Duration.ofSeconds(1),
                event -> { throw new IllegalStateException(); });
        long before = TraceAttempt.droppedObservations();
        assertEquals(SendOutcome.State.ACCEPTED,service.send(MESSAGE.getBytes(StandardCharsets.UTF_8)).state());
        assertEquals(before+1,TraceAttempt.droppedObservations());
        TraceAttempt.begin(event -> fail("invalid observation"),"",TraceEvent.Kind.API)
                .observe(TraceEvent.Stage.API,TraceEvent.Status.ACCEPTED);
        assertEquals(before+2,TraceAttempt.droppedObservations());
    }

    @Test void protocol() {
        var seen = new ArrayList<TraceEvent>();
        var attempt = TraceAttempt.begin(seen::add,"demo",TraceEvent.Kind.CONSUME);
        attempt.observe(TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED);
        attempt.observe(TraceEvent.Stage.RULE,TraceEvent.Status.LIMITED);
        assertEquals(2,seen.size());
        assertEquals(seen.get(0).attemptId(),seen.get(1).attemptId());
        assertNotEquals(seen.get(0).eventId(),seen.get(1).eventId());
        assertEquals(2,seen.get(1).sequence());
        var e = seen.get(1);
        assertEquals(e,TraceEvent.decode(e.json().getBytes(StandardCharsets.UTF_8)));
        assertThrows(IllegalArgumentException.class,()->TraceEvent.decode(
                (e.json().replaceFirst("\\{","{\\\"body\\\":\\\"private\\\",")).getBytes(StandardCharsets.UTF_8)));
        assertFalse(e.toString().contains("demo"));
    }



    @Test void redisIdentityParsesOnlyOneCanonicalValue() {
        String valid="0123456789abcdef0123456789abcdef01234567";
        assertEquals(valid,TraceConfiguration.parseRunId("# Server\r\nrun_id:"+valid+"\r\ntcp_port:64555\r\n"));
        for (String invalid : List.of("tcp_port:64555", "run_id:", "run_id: "+valid, "run_id:"+valid+" ",
                "run_id:"+valid.toUpperCase(Locale.ROOT), "run_id:"+valid+"\nrun_id:"+valid)) {
            assertThrows(IllegalStateException.class,()->TraceConfiguration.parseRunId(invalid));
        }
    }

    @Test void summarySeparatesStageFactsAndDetectsContradictoryTerminals() {
        UUID api=UUID.randomUUID(), consume=UUID.randomUUID();
        var accepted=observation(api,TraceEvent.Kind.API,TraceEvent.Stage.API,TraceEvent.Status.ACCEPTED,1);
        var rejected=observation(api,TraceEvent.Kind.API,TraceEvent.Stage.API,TraceEvent.Status.REJECTED,2);
        var mockAccepted=observation(consume,TraceEvent.Kind.CONSUME,TraceEvent.Stage.CHANNEL,TraceEvent.Status.MOCK_ACCEPTED,3);
        var writeError=observation(consume,TraceEvent.Kind.CONSUME,TraceEvent.Stage.WRITEBACK,TraceEvent.Status.ERROR,4);
        var complete=observation(consume,TraceEvent.Kind.CONSUME,TraceEvent.Stage.WRITEBACK,TraceEvent.Status.COMPLETED,5);
        var failed=observation(consume,TraceEvent.Kind.CONSUME,TraceEvent.Stage.WRITEBACK,TraceEvent.Status.FAILED,6);
        var apiSummary=TraceTimeline.summarize(List.of(rejected,accepted)).attempts().get(0);
        assertEquals("CONFLICT",apiSummary.evidence());
        assertEquals(Set.of(TraceEvent.Stage.API),apiSummary.conflictingStages());
        assertEquals(2,apiSummary.nodes().size());
        var writeSummary=TraceTimeline.summarize(List.of(failed,mockAccepted,complete)).attempts().get(0);
        assertEquals(Set.of(TraceEvent.Stage.WRITEBACK),writeSummary.conflictingStages());
        assertEquals("CONFLICT",writeSummary.evidence());
        assertEquals("MOCK_ACCEPTED",writeSummary.channel());
        var separated=TraceTimeline.summarize(List.of(writeError,mockAccepted)).attempts().get(0);
        assertEquals("OBSERVED_ONLY",separated.evidence());
        assertTrue(separated.conflictingStages().isEmpty());
        assertEquals(TraceEvent.Stage.WRITEBACK,separated.lastObserved());
        assertEquals("MOCK_ACCEPTED",separated.channel());
    }

    private TraceEvent observation(UUID attempt,TraceEvent.Kind kind,TraceEvent.Stage stage,TraceEvent.Status status,int seq) {
        return new TraceEvent(1,UUID.randomUUID(),"demo",kind,attempt,stage,status,1000L+seq,seq);
    }

    @Test void traceFailureAfterChannelDoesNotRewriteDelivery() {
        var states = new ArrayList<Object>();
        var store = mock(com.rssaustin.push.rule.DeliveryStore.class, invocation -> {
            return switch (invocation.getMethod().getName()) {
                case "reserve" -> Arrays.stream(invocation.getMethod().getReturnType().getEnumConstants())
                        .filter(e -> e.toString().equals("NEW_GRANTED")).findFirst().orElseThrow();
                case "finish" -> { states.add(invocation.getArgument(1)); yield null; }
                default -> RETURNS_DEFAULTS.answer(invocation);
            };
        });
        var message = new com.rssaustin.common.model.PushMessage(1,"demo",1,"demo@example.invalid",
                com.rssaustin.common.enums.ChannelType.EMAIL,com.rssaustin.common.enums.MessageType.REALTIME,
                "sample","body",1);
        for (var mode : List.of(com.rssaustin.push.mail.LocalMockTransport.Mode.SUCCESS,
                com.rssaustin.push.mail.LocalMockTransport.Mode.FAILURE,com.rssaustin.push.mail.LocalMockTransport.Mode.TIMEOUT)) {
            var transport = mock(com.rssaustin.push.mail.MailTransport.class);
            when(transport.send(any())).thenReturn(switch (mode) {
                case SUCCESS -> com.rssaustin.push.mail.MailTransport.Result.MOCK_ACCEPTED;
                case FAILURE -> com.rssaustin.push.mail.MailTransport.Result.FAILED;
                case TIMEOUT -> com.rssaustin.push.mail.MailTransport.Result.UNKNOWN;
                default -> throw new AssertionError();
            });
            var router=new com.rssaustin.push.mail.ChannelRouter(List.of(new com.rssaustin.push.mail.EmailStrategy(transport)));
            var delivery=new com.rssaustin.push.rule.IdempotentDelivery(store,router);
            var attempt=TraceAttempt.begin(e->{ throw new IllegalStateException("trace failure"); },"demo",TraceEvent.Kind.CONSUME);
            states.clear();
            String expected=switch (mode) {
                case SUCCESS -> "COMPLETED";
                case FAILURE -> "FAILED";
                case TIMEOUT -> "UNKNOWN";
                default -> throw new AssertionError();
            };
            if (mode==com.rssaustin.push.mail.LocalMockTransport.Mode.SUCCESS)
                assertInstanceOf(com.rssaustin.push.handler.HandlerResult.Completed.class,delivery.process(message,attempt));
            else assertEquals(expected,assertThrows(com.rssaustin.push.mail.MailTransport.DeliveryException.class,
                    ()->delivery.process(message,attempt)).result().name());
            assertEquals(List.of(expected),states.stream().map(Object::toString).toList());
            verify(transport).send(any());
        }
    }

    @Test void onlyOptedInMockGetsTunableBoundedPublisher() {
        var env=new org.springframework.mock.env.MockEnvironment();
        env.setActiveProfiles("local-kafka","local-trace","local-demo");
        assertEquals(256,TraceConfiguration.publisherCapacity(env));
        env.setProperty("rss.push.mock-runtime.enabled","true");
        assertEquals(4096,TraceConfiguration.publisherCapacity(env));
        env.setProperty("rss.push.mock-runtime.trace-queue-capacity","32");
        assertEquals(32,TraceConfiguration.publisherCapacity(env));
        env.setProperty("rss.push.mock-runtime.trace-queue-capacity","65537");
        assertThrows(IllegalArgumentException.class,()->TraceConfiguration.publisherCapacity(env));
        env.addActiveProfile("qq-smtp");
        assertEquals(256,TraceConfiguration.publisherCapacity(env));
    }

    @Test void boundedQueueAndCloseAreIndependent() throws Exception {
        @SuppressWarnings("unchecked") Producer<String,String> producer = mock(Producer.class);
        var started = new CountDownLatch(1);
        var release = new CompletableFuture<org.apache.kafka.clients.producer.RecordMetadata>();
        when(producer.send(any(ProducerRecord.class))).thenAnswer(call -> {
            assertEquals("rss-trace-publisher",Thread.currentThread().getName());
            started.countDown();
            return release;
        });
        doThrow(new IllegalStateException()).when(producer).close(any(Duration.class));
        var event = new TraceEvent(1,UUID.randomUUID(),"demo",TraceEvent.Kind.API,UUID.randomUUID(),
                TraceEvent.Stage.API,TraceEvent.Status.ACCEPTED,System.currentTimeMillis(),1);
        var sender = new KafkaTracePublisher(() -> producer);
        try {
            sender.offer(event);
            assertTrue(started.await(2,TimeUnit.SECONDS));
            for (int i=0;i<257;i++) sender.offer(event);
            assertEquals(256,sender.counts().queued());
            assertEquals(1,sender.counts().dropped());
        } finally {
            release.complete(null);
            assertDoesNotThrow(sender::close);
        }
        assertEquals(257,sender.counts().confirmed());
        assertEquals(2,sender.counts().dropped());
    }
}
