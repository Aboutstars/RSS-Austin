package com.rssaustin.push.mail;

import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.push.RssPushApplication;
import com.rssaustin.push.consumer.*;
import com.rssaustin.push.handler.HandlerChain;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.*;
import org.springframework.test.util.ReflectionTestUtils;
import java.util.concurrent.*;
import static com.rssaustin.push.mail.MailTransport.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(OutputCaptureExtension.class)
class LocalMailTests {
    private static final String ENABLED = "rss.push.mail.mock.enabled=";
    private static final String MODE = "rss.push.mail.mock.mode=";
    private final ApplicationContextRunner app = new ApplicationContextRunner()
            .withUserConfiguration(RssPushApplication.class).withPropertyValues("rss.kafka.enabled=false");

    private ApplicationContextRunner demo() {
        return app.withInitializer(c -> c.getEnvironment().setActiveProfiles("local-demo"))
                .withPropertyValues(ENABLED + "true");
    }

    private PushMessage sample(String id) {
        return new PushMessage(1, id, 1001, "private-marker@example.invalid", ChannelType.EMAIL,
                MessageType.REALTIME, "secret-title", "private-first\nprivate-second", 1);
    }

    @ParameterizedTest
    @CsvSource({"false,missing","false,false","false,true","true,missing","true,false","true,true"})
    void matrix(boolean local, String enabled) {
        var runner = app.withInitializer(c -> c.getEnvironment().setActiveProfiles(local ? "local-demo" : "test"));
        if (!enabled.equals("missing")) runner = runner.withPropertyValues(ENABLED + enabled);
        runner.run(c -> {
            int expected = local && enabled.equals("true") ? 1 : 0;
            for (var type : new Class<?>[]{MailTransport.class, LocalMockTransport.class,
                    EmailStrategy.class, ChannelRouter.class}) {
                assertEquals(expected, c.getBeansOfType(type).size());
            }
            for (var type : new Class<?>[]{HandlerChain.class, RecordListener.class, PartitionConsumer.class}) {
                assertTrue(c.getBeansOfType(type).isEmpty());
            }
            if (expected == 1) {
                c.getBean(ChannelRouter.class).dispatch(sample("default"));
                assertEquals(Result.MOCK_ACCEPTED, c.getBean(LocalMockTransport.class).attempts("default").get(0).result());
            }
        });
    }

    @Test void invalidMode() {
        demo().withPropertyValues(MODE + "INVALID").run(c -> {
            Throwable cause = c.getStartupFailure();
            assertNotNull(cause);
            while (cause.getCause() != null) cause = cause.getCause();
            assertInstanceOf(IllegalArgumentException.class, cause);
        });
    }

    @Test void actualMapping(CapturedOutput logs) {
        demo().withInitializer(c -> c.getBeanFactory().addBeanPostProcessor(new BeanPostProcessor() {
            @Override public Object postProcessAfterInitialization(Object bean, String name) {
                return bean instanceof LocalMockTransport transport ? spy(transport) : bean;
            }
        })).run(c -> {
            var mock = c.getBean(LocalMockTransport.class);
            var router = c.getBean(ChannelRouter.class);
            assertSame(mock, c.getBean(MailTransport.class));
            assertSame(mock, ReflectionTestUtils.getField(c.getBean(EmailStrategy.class), "transport"));
            var message = sample("raw-id\ninjection-marker");
            try {
                router.dispatch(message);
                verify(mock).send(argThat(mail -> mail.messageId().equals(message.messageId())
                        && mail.receiver().equals(message.receiver()) && mail.subject().equals(message.subject())
                        && mail.body().equals(message.body())));
                var first = mock.attempts(message.messageId());
                assertEquals(1, first.size());
                router.dispatch(message);
                router.dispatch(sample("independent"));
                var both = mock.attempts(message.messageId());
                assertEquals(2, both.size());
                assertEquals(first.get(0), both.get(0));
                assertNotEquals(both.get(0).reference(), both.get(1).reference());
                for (int i = 0; i < 2; i++) {
                    var attempt = both.get(i);
                    assertEquals(i + 1, attempt.number());
                    assertTrue(attempt.end() >= attempt.start());
                    assertEquals(Result.MOCK_ACCEPTED, attempt.result());
                    checkLog(logs, attempt);
                }
                assertEquals(1, mock.attempts("independent").size());
                var fault = new IllegalStateException("exception-payload");
                doThrow(fault).when(mock).send(any());
                assertSame(fault, assertThrows(IllegalStateException.class, () -> router.dispatch(message)));
                assertPrivate(logs);
            } finally {
                clearInvocations(mock);
            }
        });
    }

    private void checkLog(CapturedOutput logs, LocalMockTransport.Attempt a) {
        assertTrue(logs.getAll().contains("mock ref=" + a.reference() + " attempt=" + a.number()
                + " elapsedNs=" + (a.end() - a.start()) + " result=" + a.result()));
    }

    private void assertPrivate(CapturedOutput logs) {
        for (var marker : new String[]{"raw-id", "injection-marker", "private-marker", "secret-title",
                "private-first", "private-second", "exception-payload", "IllegalStateException:"}) {
            assertFalse(logs.getAll().contains(marker));
        }
    }

    @ParameterizedTest
    @CsvSource({"FAILURE,FAILED,0","TIMEOUT,UNKNOWN,1","SLOW,UNKNOWN,10"})
    void unsuccessful(String mode, Result expected, int seconds, CapturedOutput logs) {
        demo().withPropertyValues(MODE + mode).run(c -> {
            var mock = c.getBean(LocalMockTransport.class);
            var router = c.getBean(ChannelRouter.class);
            try {
                var error = assertThrows(DeliveryException.class, () -> router.dispatch(sample("raw-id")));
                assertEquals(expected, error.result());
                var attempts = mock.attempts("raw-id");
                assertEquals(1, attempts.size());
                var a = attempts.get(0);
                assertEquals(expected, a.result());
                assertTrue(a.end() - a.start() >= TimeUnit.SECONDS.toNanos(seconds));
                checkLog(logs, a);
                assertPrivate(logs);
                assertFalse(logs.getAll().contains("MOCK_ACCEPTED"));
            } finally {
                mock.release();
            }
        });
    }

    @Test void slowRelease() {
        demo().withPropertyValues(MODE + "SLOW").run(c -> {
            var mock = c.getBean(LocalMockTransport.class);
            var router = c.getBean(ChannelRouter.class);
            var task = new FutureTask<Void>(() -> router.dispatch(sample("slow")), null);
            var thread = new Thread(task);
            thread.start();
            try {
                assertTrue(mock.awaitEntry(3));
                assertFalse(task.isDone());
                var pending = mock.attempts("slow").get(0);
                assertNull(pending.result());
                assertTrue(System.nanoTime() - pending.start() < TimeUnit.SECONDS.toNanos(10));
                mock.release();
                task.get(3, TimeUnit.SECONDS);
                assertEquals(Result.MOCK_ACCEPTED, mock.attempts("slow").get(0).result());
            } finally {
                mock.release();
                thread.join(3000);
                assertFalse(thread.isAlive());
            }
        });
    }
}
