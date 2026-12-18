package com.rssaustin.push.rule;

import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static com.rssaustin.push.rule.DeliveryStore.Admission.*;

class IdempotentDeliveryTests {
    @Test void config() {
        var runner = new org.springframework.boot.test.context.runner.ApplicationContextRunner()
                .withUserConfiguration(LocalDeliveryConfiguration.class,com.rssaustin.push.mail.LocalMailConfiguration.class);
        for (String missing : java.util.List.of("profile","mail","delivery","endpoint","daily")) {
            runner.withInitializer(c -> {
                if (!missing.equals("profile")) c.getEnvironment().setActiveProfiles("local-demo");
                if (missing.equals("daily")) c.getBeanFactory().registerSingleton("deliveryRedisConnections",
                        (java.util.function.Supplier<redis.clients.jedis.Jedis>) () -> {throw new AssertionError();});
            }).withPropertyValues("rss.push.mail.mock.enabled="+!missing.equals("mail"),
                    "rss.push.delivery.enabled="+!missing.equals("delivery")).run(c -> {
                if (missing.equals("endpoint") || missing.equals("daily")) assertNotNull(c.getStartupFailure());
                else assertTrue(c.getBeansOfType(com.rssaustin.push.consumer.LocalListenerFactory.class).isEmpty());
            });
        }
    }
    private final DeliveryStore store = mock(DeliveryStore.class);
    private final MessageDispatcher out = mock(MessageDispatcher.class);
    private final IdempotentDelivery delivery = new IdempotentDelivery(store,out);

    private PushMessage sample(long time) {
        return new PushMessage(1,"sample",1,"demo@example.invalid",ChannelType.EMAIL,
                MessageType.REALTIME,"subject","body",time);
    }

    @Test void identity() {
        var a = DeliveryAttempt.create(sample(1));
        var b = DeliveryAttempt.create(sample(2));
        assertEquals(a.fingerprint(),b.fingerprint());
        assertFalse(a.owner().equals(b.owner()));
        assertFalse(a.toString().contains(a.owner()));
    }

    @Test void shortCircuit() {
        for (var decision : DeliveryStore.Admission.values()) {
            if (decision == NEW_GRANTED) continue;
            when(store.reserve(any(),any())).thenReturn(decision);
            switch (decision) {
                case COMPLETED -> assertInstanceOf(HandlerResult.Completed.class,delivery.process(sample(1)));
                case LIMITED, DAILY_LIMITED -> assertEquals(new HandlerResult.Rejected(decision.name()),delivery.process(sample(1)));
                default -> assertEquals(decision.name(),assertThrows(IllegalStateException.class,
                        () -> delivery.process(sample(1))).getMessage());
            }
        }
        verifyNoInteractions(out);
        verify(store,never()).finish(any(),any());
    }

    @Test void lostReply() {
        when(store.reserve(any(),any())).thenReturn(NEW_GRANTED);
        doThrow(new IllegalStateException("lost")).when(store).finish(any(),any());
        assertThrows(IllegalStateException.class, () -> delivery.process(sample(1)));
        verify(out).dispatch(any());
        verify(store).finish(any(),eq(DeliveryStore.State.COMPLETED));
        verify(store,times(1)).finish(any(),any());
    }
}
