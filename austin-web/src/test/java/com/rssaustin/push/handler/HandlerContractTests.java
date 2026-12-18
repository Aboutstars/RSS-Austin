package com.rssaustin.push.handler;

import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.common.model.PushMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Iterator;
import java.util.List;

import static com.rssaustin.push.handler.HandlerNode.Continue.INSTANCE;
import static org.junit.jupiter.api.Assertions.*;

class HandlerContractTests {
    private record View(PushMessage message, HandlerResult result) implements HandlerContext {}

    private final PushMessage message = new PushMessage(1, "same", 1, "demo@example.invalid",
            ChannelType.EMAIL, MessageType.REALTIME, "Subject", "Body", 1);

    @Test
    void reuseNodesWithIndependentViews() {
        var first = new View(message, null);
        var second = new View(message, null);
        assertNotSame(first, second);
        HandlerNode validation = context -> {
            assertSame(message, context.message());
            return INSTANCE;
        };
        Iterator<HandlerNode.Decision> decisions = List.<HandlerNode.Decision>of(
                new HandlerNode.Reject(" reason "), INSTANCE).iterator();
        HandlerNode rule = context -> decisions.next();
        assertSame(INSTANCE, validation.evaluate(first));
        var rejected = assertInstanceOf(HandlerNode.Reject.class, rule.evaluate(first));
        assertSame(INSTANCE, validation.evaluate(second));
        assertSame(INSTANCE, rule.evaluate(second));
        assertEquals(" reason ", rejected.reason());
        assertNull(first.result());
        assertNull(second.result());
        HandlerResult terminal = new HandlerResult.Rejected(rejected.reason());
        assertEquals(new HandlerResult.Rejected(" reason "), terminal);
        assertNotEquals(new HandlerResult.Completed(), terminal);
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = "  ")
    void invalidReasons(String reason) {
        assertThrows(IllegalArgumentException.class, () -> new HandlerNode.Reject(reason));
        assertThrows(IllegalArgumentException.class, () -> new HandlerResult.Rejected(reason));
    }

    @Test
    void nodeFailureEscapes() {
        var error = new IllegalStateException();
        HandlerNode node = context -> { throw error; };
        assertSame(error, assertThrows(IllegalStateException.class, () -> node.evaluate(new View(message, null))));
    }
}
