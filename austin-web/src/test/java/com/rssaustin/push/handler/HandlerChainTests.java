package com.rssaustin.push.handler;

import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.common.model.PushMessage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;

import static com.rssaustin.push.handler.HandlerNode.Continue.INSTANCE;
import static org.junit.jupiter.api.Assertions.*;

class HandlerChainTests {
    // Field-equivalent ch05 records, not a replay of Kafka bytes.
    private static PushMessage sample(MessageType type) {
        boolean realtime = type == MessageType.REALTIME;
        String id = (realtime ? "rt" : "sum") + "-01-8184f23f-bdfc-4cb3-8da6-f8bc84cc9cc4";
        return new PushMessage(1, id, 1001, "demo@example.invalid", ChannelType.EMAIL, type,
                "RSS test", "Line one\nLine two", realtime ? 1797326408994L : 1797326412208L);
    }

    private final PushMessage a = sample(MessageType.REALTIME);
    private final PushMessage b = sample(MessageType.SUMMARY);

    private static final class Trace {
        final PushMessage task;
        final List<String> steps = new ArrayList<>();
        HandlerContext context;
        HandlerResult returned;
        RuntimeException failure;

        Trace(PushMessage task) {
            this.task = task;
        }
    }

    private final List<Trace> calls = new ArrayList<>();
    private final ArrayDeque<Trace> stack = new ArrayDeque<>();
    private HandlerNode validation = context -> INSTANCE;
    private HandlerNode rule = context -> INSTANCE;
    private MessageDispatcher outlet = message -> {};

    private final HandlerChain chain = new HandlerChain(context -> {
        Trace trace = stack.element();
        trace.context = context;
        assertSame(trace.task, context.message());
        assertNull(context.result());
        trace.steps.add("validate");
        return validation.evaluate(context);
    }, context -> {
        Trace trace = stack.element();
        assertSame(trace.context, context);
        assertNull(context.result());
        trace.steps.add("rule");
        return rule.evaluate(context);
    }, message -> {
        Trace trace = stack.element();
        assertSame(trace.task, message);
        assertNull(trace.context.result());
        trace.steps.add("dispatch");
        outlet.dispatch(message);
    });

    private Trace invoke(PushMessage message) {
        Trace trace = new Trace(message);
        calls.add(trace);
        stack.push(trace);
        try {
            trace.returned = chain.process(message);
            assertSame(trace.returned, trace.context.result());
            return trace;
        } catch (RuntimeException error) {
            trace.failure = error;
            throw error;
        } finally {
            assertSame(trace, stack.pop());
        }
    }

    private static void completed(Trace trace) {
        assertEquals(List.of("validate", "rule", "dispatch"), trace.steps);
        assertInstanceOf(HandlerResult.Completed.class, trace.returned);
        assertNull(trace.failure);
    }

    @ParameterizedTest
    @EnumSource(MessageType.class)
    void passesInOrder(MessageType type) {
        completed(invoke(sample(type)));
    }

    @Test
    void validationStopsImmediately() {
        validation = context -> new HandlerNode.Reject("invalid");
        var trace = invoke(a);
        assertEquals(List.of("validate"), trace.steps);
        assertEquals(new HandlerResult.Rejected("invalid"), trace.returned);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectedThenPassed(boolean sameTask) {
        rule = context -> calls.size() == 1 ? new HandlerNode.Reject("blocked") : INSTANCE;
        var rejected = invoke(a);
        var passed = invoke(sameTask ? a : b);
        assertNotSame(rejected, passed);
        assertNotSame(rejected.context, passed.context);
        assertEquals(List.of("validate", "rule"), rejected.steps);
        assertEquals(new HandlerResult.Rejected("blocked"), rejected.returned);
        assertSame(rejected.returned, rejected.context.result());
        completed(passed);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void missingDecisionIsAnError(boolean atRule) {
        if (atRule) rule = context -> null;
        else validation = context -> null;
        assertThrows(NullPointerException.class, () -> invoke(a));
        var trace = calls.get(0);
        assertEquals(atRule ? List.of("validate", "rule") : List.of("validate"), trace.steps);
        assertNull(trace.context.result());
    }

    enum Stage { VALIDATE, RULE, DISPATCH }

    @ParameterizedTest
    @EnumSource(Stage.class)
    void failureEscapesAndChainRecovers(Stage stage) {
        var cause = new IllegalArgumentException("cause");
        var error = new IllegalStateException("failed", cause);
        HandlerNode throwing = context -> {
            if (calls.size() == 1) throw error;
            return INSTANCE;
        };
        switch (stage) {
            case VALIDATE -> validation = throwing;
            case RULE -> rule = throwing;
            case DISPATCH -> outlet = message -> {
                if (calls.size() == 1) throw error;
            };
        }
        var observed = assertThrows(IllegalStateException.class, () -> invoke(a));
        assertSame(error, observed);
        assertSame(cause, observed.getCause());
        var failed = calls.get(0);
        assertEquals(switch (stage) {
            case VALIDATE -> List.of("validate");
            case RULE -> List.of("validate", "rule");
            case DISPATCH -> List.of("validate", "rule", "dispatch");
        }, failed.steps);
        assertSame(error, failed.failure);
        assertNull(failed.returned);
        completed(invoke(b));
        assertNull(failed.context.result());
        assertTrue(stack.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nestedCallsStayIndependent(boolean innerThrows) {
        var events = new ArrayList<String>();
        var error = new IllegalStateException("inner");
        validation = context -> {
            events.add(calls.size() == 1 ? "A.validate" : "B.validate");
            return INSTANCE;
        };
        rule = context -> {
            if (calls.size() == 2) {
                if (innerThrows) {
                    events.add("B.throw");
                    throw error;
                }
                events.add("B.reject");
                return new HandlerNode.Reject("inner only");
            }
            events.add("A.enter");
            if (innerThrows) {
                assertSame(error, assertThrows(IllegalStateException.class, () -> invoke(b)));
                events.add("A.catch");
            } else {
                invoke(b);
            }
            events.add("A.resume");
            assertSame(context, stack.element().context);
            assertSame(a, context.message());
            assertNull(context.result());
            return INSTANCE;
        };
        outlet = message -> events.add("A.dispatch");
        var outer = invoke(a);
        assertEquals(innerThrows
                ? List.of("A.validate", "A.enter", "B.validate", "B.throw", "A.catch", "A.resume", "A.dispatch")
                : List.of("A.validate", "A.enter", "B.validate", "B.reject", "A.resume", "A.dispatch"), events);
        completed(outer);
        assertEquals(2, calls.size());
        Trace inner = calls.get(1);
        assertNotSame(outer.context, inner.context);
        assertSame(b, inner.context.message());
        assertEquals(List.of("validate", "rule"), inner.steps);
        if (innerThrows) {
            assertSame(error, inner.failure);
            assertNull(inner.context.result());
        } else {
            assertEquals(new HandlerResult.Rejected("inner only"), inner.context.result());
            assertSame(inner.returned, inner.context.result());
        }
        assertTrue(stack.isEmpty());
    }
}
