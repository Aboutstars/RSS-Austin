package com.rssaustin.push.handler;

import com.rssaustin.common.model.PushMessage;

import com.rssaustin.push.trace.TraceAttempt;
import java.util.function.BiFunction;
import java.util.List;
import java.util.Objects;

public final class HandlerChain {
    private final List<HandlerNode> checks;
    private final BiFunction<PushMessage,TraceAttempt,HandlerResult> terminal;

    public HandlerChain(HandlerNode validation, HandlerNode rule, MessageDispatcher dispatcher) {
        checks = List.of(validation, rule);
        Objects.requireNonNull(dispatcher);
        terminal = (message,attempt) -> {
            dispatcher.dispatch(message);
            return new HandlerResult.Completed();
        };
    }

    private HandlerChain(HandlerNode validation, BiFunction<PushMessage,TraceAttempt,HandlerResult> terminal) {
        checks = List.of(validation);
        this.terminal = Objects.requireNonNull(terminal);
    }

    public static HandlerChain delivery(HandlerNode validation,
            java.util.function.Function<PushMessage,HandlerResult> terminal) {
        Objects.requireNonNull(terminal);
        return observedDelivery(validation,(message,attempt) -> terminal.apply(message));
    }

    public static HandlerChain observedDelivery(HandlerNode validation,
            BiFunction<PushMessage,TraceAttempt,HandlerResult> terminal) {
        return new HandlerChain(validation,terminal);
    }

    public HandlerResult process(PushMessage message) {
        return process(message,TraceAttempt.NONE);
    }

    public HandlerResult process(PushMessage message,TraceAttempt attempt) {
        var context = new Invocation(Objects.requireNonNull(message));
        for (var check : checks) {
            var decision = Objects.requireNonNull(check.evaluate(context), "Missing handler decision");
            if (decision instanceof HandlerNode.Reject rejection) {
                context.result = new HandlerResult.Rejected(rejection.reason());
                return context.result;
            }
        }
        context.result = Objects.requireNonNull(terminal.apply(message,attempt));
        return context.result;
    }

    private static final class Invocation implements HandlerContext {
        private final PushMessage message;
        private HandlerResult result;

        Invocation(PushMessage message) {
            this.message = message;
        }

        @Override
        public PushMessage message() {
            return message;
        }

        @Override
        public HandlerResult result() {
            return result;
        }
    }
}
