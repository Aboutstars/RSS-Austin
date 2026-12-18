package com.rssaustin.push.rule;

import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.feishu.FeishuMessage;
import com.rssaustin.push.feishu.FeishuWebhook;
import com.rssaustin.push.handler.*;
import com.rssaustin.push.mail.MailTransport;
import com.rssaustin.push.trace.*;
import java.util.function.Supplier;
import static com.rssaustin.push.trace.TraceEvent.Stage.*;
import static com.rssaustin.push.rule.DeliveryStore.State.*;

public final class IdempotentDelivery {
    private final DeliveryStore store;
    private final java.util.function.Function<PushMessage, java.util.Optional<MailTransport.Result>> dispatch;

    public IdempotentDelivery(DeliveryStore store, MessageDispatcher dispatcher) {
        this(store, message -> {
            dispatcher.dispatch(message);
            return java.util.Optional.empty();
        });
    }

    public static IdempotentDelivery observed(DeliveryStore store, com.rssaustin.push.mail.ChannelRouter router) {
        return new IdempotentDelivery(store, router::dispatchObserved);
    }

    private IdempotentDelivery(DeliveryStore store,
            java.util.function.Function<PushMessage, java.util.Optional<MailTransport.Result>> dispatch) {
        this.store = store;
        this.dispatch = dispatch;
    }

    public HandlerResult process(PushMessage message) {
        return process(message,TraceAttempt.NONE);
    }

    public HandlerResult replay(PushMessage message, TraceAttempt trace) {
        return replay(store, DeliveryAttempt.create(message), trace);
    }

    public static HandlerResult replayFeishu(DeliveryStore store, FeishuMessage message, TraceAttempt trace) {
        return replay(store, DeliveryAttempt.create(message), trace);
    }

    private static HandlerResult replay(DeliveryStore store, DeliveryAttempt attempt, TraceAttempt trace) {
        var result = store.findReplay(attempt);
        return switch (result) {
            case COMPLETED -> {
                trace.observe(RULE, TraceEvent.Status.COMPLETED_REPLAY);
                yield new HandlerResult.Completed();
            }
            case LIMITED, DAILY_LIMITED -> {
                trace.observe(RULE, TraceEvent.Status.valueOf(result.name()));
                yield new HandlerResult.Rejected(result.name());
            }
            default -> {
                trace.observe(RULE, TraceEvent.Status.ERROR);
                throw new IllegalStateException("Unconfirmed delivery replay: " + result.name());
            }
        };
    }

    public HandlerResult process(PushMessage message,TraceAttempt trace) {
        var attempt = DeliveryAttempt.create(message);
        return process(store, attempt, () -> store.reserve(message, attempt), () -> {
            try {
                return new Observed(COMPLETED, dispatch.apply(message)
                        .map(result -> TraceEvent.Status.valueOf(result.name())).orElse(null), null);
            } catch (RuntimeException failure) {
                var state = failure instanceof MailTransport.DeliveryException e
                        && e.result() == MailTransport.Result.FAILED ? FAILED : UNKNOWN;
                return new Observed(state, TraceEvent.Status.valueOf(state.name()), failure);
            }
        }, trace);
    }

    public static HandlerResult processFeishu(DeliveryStore store, FeishuMessage message, FeishuWebhook webhook,
                                              TraceAttempt trace) {
        var attempt = DeliveryAttempt.create(message);
        return process(store, attempt, () -> store.reserveFeishu(message, attempt), () -> switch (webhook.send(message)) {
            case ACCEPTED -> new Observed(COMPLETED, TraceEvent.Status.FEISHU_ACCEPTED, null);
            case FAILED -> new Observed(FAILED, TraceEvent.Status.FAILED, new IllegalStateException("Feishu refused"));
            case RATE_LIMITED -> new Observed(FAILED, TraceEvent.Status.FEISHU_RATE_LIMITED,
                    new IllegalStateException("Feishu rate limited"));
            case UNKNOWN -> new Observed(UNKNOWN, TraceEvent.Status.UNKNOWN, new IllegalStateException("Feishu result unknown"));
        }, trace);
    }

    private record Observed(DeliveryStore.State state, TraceEvent.Status channel, RuntimeException failure) {}

    private static HandlerResult process(DeliveryStore store, DeliveryAttempt attempt,
                                         Supplier<DeliveryStore.Admission> reserve, Supplier<Observed> dispatch,
                                         TraceAttempt trace) {
        DeliveryStore.Admission admission;
        try {
            admission = reserve.get();
        } catch (RuntimeException failure) {
            trace.observe(RULE,TraceEvent.Status.ERROR);
            throw failure;
        }
        var ruleStatus = switch (admission) {
            case COMPLETED -> TraceEvent.Status.COMPLETED_REPLAY;
            case NEW_GRANTED -> TraceEvent.Status.ALLOWED;
            default -> TraceEvent.Status.valueOf(admission.name());
        };
        trace.observe(RULE,ruleStatus);
        switch (admission) {
            case COMPLETED: return new HandlerResult.Completed();
            case LIMITED, DAILY_LIMITED: return new HandlerResult.Rejected(admission.name());
            case NEW_GRANTED: break;
            default: throw new IllegalStateException(admission.name());
        }
        trace.observe(CHANNEL,TraceEvent.Status.STARTED);
        Observed observed;
        try {
            observed = dispatch.get();
        } catch (RuntimeException failure) {
            observed = new Observed(UNKNOWN, TraceEvent.Status.UNKNOWN, failure);
        }
        if (observed.channel() != null) trace.observe(CHANNEL, observed.channel());
        try {
            finish(store, attempt, observed.state(), trace);
        } catch (RuntimeException unconfirmed) {
            if (observed.failure() != null) unconfirmed.addSuppressed(observed.failure());
            throw unconfirmed;
        }
        if (observed.failure() != null) throw observed.failure();
        return new HandlerResult.Completed();
    }

    private static void finish(DeliveryStore store, DeliveryAttempt attempt,DeliveryStore.State state,TraceAttempt trace) {
        try {
            store.finish(attempt,state);
        } catch (RuntimeException failed) {
            trace.observe(WRITEBACK,TraceEvent.Status.ERROR);
            throw failed;
        }
        trace.observe(WRITEBACK,TraceEvent.Status.valueOf(state.name()));
    }
}
