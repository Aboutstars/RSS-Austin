package com.rssaustin.push.consumer;

import com.rssaustin.push.handler.HandlerChain;
import com.rssaustin.push.trace.TraceSink;
import com.rssaustin.push.trace.TraceAttempt;
import com.rssaustin.push.mail.SmtpDispatchGate;
import com.rssaustin.push.handler.HandlerResult;
import com.rssaustin.common.model.PushMessage;
import java.util.function.BiFunction;

/** Owner stops its polling sessions before closing the context. */
public final class LocalListenerFactory implements AutoCloseable {
    private final HandlerChain chain;
    private final TraceSink trace;
    private final ConsumerPools pools = new ConsumerPools();

    public LocalListenerFactory(HandlerChain chain) { this(chain,TraceSink.NONE); }

    public LocalListenerFactory(HandlerChain chain,TraceSink trace) {
        this.chain = chain;
        this.trace = trace;
    }

    public RecordListener create(ConsumerRoute route) {
        return new RecordListener(route,chain,pools,trace);
    }

    public RecordListener create(ConsumerRoute route, SmtpDispatchGate gate,
                                 BiFunction<PushMessage, TraceAttempt, HandlerResult> replay) {
        return new RecordListener(route, chain, pools, trace, gate, replay);
    }

    @Override public void close() { pools.close(); }
}
