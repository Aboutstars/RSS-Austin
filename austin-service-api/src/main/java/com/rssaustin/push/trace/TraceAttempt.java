package com.rssaustin.push.trace;

import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.LongAdder;

/** An observation scope, never an idempotency owner. */
public final class TraceAttempt {
    public static final TraceAttempt NONE = new TraceAttempt(null,null,null,null);
    private static final LongAdder DROPS = new LongAdder();
    private final TraceSink sink;
    private final String messageId;
    private final TraceEvent.Kind kind;
    private final UUID id;
    private final AtomicInteger sequence = new AtomicInteger();

    private TraceAttempt(TraceSink sink,String messageId,TraceEvent.Kind kind,UUID id) {
        this.sink = sink;
        this.messageId = messageId;
        this.kind = kind;
        this.id = id;
    }

    public static TraceAttempt begin(TraceSink sink,String messageId,TraceEvent.Kind kind) {
        if (sink == TraceSink.NONE) return NONE;
        try {
            if (!TraceEvent.idAllowed(messageId)) throw new IllegalArgumentException();
            return new TraceAttempt(sink,messageId,kind,UUID.randomUUID());
        } catch (RuntimeException failure) {
            DROPS.increment();
            return NONE;
        }
    }

    public void observe(TraceEvent.Stage stage, TraceEvent.Status status) {
        if (sink == null) return;
        try {
            sink.offer(new TraceEvent(1,UUID.randomUUID(),messageId,kind,id,stage,status,
                    System.currentTimeMillis(),sequence.incrementAndGet()));
        } catch (RuntimeException failure) {
            DROPS.increment();
        }
    }

    public static long droppedObservations() { return DROPS.sum(); }
}
