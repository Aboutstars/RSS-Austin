package com.rssaustin.push.trace;

@FunctionalInterface
public interface TraceSink {
    TraceSink NONE = event -> {};
    void offer(TraceEvent event);
}
