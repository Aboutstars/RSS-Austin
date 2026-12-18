package com.rssaustin.push.handler;

/** Execution failures propagate to the caller instead of producing a result. */
public sealed interface HandlerResult {
    record Completed() implements HandlerResult {}

    record Rejected(String reason) implements HandlerResult {
        public Rejected {
            if (reason == null || reason.isBlank()) {
                throw new IllegalArgumentException("A rejection requires a reason");
            }
        }
    }
}
