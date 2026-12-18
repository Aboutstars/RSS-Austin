package com.rssaustin.push.handler;

@FunctionalInterface
public interface HandlerNode {
    Decision evaluate(HandlerContext context);

    sealed interface Decision permits Continue, Reject {}

    enum Continue implements Decision { INSTANCE }

    record Reject(String reason) implements Decision {
        public Reject {
            if (reason == null || reason.isBlank()) {
                throw new IllegalArgumentException("A rejection requires a reason");
            }
        }
    }
}
