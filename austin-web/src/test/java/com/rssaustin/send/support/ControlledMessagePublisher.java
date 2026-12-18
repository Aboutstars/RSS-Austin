package com.rssaustin.send.support;

import com.rssaustin.common.model.PushMessage;
import com.rssaustin.send.publish.*;
import java.util.List;
import java.util.concurrent.*;
import java.util.function.Supplier;

public class ControlledMessagePublisher implements MessagePublisher {
    public final List<PushMessage> messages = new CopyOnWriteArrayList<>();
    public final List<CompletableFuture<PublishResult>> futures = new CopyOnWriteArrayList<>();
    public volatile Supplier<CompletableFuture<PublishResult>> next;
    public CountDownLatch entered;

    public ControlledMessagePublisher() { reset(); }

    public void reset() {
        messages.clear();
        futures.clear();
        entered = new CountDownLatch(1);
        next = () -> CompletableFuture.completedFuture(PublishResult.CONFIRMED);
    }

    public CompletableFuture<PublishResult> publish(PushMessage message) {
        messages.add(message);
        entered.countDown();
        var future = next.get();
        futures.add(future);
        return future;
    }

    public static class Signal extends CompletableFuture<PublishResult> {
        public final CountDownLatch waiting = new CountDownLatch(1);
        public volatile long millis;

        @Override public PublishResult get(long n,TimeUnit unit)
                throws InterruptedException,ExecutionException,TimeoutException {
            millis = unit.toMillis(n);
            waiting.countDown();
            return super.get(n,unit);
        }
    }
}
