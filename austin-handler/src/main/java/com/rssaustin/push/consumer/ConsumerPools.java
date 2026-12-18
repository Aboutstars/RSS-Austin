package com.rssaustin.push.consumer;

import com.rssaustin.common.enums.MessageType;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.HandlerChain;
import com.rssaustin.push.handler.HandlerResult;

import com.rssaustin.push.trace.TraceAttempt;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** One pair per consumer runtime, shared by both listeners. Only the owner closes it. */
public final class ConsumerPools implements AutoCloseable {
    private final ThreadPoolExecutor realtime = pool("rss-rt-");
    private final ThreadPoolExecutor summary = pool("rss-sum-");
    private final Duration budget;

    public ConsumerPools() {
        this(Duration.ofSeconds(20));
    }

    ConsumerPools(Duration budget) {
        if (budget.isZero() || budget.isNegative()) throw new IllegalArgumentException("Invalid wait budget");
        this.budget = budget;
    }

    private static ThreadPoolExecutor pool(String prefix) {
        var sequence = new AtomicInteger();
        return new ThreadPoolExecutor(1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(1),
                work -> new Thread(work, prefix + sequence.incrementAndGet()), new ThreadPoolExecutor.AbortPolicy());
    }

    ThreadPoolExecutor executor(MessageType type) {
        return switch (type) {
            case REALTIME -> realtime;
            case SUMMARY -> summary;
        };
    }

    Duration budget() {
        return budget;
    }

    static final class WaitFailure extends RuntimeException {
        final long observedAt;
        final boolean cancelled;

        WaitFailure(Exception cause, long observedAt, boolean cancelled) {
            super(cause);
            this.observedAt = observedAt;
            this.cancelled = cancelled;
        }
    }

    HandlerResult execute(PushMessage message, HandlerChain chain) {
        return execute(message,chain,TraceAttempt.NONE);
    }

    HandlerResult execute(PushMessage message,HandlerChain chain,TraceAttempt attempt) {
        return execute(message.messageType(), () -> chain.process(message,attempt));
    }

    HandlerResult execute(MessageType type, Callable<HandlerResult> work) {
        var pool = executor(type);
        var task = new FutureTask<>(work);
        long deadline = System.nanoTime() + budget.toNanos();
        pool.execute(task);
        try {
            long left = deadline - System.nanoTime();
            if (left <= 0) throw new TimeoutException();
            return task.get(left, TimeUnit.NANOSECONDS);
        } catch (TimeoutException | InterruptedException failure) {
            long observedAt = System.nanoTime();
            boolean cancelled = task.cancel(true);
            pool.remove(task);
            if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
            throw new WaitFailure(failure, observedAt, cancelled);
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof RuntimeException original) throw original;
            if (failure.getCause() instanceof Error original) throw original;
            throw new CompletionException(failure.getCause());
        }
    }

    private static void cancelQueued(ThreadPoolExecutor pool) {
        for (var queued : pool.shutdownNow()) {
            if (queued instanceof Future<?> task) task.cancel(false);
        }
    }

    @Override public void close() {
        var pools = List.of(realtime, summary);
        pools.forEach(ThreadPoolExecutor::shutdown);
        try {
            for (var pool : pools) {
                if (!pool.awaitTermination(5, TimeUnit.SECONDS)) cancelQueued(pool);
            }
            for (var pool : pools) {
                if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Consumer worker still running");
                }
            }
        } catch (InterruptedException interrupted) {
            pools.forEach(ConsumerPools::cancelQueued);
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while closing pools", interrupted);
        }
    }
}
