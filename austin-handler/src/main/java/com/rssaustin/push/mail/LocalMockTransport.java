package com.rssaustin.push.mail;

import java.util.*;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public final class LocalMockTransport implements MailTransport {
    public enum Mode { SUCCESS, SLOW, FAILURE, TIMEOUT }

    /** A null result denotes an attempt still in progress. */
    public record Attempt(UUID reference, int number, long start, long end, Result result) {}

    private static final Logger LOG = LoggerFactory.getLogger(LocalMockTransport.class);
    private final Map<String, List<Attempt>> history = new HashMap<>();
    private final Mode mode;
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch gate = new CountDownLatch(1);

    LocalMockTransport(Mode mode) {
        this.mode = Objects.requireNonNull(mode);
    }

    public synchronized List<Attempt> attempts(String id) {
        return List.copyOf(history.getOrDefault(id, List.of()));
    }

    public boolean awaitEntry(long seconds) throws InterruptedException {
        return entered.await(seconds, TimeUnit.SECONDS);
    }

    /** Opens the slow demo gate for this instance. */
    public void release() {
        if (mode == Mode.SLOW) gate.countDown();
    }

    @Override public Result send(Mail mail) {
        Attempt current;
        synchronized (this) {
            var entries = history.computeIfAbsent(mail.messageId(), ignored -> new ArrayList<>());
            current = new Attempt(UUID.randomUUID(), entries.size() + 1, System.nanoTime(), 0, null);
            entries.add(current);
        }
        entered.countDown();
        Result result;
        try {
            result = switch (mode) {
                case SUCCESS -> Result.MOCK_ACCEPTED;
                case FAILURE -> Result.FAILED;
                case SLOW -> gate.await(10, TimeUnit.SECONDS) ? Result.MOCK_ACCEPTED : Result.UNKNOWN;
                case TIMEOUT -> {
                    gate.await(1, TimeUnit.SECONDS);
                    yield Result.UNKNOWN;
                }
            };
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            result = Result.UNKNOWN;
        }
        long end = System.nanoTime();
        synchronized (this) {
            history.get(mail.messageId()).set(current.number() - 1,
                    new Attempt(current.reference(), current.number(), current.start(), end, result));
        }
        LOG.info("mock ref={} attempt={} elapsedNs={} result={}", current.reference(), current.number(),
                end - current.start(), result);
        return result;
    }
}
