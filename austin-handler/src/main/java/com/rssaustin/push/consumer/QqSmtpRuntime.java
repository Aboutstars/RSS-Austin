package com.rssaustin.push.consumer;

import com.rssaustin.common.enums.MessageType;
import com.rssaustin.push.mail.SmtpDispatchGate;
import com.rssaustin.push.rule.IdempotentDelivery;
import com.rssaustin.push.rule.DeliveryStore;
import com.rssaustin.push.feishu.FeishuWebhook;
import com.rssaustin.push.feishu.FeishuMessage;
import com.rssaustin.push.trace.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.function.Function;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.LoggerFactory;

public final class QqSmtpRuntime implements AutoCloseable {
    private final SmtpDeployment deployment;
    private final Function<ConsumerRoute, Function<ConsumerRecord<byte[], byte[]>, RecordListener.Handled>> listeners;
    private final String label;
    private final SmtpDispatchGate gate;
    private final List<ConsumerRoute> routes;
    private final AtomicInteger readyGroups = new AtomicInteger();
    private final AtomicBoolean stopping = new AtomicBoolean();
    private List<Thread> workers = List.of();

    public QqSmtpRuntime(SmtpDeployment deployment, LocalListenerFactory factory, IdempotentDelivery delivery,
                         SmtpDispatchGate gate, String id) {
        this(deployment, gate, id, "email", "QQ SMTP", route -> factory.create(route, gate, delivery::replay)::handle);
    }

    public static QqSmtpRuntime feishu(SmtpDeployment deployment, ConsumerPools pools, DeliveryStore store,
                                     TraceSink trace, FeishuWebhook webhook, SmtpDispatchGate gate, String id) {
        return new QqSmtpRuntime(deployment, gate, id, "feishu", "Feishu",
                route -> record -> handleFeishu(route, record, pools, store, trace, webhook, gate));
    }

    private QqSmtpRuntime(SmtpDeployment deployment, SmtpDispatchGate gate, String id, String channel, String label,
               Function<ConsumerRoute, Function<ConsumerRecord<byte[], byte[]>, RecordListener.Handled>> listeners) {
        this.deployment = deployment;
        this.gate = gate;
        this.listeners = listeners;
        this.label = label;
        this.routes = List.of(new ConsumerRoute(MessageType.REALTIME, "rss." + channel + ".realtime",
                        "rss.push." + channel + ".realtime-" + id),
                new ConsumerRoute(MessageType.SUMMARY, "rss." + channel + ".summary", "rss.push." + channel + ".summary-" + id));
    }

    private static RecordListener.Handled handleFeishu(ConsumerRoute route, ConsumerRecord<byte[], byte[]> record,
            ConsumerPools pools, DeliveryStore store, TraceSink trace, FeishuWebhook webhook, SmtpDispatchGate gate) {
        var message = FeishuMessage.decode(record.value());
        if (!route.topic().equals(record.topic()) || message.messageType() != route.type()
                || !Arrays.equals(message.messageId().getBytes(StandardCharsets.UTF_8), record.key())) {
            throw new IllegalArgumentException("Feishu record does not match route or key");
        }
        var attempt = TraceAttempt.begin(trace, message.messageId(), TraceEvent.Kind.CONSUME);
        attempt.observe(TraceEvent.Stage.CONSUMED, TraceEvent.Status.OBSERVED);
        if (!gate.allows(message.targetAlias()) || !FeishuWebhook.fits(message.text())) {
            attempt.observe(TraceEvent.Stage.RULE, TraceEvent.Status.RECIPIENT_NOT_ALLOWED);
            throw new IllegalStateException("Feishu record target or content denied");
        }
        var headers = record.headers().headers(SmtpDispatchGate.HEADER).iterator();
        var header = headers.hasNext() ? headers.next() : null;
        var result = header == null || headers.hasNext()
                || !gate.claim(header.value(), record.topic(), record.key(), record.value())
                ? IdempotentDelivery.replayFeishu(store, message, attempt)
                : pools.execute(message.messageType(), () -> {
                    if (!gate.ready()) throw new IllegalStateException("Feishu gate closed");
                    return IdempotentDelivery.processFeishu(store, message, webhook, attempt);
                });
        return new RecordListener.Handled(new TopicPartition(record.topic(), record.partition()), record.offset(), message.messageId(), result);
    }

    public void start() {
        if (!deployment.verified() || !workers.isEmpty()) throw new IllegalStateException("SMTP deployment not ready");
        workers = routes.stream().map(route -> new Thread(() -> run(route), label + "-" + route.type())).toList();
        workers.forEach(Thread::start);
    }

    private void run(ConsumerRoute route) {
        try (var consumer = new PartitionConsumer(deployment.broker(), route, listeners.apply(route), this::stop)) {
            try {
                poll(consumer, route);
            } finally {
                stop();
            }
        } catch (RuntimeException failure) {
            LoggerFactory.getLogger(QqSmtpRuntime.class).warn("{} consumption stopped ({})",
                    label, failure.getClass().getSimpleName());
        } finally {
            stop();
        }
    }

    private void poll(PartitionConsumer consumer, ConsumerRoute route) {
            boolean reached = false;
            long readyDeadline = System.nanoTime() + java.time.Duration.ofSeconds(45).toNanos();
            while (!stopping.get()) {
                consumer.pollOnce();
                if (!reached && consumer.reached(deployment.end(route.group()))) {
                    reached = true;
                    if (readyGroups.incrementAndGet() == routes.size() && !stopping.get()) {
                        gate.open();
                        LoggerFactory.getLogger(QqSmtpRuntime.class).info("{} deployment READY", label);
                    }
                }
                if (!reached && System.nanoTime() >= readyDeadline) {
                    throw new IllegalStateException("SMTP consumer readiness deadline");
                }
            }
    }

    private void stop() {
        stopping.set(true);
        gate.close();
    }

    @Override
    public void close() {
        stop();
        for (var worker : workers) {
            try {
                worker.join(36_000);
                if (worker.isAlive()) throw new IllegalStateException("QQ SMTP consumer did not stop");
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("QQ SMTP shutdown interrupted");
            }
        }
    }
}
