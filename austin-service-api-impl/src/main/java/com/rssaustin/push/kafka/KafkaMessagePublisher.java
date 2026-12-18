package com.rssaustin.push.kafka;

import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.send.publish.*;
import com.rssaustin.push.mail.SmtpDispatchGate;
import com.rssaustin.push.feishu.FeishuMessage;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.UUID;
import java.util.concurrent.*;

public class KafkaMessagePublisher implements MessagePublisher {
    private static final Logger LOG = LoggerFactory.getLogger(KafkaMessagePublisher.class);
    private final Producer<String, String> producer;
    private final String realtime;
    private final String summary;
    private final SmtpDispatchGate smtpGate;
    private final boolean feishu;

    KafkaMessagePublisher(Producer<String, String> producer, String realtime, String summary) {
        this(producer, realtime, summary, null);
    }

    KafkaMessagePublisher(Producer<String, String> producer, String realtime, String summary, SmtpDispatchGate smtpGate) {
        this(producer, realtime, summary, smtpGate, false);
    }

    public static KafkaMessagePublisher feishu(Producer<String, String> producer, SmtpDispatchGate gate) {
        return new KafkaMessagePublisher(producer, "rss.feishu.realtime", "rss.feishu.summary", gate, true);
    }

    private KafkaMessagePublisher(Producer<String, String> producer, String realtime, String summary, SmtpDispatchGate smtpGate,
                                  boolean feishu) {
        this.producer = producer;
        this.realtime = realtime;
        this.summary = summary;
        this.smtpGate = smtpGate;
        this.feishu = feishu;
    }

    @Override
    public CompletionStage<PublishResult> publish(PushMessage message) {
        if (feishu) return CompletableFuture.failedFuture(new PublishRejectedException());
        String topic = switch (message.messageType()) {
            case REALTIME -> realtime;
            case SUMMARY -> summary;
        };
        String value;
        try {
            value = PushMessageJsonCodec.encode(message);
        } catch (IllegalStateException failure) {
            return CompletableFuture.failedFuture(new PublishRejectedException());
        }
        return publish(topic, message.messageId(), value, message.receiver());
    }

    public CompletionStage<PublishResult> publishFeishu(FeishuMessage message) {
        if (!feishu) return CompletableFuture.failedFuture(new PublishRejectedException());
        String topic = switch (message.messageType()) {
            case REALTIME -> realtime;
            case SUMMARY -> summary;
        };
        return publish(topic, message.messageId(), message.encode(), message.targetAlias());
    }

    private CompletionStage<PublishResult> publish(String topic, String id, String value, String target) {
        var record = new ProducerRecord<>(topic, id, value);
        final UUID permit;
        if (smtpGate == null) {
            permit = null;
        } else {
            if (!smtpGate.allows(target)) {
                return CompletableFuture.failedFuture(new PublishRejectedException());
            }
            permit = smtpGate.issue(topic, record.key().getBytes(StandardCharsets.UTF_8),
                    record.value().getBytes(StandardCharsets.UTF_8)).orElse(null);
            if (permit == null) return CompletableFuture.failedFuture(new PublishRejectedException());
            record.headers().add(SmtpDispatchGate.HEADER, SmtpDispatchGate.encode(permit));
        }
        var result = new CompletableFuture<PublishResult>();
        try {
            producer.send(record, (metadata, failure) -> {
                if (failure != null) {
                    if (permit != null && failure instanceof TopicAuthorizationException) smtpGate.revoke(permit);
                    fail(result, failure);
                } else if (metadata == null || !topic.equals(metadata.topic())
                        || metadata.partition() < 0 || metadata.offset() < 0) {
                    result.completeExceptionally(new IllegalStateException("Invalid Kafka acknowledgement"));
                } else {
                    try {
                        String token = Base64.getUrlEncoder().withoutPadding()
                                .encodeToString(record.key().getBytes(StandardCharsets.UTF_8));
                        if (feishu) LOG.info("Feishu ACK {} {} {}", topic, metadata.partition(), metadata.offset());
                        else LOG.info("ACK {} {} {} {}", token, topic, metadata.partition(), metadata.offset());
                    } finally {
                        result.complete(PublishResult.CONFIRMED);
                    }
                }
            });
        } catch (RuntimeException failure) {
            if (permit != null && failure instanceof TopicAuthorizationException) smtpGate.revoke(permit);
            if (failure instanceof InterruptException) Thread.currentThread().interrupt();
            fail(result, failure);
        }
        return result;
    }

    private static void fail(CompletableFuture<PublishResult> result, Throwable cause) {
        while ((cause instanceof ExecutionException || cause instanceof CompletionException) && cause.getCause() != null) {
            cause = cause.getCause();
        }
        if (cause instanceof org.apache.kafka.common.errors.TimeoutException) {
            cause = new TimeoutException("Kafka acknowledgement timed out");
        } else if (cause instanceof TopicAuthorizationException) {
            cause = new PublishRejectedException();
        }
        result.completeExceptionally(cause);
    }
}
