package com.rssaustin.push.feishu;

import com.rssaustin.push.kafka.KafkaMessagePublisher;
import com.rssaustin.push.mail.SmtpDispatchGate;
import com.rssaustin.push.trace.*;
import com.rssaustin.send.application.SendOutcome;
import com.rssaustin.send.publish.PublishRejectedException;
import java.util.concurrent.*;
import org.apache.kafka.clients.producer.Producer;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import static com.rssaustin.send.application.SendOutcome.State.*;

/** Admission (including the non-secret alias allowlist), broker acknowledgement and trace evidence. */
@Service
@Profile("feishu-webhook & !qq-smtp & !local-demo")
public final class FeishuSendService {
    private final KafkaMessagePublisher publisher;
    private final SmtpDispatchGate gate;
    private final TraceSink trace;


    public FeishuSendService(Producer<String, String> producer, SmtpDispatchGate gate, TraceSink trace) {
        this.publisher = KafkaMessagePublisher.feishu(producer, gate);
        this.gate = gate;
        this.trace = trace;
    }

    public SendOutcome send(FeishuMessage message) {
        if (!gate.allows(message.targetAlias())) {
            throw new DisallowedAliasException();
        }
        var attempt = TraceAttempt.begin(trace, message.messageId(), TraceEvent.Kind.API);
        var state = gate.ready() ? publish(message) : REJECTED;
        attempt.observe(TraceEvent.Stage.API, TraceEvent.Status.valueOf(state.name()));
        return new SendOutcome(message.messageId(), state);
    }

    private SendOutcome.State publish(FeishuMessage message) {
        try {
            return switch (publisher.publishFeishu(message).toCompletableFuture().get(3, TimeUnit.SECONDS)) {
                case CONFIRMED -> ACCEPTED;
                case REJECTED -> REJECTED;
            };
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            return UNKNOWN;
        } catch (ExecutionException | RuntimeException | TimeoutException failure) {
            Throwable cause = failure;
            while ((cause instanceof ExecutionException || cause instanceof CompletionException) && cause.getCause() != null) {
                cause = cause.getCause();
            }
            if (cause instanceof PublishRejectedException) return REJECTED;
            return cause instanceof TimeoutException ? TIMEOUT : UNKNOWN;
        }
    }

    public static final class DisallowedAliasException extends IllegalArgumentException {}
}
