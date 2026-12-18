package com.rssaustin.send.application;

import com.rssaustin.common.model.PushMessage;
import com.rssaustin.send.web.*;
import com.rssaustin.send.publish.*;
import com.rssaustin.push.trace.*;
import com.rssaustin.push.mail.SmtpDispatchGate;
import java.time.*;
import java.util.concurrent.*;
import static com.rssaustin.send.application.SendOutcome.State;

public record SendApplicationService(Clock clock, SendRequestParser parser, MessagePublisher publisher,
                                     Duration timeout, TraceSink trace, SmtpDispatchGate smtpGate) {
    public SendApplicationService(Clock clock, SendRequestParser parser, MessagePublisher publisher,
                                  Duration timeout, TraceSink trace) {
        this(clock, parser, publisher, timeout, trace, null);
    }

    public SendApplicationService(Clock clock, SendRequestParser parser, MessagePublisher publisher, Duration timeout) {
        this(clock,parser,publisher,timeout,TraceSink.NONE);
    }
    public SendOutcome send(byte[] raw) {
        long acceptedAt = clock.millis();
        if (acceptedAt <= 0) throw new IllegalStateException("Invalid server time");
        var request = parser.parse(raw);
        PushMessage message;
        try {
            message = new PushMessage(1, request.messageId(), request.templateId(), request.receiver(),
                    request.channel(), request.messageType(), request.subject(), request.body(), acceptedAt);
        } catch (IllegalArgumentException error) {
            throw new InvalidSendRequestException(error.getMessage().split(":", 2)[0]);
        }
        if (smtpGate != null && !smtpGate.allows(message.receiver())) {
            throw InvalidSendRequestException.recipientNotAllowed();
        }
        if (smtpGate != null && (message.subject().indexOf('\r') >= 0 || message.subject().indexOf('\n') >= 0)) {
            throw new InvalidSendRequestException("subject");
        }
        var attempt = TraceAttempt.begin(trace,message.messageId(),TraceEvent.Kind.API);
        var state = smtpGate != null && !smtpGate.ready() ? State.REJECTED : publish(message);
        attempt.observe(TraceEvent.Stage.API,TraceEvent.Status.valueOf(state.name()));
        return new SendOutcome(message.messageId(),state);
    }

    private State publish(PushMessage message) {
        try {
            var result = publisher.publish(message).toCompletableFuture().get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            return switch (result) {
                case CONFIRMED -> State.ACCEPTED;
                case REJECTED -> State.REJECTED;
            };
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return State.UNKNOWN;
        } catch (ExecutionException | RuntimeException | TimeoutException error) {
            Throwable cause = error;
            while ((cause instanceof ExecutionException || cause instanceof CompletionException) && cause.getCause() != null)
                cause = cause.getCause();
            if (cause instanceof PublishRejectedException) return State.REJECTED;
            if (cause instanceof TimeoutException) return State.TIMEOUT;
            return State.UNKNOWN;
        }
    }
}
