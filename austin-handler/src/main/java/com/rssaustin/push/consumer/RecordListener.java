package com.rssaustin.push.consumer;

import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.push.handler.HandlerChain;
import com.rssaustin.push.handler.HandlerResult;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.function.BiFunction;
import com.rssaustin.push.mail.SmtpDispatchGate;
import com.rssaustin.push.trace.*;
import com.rssaustin.common.model.PushMessage;

public final class RecordListener {
    private final ConsumerRoute route;
    private final HandlerChain chain;
    private final BiFunction<PushMessage, TraceAttempt, HandlerResult> execute;
    private final TraceSink trace;
    private final SmtpDispatchGate smtpGate;
    private final BiFunction<PushMessage, TraceAttempt, HandlerResult> replay;

    public RecordListener(ConsumerRoute route, HandlerChain chain) {
        this(route,chain,chain::process,TraceSink.NONE);
    }

    public RecordListener(ConsumerRoute route, HandlerChain chain, ConsumerPools pools) {
        this(route,chain,pools,TraceSink.NONE);
    }

    public RecordListener(ConsumerRoute route,HandlerChain chain,ConsumerPools pools,TraceSink trace) {
        this(route,chain,(message,attempt) -> pools.execute(message,chain,attempt),trace);
        Objects.requireNonNull(pools);
    }

    private RecordListener(ConsumerRoute route, HandlerChain chain,
                           BiFunction<PushMessage, TraceAttempt, HandlerResult> execute, TraceSink trace) {
        this(route, chain, execute, trace, null, null);
    }

    RecordListener(ConsumerRoute route, HandlerChain chain, ConsumerPools pools, TraceSink trace,
                   SmtpDispatchGate smtpGate, BiFunction<PushMessage, TraceAttempt, HandlerResult> replay) {
        this(route, chain, (message, attempt) -> pools.execute(message, chain, attempt), trace, smtpGate, replay);
    }

    private RecordListener(ConsumerRoute route, HandlerChain chain,
                           BiFunction<PushMessage, TraceAttempt, HandlerResult> execute, TraceSink trace,
                           SmtpDispatchGate smtpGate, BiFunction<PushMessage, TraceAttempt, HandlerResult> replay) {
        this.route = Objects.requireNonNull(route);
        this.chain = Objects.requireNonNull(chain);
        this.execute = execute;
        this.trace = Objects.requireNonNull(trace);
        this.smtpGate = smtpGate;
        this.replay = replay;
    }

    public ConsumerRoute route() { return route; }
    public HandlerChain chain() { return chain; }

    public record Handled(TopicPartition partition, long offset, String id, HandlerResult result) {}

    public Handled handle(ConsumerRecord<byte[], byte[]> record) {
        var message = PushMessageJsonCodec.decode(text(record.value()));
        if (!route.topic().equals(record.topic()) || message.channel() != ChannelType.EMAIL
                || message.messageType() != route.type() || !message.messageId().equals(text(record.key()))) {
            throw new IllegalArgumentException("Record does not match its route or key");
        }
        var attempt = TraceAttempt.begin(trace,message.messageId(),TraceEvent.Kind.CONSUME);
        attempt.observe(TraceEvent.Stage.CONSUMED,TraceEvent.Status.OBSERVED);
        var process = execute;
        if (smtpGate != null) {
            if (!smtpGate.allows(message.receiver())) {
                attempt.observe(TraceEvent.Stage.RULE, TraceEvent.Status.RECIPIENT_NOT_ALLOWED);
                throw new IllegalStateException("SMTP recipient policy denied Kafka record");
            }
            var headers = record.headers().headers(SmtpDispatchGate.HEADER).iterator();
            var header = headers.hasNext() ? headers.next() : null;
            if (header == null || headers.hasNext()
                    || !smtpGate.claim(header.value(), record.topic(), record.key(), record.value())) {
                process = replay;
            }
        }
        return new Handled(new TopicPartition(record.topic(), record.partition()), record.offset(),
                message.messageId(), process.apply(message,attempt));
    }

    private static String text(byte[] bytes) {
        if (bytes == null) throw new IllegalArgumentException("Missing Kafka key or value");
        try {
            return StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException error) {
            throw new IllegalArgumentException("Invalid UTF-8", error);
        }
    }
}
