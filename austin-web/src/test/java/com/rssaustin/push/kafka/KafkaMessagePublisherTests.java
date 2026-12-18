package com.rssaustin.push.kafka;

import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.send.publish.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.test.system.*;
import org.junit.jupiter.api.extension.ExtendWith;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

@ExtendWith(OutputCaptureExtension.class)
class KafkaMessagePublisherTests {
    final MockProducer<String,String> producer = new MockProducer<>(false,new StringSerializer(),new StringSerializer());
    final KafkaMessagePublisher publisher = new KafkaMessagePublisher(producer,"rt","sum");

    PushMessage sample(MessageType type) {
        return new PushMessage(1,"id\nexample",1,"test@example.invalid",ChannelType.EMAIL,type,"Title","PrivateBody",1);
    }

    @ParameterizedTest @EnumSource(MessageType.class)
    void confirmsOnlyAfterCallback(MessageType type, CapturedOutput log) {
        var message = sample(type);
        var future = publisher.publish(message).toCompletableFuture();
        assertFalse(future.isDone());
        assertEquals(1,producer.history().size());
        var record = producer.history().get(0);
        assertEquals(type == MessageType.REALTIME ? "rt":"sum",record.topic());
        assertEquals(message.messageId(),record.key());
        assertEquals(message,PushMessageJsonCodec.decode(record.value()));
        assertTrue(producer.completeNext());
        assertEquals(PublishResult.CONFIRMED,future.join());
        assertTrue(log.getAll().contains("ACK aWQKZXhhbXBsZQ"));
        assertFalse(log.getAll().contains(message.messageId()));
        assertFalse(log.getAll().contains(message.body()));
    }

    @Test void failureClassification() {
        for (boolean sync : new boolean[]{true,false}) {
            check(sync,new TopicAuthorizationException("denied"),PublishRejectedException.class);
            check(sync,new CompletionException(new org.apache.kafka.common.errors.TimeoutException("late")),TimeoutException.class);
            check(sync,new IllegalStateException(),IllegalStateException.class);
        }
    }

    void check(boolean sync, RuntimeException error, Class<?> expected) {
        producer.sendException = sync ? error : null;
        var future = publisher.publish(sample(MessageType.SUMMARY)).toCompletableFuture();
        if (!sync) assertTrue(producer.errorNext(error));
        assertInstanceOf(expected,assertThrows(CompletionException.class,future::join).getCause());
    }

    @Test void missingMetadata() {
        Producer<String,String> client = mock(Producer.class);
        doAnswer(call -> {
            call.getArgument(1,Callback.class).onCompletion(null,null);
            return null;
        }).when(client).send(any(),any());
        var stage = new KafkaMessagePublisher(client,"rt","sum").publish(sample(MessageType.REALTIME));
        assertThrows(CompletionException.class, () -> stage.toCompletableFuture().join());
    }

    @Test void bothSwitchesRequired() {
        var context = new ApplicationContextRunner().withUserConfiguration(KafkaPublisherConfiguration.class);
        context.withPropertyValues("rss.kafka.enabled=true").run(c -> assertTrue(c.getBeansOfType(MessagePublisher.class).isEmpty()));
        context.withPropertyValues("spring.profiles.active=local-kafka","rss.kafka.enabled=false")
                .run(c -> assertTrue(c.getBeansOfType(MessagePublisher.class).isEmpty()));
    }
}
