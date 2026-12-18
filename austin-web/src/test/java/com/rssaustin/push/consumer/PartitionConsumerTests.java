package com.rssaustin.push.consumer;

import com.rssaustin.common.codec.PushMessageJsonCodec;
import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.Duration;
import java.util.*;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PartitionConsumerTests {
    final String topic = "rss.email.realtime";
    final TopicPartition tp = new TopicPartition(topic, 2);
    final ConsumerRoute route = new ConsumerRoute(MessageType.REALTIME, topic, "rss.push.email.realtime");
    final Consumer<byte[],byte[]> client = mock(Consumer.class);
    final HandlerNode check = mock(HandlerNode.class);
    final MessageDispatcher end = mock(MessageDispatcher.class);
    final String json = PushMessageJsonCodec.encode(new PushMessage(1, "demo", 1, "a@example.invalid",
            ChannelType.EMAIL, MessageType.REALTIME, "Title", "Body", 1));

    PartitionConsumer session() {
        var row = new ConsumerRecord<>(topic, 2, 7L, "demo".getBytes(UTF_8), json.getBytes(UTF_8));
        when(client.poll(any(Duration.class))).thenReturn(new ConsumerRecords<>(Map.of(tp,List.of(row))));
        return new PartitionConsumer(client, new RecordListener(route,
                new HandlerChain(check, c -> HandlerNode.Continue.INSTANCE, end)));
    }

    @ParameterizedTest @ValueSource(booleans = {true,false})
    void commitOnlyCurrentPartition(boolean reject) {
        when(check.evaluate(any())).thenReturn(reject ? new HandlerNode.Reject("limit") : HandlerNode.Continue.INSTANCE);
        try (var session = session()) {
            assertEquals("demo", session.pollOnce().orElseThrow().id());
            verify(client).commitSync(Map.of(tp,new OffsetAndMetadata(8)),Duration.ofSeconds(10));
            verify(end,times(reject ? 0 : 1)).dispatch(any());
        }
    }

    @ParameterizedTest @ValueSource(booleans = {true,false})
    void terminalFailure(boolean commit) {
        var original = new IllegalStateException("original");
        var closing = new IllegalStateException("close");
        when(check.evaluate(any())).thenReturn(HandlerNode.Continue.INSTANCE);
        if (commit) doThrow(original).when(client).commitSync(anyMap(),any(Duration.class));
        else doThrow(original).when(end).dispatch(any());
        doThrow(closing).when(client).close(any(Duration.class));
        var observed = assertThrows(IllegalStateException.class, () -> {
            try (var session = session()) {
                try {
                    session.pollOnce();
                } finally {
                    assertThrows(IllegalStateException.class, session::pollOnce);
                }
            }
        });
        assertSame(original,observed);
        assertArrayEquals(new Throwable[]{closing},observed.getSuppressed());
        verify(client).poll(any(Duration.class));
        verify(client,times(commit ? 1 : 0)).commitSync(anyMap(),any(Duration.class));
    }

    @Test void malformedRecordsNeverEnterChain() {
        var listener = new RecordListener(route,new HandlerChain(check,check,end));
        byte[] key = "demo".getBytes(UTF_8);
        byte[] value = json.getBytes(UTF_8);
        byte[] bad = {(byte) 0xff};
        for (byte[] bytes : Arrays.asList(null,bad,"[]".getBytes(UTF_8),
                json.replace("\"schemaVersion\":1","\"schemaVersion\":2").getBytes(UTF_8),
                json.replace("REALTIME","SUMMARY").getBytes(UTF_8))) {
            assertThrows(IllegalArgumentException.class, () -> listener.handle(new ConsumerRecord<>(topic,2,7,key,bytes)));
        }
        for (byte[] bytes : Arrays.asList(null,bad,"other".getBytes(UTF_8))) {
            assertThrows(IllegalArgumentException.class, () -> listener.handle(new ConsumerRecord<>(topic,2,7,bytes,value)));
        }
        assertThrows(IllegalArgumentException.class, () -> listener.handle(new ConsumerRecord<>("other",2,7,key,value)));
        verifyNoInteractions(check,end);
    }
}
