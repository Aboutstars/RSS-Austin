package com.rssaustin.push.mail;

import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.common.enums.MessageType;
import com.rssaustin.common.codec.PushMessageJsonCodec;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ChannelRouterTests {
    private final ChannelStrategy strategy = mock(ChannelStrategy.class);
    private final PushMessage message = new PushMessage(1, "sample", 1001, "demo@example.invalid",
            ChannelType.EMAIL, MessageType.REALTIME, "RSS test", "Line one\nLine two", 1);

    @Test void delegatesOnce() {
        when(strategy.channel()).thenReturn(ChannelType.EMAIL);
        var router = new ChannelRouter(List.of(strategy));
        router.dispatch(message);
        verify(strategy).send(same(message));
        var error = new IllegalStateException();
        doThrow(error).when(strategy).send(message);
        assertSame(error, assertThrows(IllegalStateException.class, () -> router.dispatch(message)));
    }

    @Test void invalidRegistry() {
        assertThrows(IllegalArgumentException.class, () -> new ChannelRouter(List.of()));
        assertThrows(NullPointerException.class, () -> new ChannelRouter(java.util.Collections.singletonList(null)));
        assertThrows(NullPointerException.class, () -> new ChannelRouter(List.of(strategy)));
        when(strategy.channel()).thenReturn(ChannelType.EMAIL);
        assertThrows(IllegalArgumentException.class, () -> new ChannelRouter(List.of(strategy, strategy)));
        verify(strategy, never()).send(any());
    }

    @Test void unknownChannel() {
        when(strategy.channel()).thenReturn(ChannelType.EMAIL);
        var router = new ChannelRouter(List.of(strategy));
        var json = PushMessageJsonCodec.encode(message).replace("EMAIL", "UNKNOWN");
        assertThrows(IllegalArgumentException.class, () -> router.dispatch(PushMessageJsonCodec.decode(json)));
        verify(strategy, never()).send(any());
    }
}
