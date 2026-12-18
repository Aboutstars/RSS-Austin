package com.rssaustin.push.rule;

import com.rssaustin.common.enums.*;
import com.rssaustin.common.model.PushMessage;
import com.rssaustin.push.handler.*;
import org.junit.jupiter.api.Test;
import redis.clients.jedis.Jedis;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class ContentWindowRuleTests {
    @Test void dual() {
        var client = mock(Jedis.class);
        assertThrows(IllegalArgumentException.class, () -> new ContentWindowRule(() -> client,1,1,0));
        var rule = new RedisContentWindow(() -> client,1,1,Integer.MAX_VALUE,null);
        var error = new IllegalStateException("day mismatch");
        when(client.eval(anyString(),anyList(),anyList())).thenReturn("DAILY_LIMITED").thenThrow(error);
        assertEquals(RedisContentWindow.Verdict.DAILY_LIMITED,rule.decide("key","id","a@example.invalid"));
        assertSame(error,assertThrows(IllegalStateException.class, () -> rule.decide("key","id","a@example.invalid")));
        verify(client,times(2)).eval(eq(RedisContentWindow.SCRIPT),argThat(k -> k.size()==2),
                argThat(a -> a.size()==6 && a.get(3).equals("2147483647")));
    }
    @Test void limits() {
        for (int invalid : new int[]{0, -1, Integer.MIN_VALUE}) {
            assertThrows(IllegalArgumentException.class, () -> new ContentWindowRule(Jedis::new, invalid, 1));
            assertThrows(IllegalArgumentException.class, () -> new ContentWindowRule(Jedis::new, 1, invalid));
        }
        new ContentWindowRule(Jedis::new, Integer.MAX_VALUE, Integer.MAX_VALUE);
    }

    @Test void strictDecisions() {
        var client = mock(Jedis.class);
        var rule = new ContentWindowRule(() -> client);
        var context = mock(HandlerContext.class);
        var message = new PushMessage(1, "sample", 1001, "demo@example.invalid", ChannelType.EMAIL,
                MessageType.REALTIME, "subject", "body", 1);
        when(context.message()).thenReturn(message);
        var failure = new IllegalStateException();
        when(client.eval(RedisContentWindow.SCRIPT, List.of(ContentKey.of(message)),
                List.of("300000", "2", "sample")))
                .thenReturn("ALLOW", "DUPLICATE", "LIMITED", "OTHER", null).thenThrow(failure);
        assertEquals(HandlerNode.Continue.INSTANCE, rule.evaluate(context));
        assertEquals(new HandlerNode.Reject("DUPLICATE"), rule.evaluate(context));
        assertEquals(new HandlerNode.Reject("LIMITED"), rule.evaluate(context));
        assertThrows(IllegalStateException.class, () -> rule.evaluate(context));
        assertThrows(IllegalStateException.class, () -> rule.evaluate(context));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> rule.evaluate(context)));
        verify(client, times(6)).close();
    }
}
