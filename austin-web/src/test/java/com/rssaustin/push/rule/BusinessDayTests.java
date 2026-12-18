package com.rssaustin.push.rule;

import java.time.Instant;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class BusinessDayTests {
    @Test void calendarYear() {
        long midnight = Instant.parse("2025-12-31T16:00:00Z").toEpochMilli();
        String address = "A@example.invalid";
        var next = BusinessDay.of(address, midnight);
        assertTrue(next.key().endsWith(":2026-01-01"));
        assertEquals(midnight, next.start());
        for (int left : new int[]{1,1000}) {
            var old = BusinessDay.of(address, midnight-left);
            assertTrue(old.key().endsWith(":2025-12-31"));
            assertEquals(left, old.end() - (midnight-left));
        }
        assertEquals(next,BusinessDay.of("A@EXAMPLE.invalid",midnight));
        assertNotEquals(next,BusinessDay.of("a@example.invalid",midnight));
    }
}
