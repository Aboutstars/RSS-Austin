package com.rssaustin.push.trace;

import org.springframework.core.io.ClassPathResource;
import redis.clients.jedis.Jedis;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.function.Supplier;

public final class TraceTimeline {
    public enum Write { NEW, DUPLICATE, EXPIRED }
    private static final String SCRIPT = script();
    private static final Comparator<TraceEvent> ORDER = Comparator.comparingLong(TraceEvent::occurredAtMs)
            .thenComparing(TraceEvent::attemptId).thenComparingInt(TraceEvent::sequence).thenComparing(TraceEvent::eventId);
    private final Supplier<Jedis> connections;

    public TraceTimeline(Supplier<Jedis> connections) { this.connections = Objects.requireNonNull(connections); }

    private static String script() {
        try {
            return new ClassPathResource("trace/trace-timeline.lua").getContentAsString(StandardCharsets.UTF_8);
        } catch (IOException error) { throw new UncheckedIOException(error); }
    }

    public static List<String> keys(String messageId) {
        if (!TraceEvent.idAllowed(messageId)) throw new IllegalArgumentException("Invalid trace message ID");
        try {
            String base = "rss:trace:v1:" + HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(messageId.getBytes(StandardCharsets.UTF_8)));
            return List.of(base+":index",base+":details");
        } catch (NoSuchAlgorithmException impossible) { throw new IllegalStateException(impossible); }
    }

    public Write project(TraceEvent event) {
        try (var client = connections.get()) {
            var result = client.eval(SCRIPT,keys(event.messageId()),List.of("WRITE",event.messageId(),event.json()));
            return Write.valueOf((String)result);
        }
    }

    public record Node(UUID eventId, int sequence, TraceEvent.Stage stage, TraceEvent.Status status, long occurredAtMs) {}
    public record Attempt(TraceEvent.Kind kind, UUID attemptId, TraceEvent.Stage lastObserved,
                          String channel, String evidence, Set<TraceEvent.Stage> conflictingStages, List<Node> nodes) {}
    public record Snapshot(String evidence,List<Attempt> attempts) {}

    public Snapshot read(String messageId) {
        List<?> values;
        try (var client = connections.get()) {
            values = (List<?>)client.eval(SCRIPT,keys(messageId),List.of("READ",messageId));
        }
        var events = new ArrayList<TraceEvent>();
        for (Object value : values) {
            var event = TraceEvent.decode(((String)value).getBytes(StandardCharsets.UTF_8));
            if (!event.messageId().equals(messageId)) throw new IllegalStateException("Inconsistent event scope");
            events.add(event);
        }
        return summarize(events);
    }

    static Snapshot summarize(List<TraceEvent> events) {
        var grouped = new LinkedHashMap<UUID,List<TraceEvent>>();
        events.stream().sorted(ORDER).forEach(e -> grouped.computeIfAbsent(e.attemptId(),k->new ArrayList<>()).add(e));
        var attempts = new ArrayList<Attempt>();
        for (var group : grouped.entrySet()) {
            var list = group.getValue();
            var kind = list.get(0).attemptKind();
            if (list.stream().anyMatch(e -> e.attemptKind()!=kind)) throw new IllegalStateException("Inconsistent attempt kind");
            var stage = list.stream().map(TraceEvent::stage).max(Comparator.naturalOrder()).orElseThrow();
            var findings = new EnumMap<TraceEvent.Stage,EnumSet<TraceEvent.Status>>(TraceEvent.Stage.class);
            for (var event : list) {
                switch (event.stage()) {
                    case API, CHANNEL, WRITEBACK ->
                            findings.computeIfAbsent(event.stage(),key->EnumSet.noneOf(TraceEvent.Status.class))
                                    .add(event.status());
                    default -> {}
                }
            }
            var channels = findings.getOrDefault(TraceEvent.Stage.CHANNEL,EnumSet.noneOf(TraceEvent.Status.class));
            boolean started = channels.remove(TraceEvent.Status.STARTED);
            var conflicts = EnumSet.noneOf(TraceEvent.Stage.class);
            findings.forEach((key,statuses)->{
                if (statuses.size()>1) conflicts.add(key);
            });
            String channel = conflicts.contains(TraceEvent.Stage.CHANNEL) ? "CONFLICT"
                    : channels.stream().findFirst().map(Enum::name)
                            .orElse(started ? "RESULT_NOT_OBSERVED" : "NOT_OBSERVED");
            attempts.add(new Attempt(kind,group.getKey(),stage,channel,
                    conflicts.isEmpty() ? "OBSERVED_ONLY" : "CONFLICT",Collections.unmodifiableSet(conflicts),
                    list.stream().map(e->new Node(e.eventId(),e.sequence(),e.stage(),
                            e.status(),e.occurredAtMs())).toList()));
        }
        return new Snapshot(attempts.isEmpty() ? "NO_VISIBLE_RECORDS" : "OBSERVED_ONLY",List.copyOf(attempts));
    }
}
