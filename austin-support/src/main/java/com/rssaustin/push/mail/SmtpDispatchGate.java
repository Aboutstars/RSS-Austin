package com.rssaustin.push.mail;

import com.rssaustin.common.model.PushMessage;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.*;
import java.util.function.LongSupplier;

/** One process owns both the issuing HTTP publisher and the consuming listeners. */
public final class SmtpDispatchGate {
    public static final String HEADER = "rss-smtp-permit";
    private static final int MAX_PENDING = 128;
    private static final long LIFETIME = Duration.ofMinutes(5).toNanos();
    private final Set<String> recipients;
    private final LongSupplier nanoTime;
    private final Map<UUID, Permit> pending = new HashMap<>();
    private boolean open;
    private boolean stopped;
    private final boolean groups;

    private record Permit(byte[] record, long issued) {}

    public SmtpDispatchGate(Collection<String> recipients) {
        this(recipients, System::nanoTime);
    }

    SmtpDispatchGate(Collection<String> recipients, LongSupplier nanoTime) {
        this(recipients, nanoTime, false);
    }

    public static SmtpDispatchGate forGroupAliases(Collection<String> aliases) {
        return new SmtpDispatchGate(aliases, System::nanoTime, true);
    }

    private SmtpDispatchGate(Collection<String> recipients, LongSupplier nanoTime, boolean groups) {
        this.groups = groups;
        var validated = new HashSet<String>();
        for (String address : recipients) {
            if (groups && !com.rssaustin.push.feishu.FeishuMessage.validAlias(address)) {
                throw new IllegalArgumentException("Invalid group alias");
            }
            if (!validated.add(groups ? address : canonicalAddress(address))) {
                throw new IllegalArgumentException("Duplicate SMTP recipient");
            }
        }
        if (validated.isEmpty()) throw new IllegalArgumentException("SMTP recipient list required");
        this.recipients = Set.copyOf(validated);
        this.nanoTime = Objects.requireNonNull(nanoTime);
    }

    static String canonicalAddress(String address) {
        // Share the v1 single-address validation instead of accepting envelope syntax.
        new PushMessage(1, "validation", 1, address, com.rssaustin.common.enums.ChannelType.EMAIL,
                com.rssaustin.common.enums.MessageType.REALTIME, "validation", "validation", 1);
        int separator = address.lastIndexOf('@');
        return address.substring(0, separator + 1) + address.substring(separator + 1).toLowerCase(Locale.ROOT);
    }

    public boolean allows(String address) {
        try {
            return address != null && recipients.contains(groups ? address : canonicalAddress(address));
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    public synchronized void open() {
        if (stopped) throw new IllegalStateException("SMTP gate has stopped");
        open = true;
    }

    public synchronized boolean ready() {
        return open;
    }

    public synchronized void close() {
        stopped = true;
        open = false;
        pending.clear();
    }

    public synchronized <T> T submitIfOpen(java.util.function.Supplier<T> submit) {
        return open && !Thread.currentThread().isInterrupted() ? submit.get() : null;
    }

    /** Linearize close against the actual nonblocking TCP connect, not against a readiness read. */
    synchronized boolean beginConnection(SocketChannel channel, InetSocketAddress endpoint, long deadline)
            throws IOException {
        if (channel.isBlocking()) throw new IllegalArgumentException("SMTP connect must be nonblocking");
        if (!open || Thread.currentThread().isInterrupted()) throw new IOException("QQ SMTP outbound stopped");
        if (deadline - nanoTime.getAsLong() <= 0) throw new SocketTimeoutException("QQ SMTP connect deadline");
        return channel.connect(endpoint);
    }

    public synchronized Optional<UUID> issue(String topic, byte[] key, byte[] value) {
        if (!open) return Optional.empty();
        long now = nanoTime.getAsLong();
        pending.values().removeIf(permit -> expired(permit, now));
        if (pending.size() >= MAX_PENDING) return Optional.empty();
        var id = UUID.randomUUID();
        pending.put(id, new Permit(fingerprint(topic, key, value), now));
        return Optional.of(id);
    }

    public synchronized void revoke(UUID id) {
        pending.remove(id);
    }

    public synchronized boolean claim(byte[] header, String topic, byte[] key, byte[] value) {
        if (!open || header == null || header.length != 16) return false;
        var bytes = ByteBuffer.wrap(header);
        var id = new UUID(bytes.getLong(), bytes.getLong());
        var permit = pending.get(id);
        if (permit == null) return false;
        if (expired(permit, nanoTime.getAsLong())) {
            pending.remove(id);
            return false;
        }
        if (!MessageDigest.isEqual(permit.record(), fingerprint(topic, key, value))) return false;
        pending.remove(id);
        return true;
    }

    public static byte[] encode(UUID id) {
        return ByteBuffer.allocate(16).putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).array();
    }

    private static boolean expired(Permit permit, long now) {
        return now - permit.issued() >= LIFETIME;
    }

    private static byte[] fingerprint(String topic, byte[] key, byte[] value) {
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            for (var field : List.of(topic.getBytes(StandardCharsets.UTF_8), key, value)) {
                digest.update(ByteBuffer.allocate(4).putInt(field.length).array());
                digest.update(field);
            }
            return digest.digest();
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
