package com.rssaustin.push.consumer;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import redis.clients.jedis.Jedis;

/** Pure configuration checks must precede construction of any client for a QQ deployment. */
public final class SmtpDeployment implements AutoCloseable {
    public static final String PREFIX = "rss.push.smtp.";
    public static final String PROFILE = "qq-smtp";
    public static final String FEISHU_PROFILE = "feishu-webhook";
    public static final String FEISHU_PREFIX = "rss.push.feishu.";
    private static final String BUSINESS_HOST = "rss.push.delivery.host";
    private static final String TRACE_HOST = "rss.push.trace.redis.host";
    private final String broker;
    private final String prefix;
    private final String channel;
    private final String markerKey;
    private FileChannel stateChannel;
    private FileLock lock;
    private String marker;
    private boolean verified;
    private Map<String, Map<TopicPartition, Long>> endByGroup = Map.of();

    private SmtpDeployment(String broker, boolean feishu) {
        this.broker = broker;
        this.prefix = feishu ? FEISHU_PREFIX : PREFIX;
        this.channel = feishu ? "feishu" : "email";
        this.markerKey = feishu ? "rss:feishu:deployment" : "rss:smtp:deployment";
    }

    public static boolean feishuIntended(Environment env) {
        return env.acceptsProfiles(Profiles.of(FEISHU_PROFILE))
                || env.getProperty(FEISHU_PREFIX + "enabled", Boolean.class, false)
                || List.of("bootstrap-servers", "deployment-id", "aliases")
                        .stream().anyMatch(key -> env.containsProperty(FEISHU_PREFIX + key));
    }

    public static boolean protectedMode(Environment env) {
        return intended(env) || feishuIntended(env);
    }

    private static List<String> topics(String channel) {
        return List.of("rss." + channel + ".realtime", "rss." + channel + ".summary", "rss.push.trace.v1");
    }

    public static boolean intended(Environment env) {
        return env.acceptsProfiles(Profiles.of(PROFILE))
                || env.getProperty(PREFIX + "enabled", Boolean.class, false)
                || List.of("bootstrap-servers", "deployment-id", "cluster-id", "recipients", "sender")
                        .stream().anyMatch(name -> env.containsProperty(PREFIX + name));
    }

    /** Validates only configuration; cluster/topic identities require an independent Admin check. */
    public static SmtpDeployment preflight(Environment env) {
        boolean feishu = feishuIntended(env);
        String prefix = feishu ? FEISHU_PREFIX : PREFIX;
        String label = feishu ? "Feishu" : "QQ SMTP";
        if (!protectedMode(env)) throw new IllegalArgumentException("Protected channel mode not requested");
        if ((feishu && intended(env)) || !env.acceptsProfiles(Profiles.of(feishu ? FEISHU_PROFILE : PROFILE))
                || !env.getProperty(prefix + "enabled", Boolean.class, false)
                || env.acceptsProfiles(Profiles.of("local-demo"))
                || env.getProperty("rss.push.mail.mock.enabled", Boolean.class, false)
                || !env.acceptsProfiles(Profiles.of("local-kafka"))
                || !env.acceptsProfiles(Profiles.of("local-trace"))
                || !Arrays.stream(new String[]{"rss.kafka.enabled", "rss.push.delivery.enabled",
                        "rss.push.trace.publish-enabled", "rss.push.trace.projector-enabled", "rss.push.trace.query-enabled"})
                        .allMatch(key -> env.getProperty(key, Boolean.class, false))) {
            throw new IllegalArgumentException("Incomplete or conflicting " + label + " mode");
        }
        if (!"127.0.0.1".equals(env.getProperty("server.address"))
                || !"127.0.0.1".equals(env.getProperty(BUSINESS_HOST))
                || !"127.0.0.1".equals(env.getProperty(TRACE_HOST))) {
            throw new IllegalArgumentException("QQ SMTP requires explicit loopback services");
        }
        if (!"none".equalsIgnoreCase(env.getProperty("server.forward-headers-strategy", "none"))) {
            throw new IllegalArgumentException("QQ SMTP does not accept forwarded HTTP authority");
        }
        if (List.of(prefix + "host", prefix + "port", prefix + "trust-store", "spring.mail.host", "spring.mail.jndi-name")
                .stream().anyMatch(env::containsProperty)) {
            throw new IllegalArgumentException("QQ SMTP does not allow endpoint or trust overrides");
        }
        String broker = env.getProperty(prefix + "bootstrap-servers", "");
        if (!broker.matches("127[.]0[.]0[.]1:[0-9]{1,5}")
                || !broker.equals(env.getProperty("rss.kafka.bootstrap-servers"))
                || !broker.equals(env.getProperty("rss.push.trace.bootstrap-servers"))) {
            throw new IllegalArgumentException("Explicit QQ SMTP Kafka endpoint required");
        }
        int brokerPort = isolatedPort(Integer.parseInt(broker.substring(10)));
        int deliveryPort = isolatedPort(env.getProperty("rss.push.delivery.port", Integer.class, 0));
        int tracePort = isolatedPort(env.getProperty("rss.push.trace.redis.port", Integer.class, 0));
        if (brokerPort == deliveryPort || brokerPort == tracePort || deliveryPort == tracePort) {
            throw new IllegalArgumentException("QQ SMTP service endpoints must be independent");
        }
        String deliveryId = env.getProperty("rss.push.delivery.run-id", "");
        String traceId = env.getProperty("rss.push.trace.redis.run-id", "");
        if (!deliveryId.matches("[a-f0-9]{40}") || !traceId.matches("[a-f0-9]{40}") || deliveryId.equals(traceId)) {
            throw new IllegalArgumentException("QQ SMTP Redis identities must be independent");
        }
        validateDeclaredIdentity(env, prefix, feishu ? "feishu" : "email");
        return new SmtpDeployment(broker, feishu);
    }

    private static void validateDeclaredIdentity(Environment env, String prefix, String channel) {
        var topics = topics(channel);
        try {
            String id = env.getRequiredProperty(prefix + "deployment-id");
            if (!UUID.fromString(id).toString().equals(id)) throw new IllegalArgumentException();
            org.apache.kafka.common.Uuid.fromString(env.getRequiredProperty(prefix + "cluster-id"));
            for (String topic : topics) {
                var declared = org.apache.kafka.common.Uuid.fromString(env.getRequiredProperty(prefix + "topic-id." + topic));
                if (declared.equals(org.apache.kafka.common.Uuid.ZERO_UUID)) throw new IllegalArgumentException();
            }
            var mode = env.getRequiredProperty(prefix + "deployment-mode");
            if (!Set.of("initialize", "resume").contains(mode)) throw new IllegalArgumentException();
            for (String key : List.of(prefix + "state-directory", prefix + "delivery-directory", prefix + "trace-directory")) {
                if (env.getRequiredProperty(key).isBlank()) throw new IllegalArgumentException();
                Path.of(env.getRequiredProperty(key));
            }
            if (!topics.get(0).equals(env.getRequiredProperty("rss.kafka.realtime"))
                    || !topics.get(1).equals(env.getRequiredProperty("rss.kafka.summary"))
                    || !("rss.trace.timeline.v1-" + id).equals(env.getRequiredProperty("rss.push.trace.group"))) {
                throw new IllegalArgumentException();
            }
        } catch (RuntimeException invalid) {
            throw new IllegalArgumentException("Incomplete QQ SMTP deployment identity");
        }
    }

    public String broker() {
        return broker;
    }

    public boolean verified() {
        return verified;
    }

    public Map<TopicPartition, Long> end(String group) {
        return Objects.requireNonNull(endByGroup.get(group), "Unverified SMTP group");
    }

    public static SmtpDeployment verify(Environment env, String policy, Jedis business, Jedis trace) {
        var deployment = preflight(env);
        try {
            deployment.bind(env, policy, business, trace);
            return deployment;
        } catch (Exception failure) {
            deployment.close();
            throw new IllegalStateException((deployment.channel.equals("feishu") ? "Feishu" : "QQ SMTP")
                    + " deployment identity or baseline not verified");
        }
    }

    private void bind(Environment env, String policy, Jedis business, Jedis trace) throws Exception {
        String id = env.getRequiredProperty(prefix + "deployment-id");
        if (!UUID.fromString(id).toString().equals(id)) throw new IllegalArgumentException("Invalid deployment ID");
        var mode = env.getRequiredProperty(prefix + "deployment-mode");
        if (!mode.equals("initialize") && !mode.equals("resume")) throw new IllegalArgumentException("Invalid deployment mode");
        boolean initialize = mode.equals("initialize");
        Path directory = Path.of(env.getRequiredProperty(prefix + "state-directory")).toRealPath();
        Path workspace = Path.of("").toAbsolutePath().toRealPath();
        Path businessDirectory = verifiedRedisDirectory(env, prefix + "delivery-directory", business, workspace);
        Path traceDirectory = verifiedRedisDirectory(env, prefix + "trace-directory", trace, workspace);
        if (!directory.startsWith(workspace) || directory.equals(workspace)
                || !directory.getFileName().toString().equals(id)
                || overlaps(directory, businessDirectory) || overlaps(directory, traceDirectory)
                || overlaps(businessDirectory, traceDirectory)) {
            throw new IllegalArgumentException("Separate project-local deployment directory required");
        }
        stateChannel = FileChannel.open(directory.resolve("deployment.lock"), StandardOpenOption.CREATE,
                StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
        lock = stateChannel.tryLock();
        if (lock == null) throw new IllegalStateException("Deployment already locked");
        Path manifest = directory.resolve("deployment.state");
        boolean present = Files.exists(manifest, LinkOption.NOFOLLOW_LINKS);
        if (initialize == present || (present && !Files.isRegularFile(manifest, LinkOption.NOFOLLOW_LINKS))) {
            throw new IllegalStateException("Unexpected deployment state file");
        }
        if (!"yes".equals(business.configGet("appendonly").get("appendonly"))
                || !"always".equals(business.configGet("appendfsync").get("appendfsync"))
                || !"noeviction".equals(business.configGet("maxmemory-policy").get("maxmemory-policy"))) {
            throw new IllegalStateException("Business Redis persistence not verified");
        }
        if (initialize && (business.dbSize() != 0 || trace.dbSize() != 0)) {
            throw new IllegalStateException("Initialization requires empty private Redis databases");
        }
        marker = id;
        if (!initialize) verifyBusinessMarker(business);
        var topicGroups = new TreeMap<>(Map.of(
                "rss." + channel + ".realtime", "rss.push." + channel + ".realtime-" + id,
                "rss." + channel + ".summary", "rss.push." + channel + ".summary-" + id,
                "rss.push.trace.v1", "rss.trace.timeline.v1-" + id));
        if (!("rss." + channel + ".realtime").equals(env.getRequiredProperty("rss.kafka.realtime"))
                || !("rss." + channel + ".summary").equals(env.getRequiredProperty("rss.kafka.summary"))
                || !topicGroups.get("rss.push.trace.v1").equals(env.getRequiredProperty("rss.push.trace.group"))) {
            throw new IllegalStateException("Unexpected QQ SMTP routes");
        }
        try (var admin = Admin.create(Map.of("bootstrap.servers", broker, "request.timeout.ms", 2500,
                "default.api.timeout.ms", 5000))) {
            var cluster = admin.describeCluster();
            String clusterId = cluster.clusterId().get(5, TimeUnit.SECONDS);
            var nodes = cluster.nodes().get(5, TimeUnit.SECONDS);
            if (!env.getRequiredProperty(prefix + "cluster-id").equals(clusterId) || nodes.size() != 1
                    || nodes.stream().anyMatch(node -> !broker.equals(node.host() + ":" + node.port()))) {
                throw new IllegalStateException("QQ SMTP Kafka cluster mismatch");
            }
            var topics = admin.describeTopics(topicGroups.keySet()).allTopicNames().get(5, TimeUnit.SECONDS);
            var state = new StringBuilder().append(id).append('\n').append(broker).append('\n').append(clusterId)
                    .append('\n').append(env.getRequiredProperty(BUSINESS_HOST)).append(':')
                    .append(env.getRequiredProperty("rss.push.delivery.port")).append(' ')
                    .append(env.getRequiredProperty("rss.push.delivery.run-id")).append(' ').append(businessDirectory).append('\n')
                    .append(env.getRequiredProperty(TRACE_HOST)).append(':')
                    .append(env.getRequiredProperty("rss.push.trace.redis.port")).append(' ')
                    .append(env.getRequiredProperty("rss.push.trace.redis.run-id")).append(' ').append(traceDirectory).append('\n')
                    .append(policy).append('\n');
            var ends = new HashMap<String, Map<TopicPartition, Long>>();
            var initial = new HashMap<String, Map<TopicPartition, OffsetAndMetadata>>();
            for (var entry : topicGroups.entrySet()) {
                String topic = entry.getKey();
                String group = entry.getValue();
                var description = topics.get(topic);
                if (!description.topicId().toString().equals(env.getRequiredProperty(prefix + "topic-id." + topic))) {
                    throw new IllegalStateException("QQ SMTP topic ID mismatch");
                }
                var partitions = description.partitions().stream().map(partition -> partition.partition()).sorted().toList();
                state.append(topic).append(' ').append(description.topicId()).append(' ')
                        .append(group).append(' ').append(partitions).append('\n');
                var result = admin.describeConsumerGroups(List.of(group)).describedGroups().get(group);
                try {
                    if (!result.get(5, TimeUnit.SECONDS).members().isEmpty()) {
                        throw new IllegalStateException("QQ SMTP group is not idle");
                    }
                } catch (java.util.concurrent.ExecutionException absent) {
                    if (!initialize || !(absent.getCause() instanceof org.apache.kafka.common.errors.GroupIdNotFoundException)) {
                        throw absent;
                    }
                }
                var committed = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                        .get(5, TimeUnit.SECONDS);
                var startQuery = new HashMap<TopicPartition, OffsetSpec>();
                var endQuery = new HashMap<TopicPartition, OffsetSpec>();
                for (int partition : partitions) {
                    var tp = new TopicPartition(topic, partition);
                    startQuery.put(tp, OffsetSpec.earliest());
                    endQuery.put(tp, OffsetSpec.latest());
                }
                var starts = admin.listOffsets(startQuery).all().get(5, TimeUnit.SECONDS);
                var tails = admin.listOffsets(endQuery).all().get(5, TimeUnit.SECONDS);
                var groupEnd = new HashMap<TopicPartition, Long>();
                var baseline = new HashMap<TopicPartition, OffsetAndMetadata>();
                if (initialize ? !committed.isEmpty() : !committed.keySet().equals(startQuery.keySet())) {
                    throw new IllegalStateException("QQ SMTP group baseline mismatch");
                }
                for (var tp : startQuery.keySet()) {
                    long begin = starts.get(tp).offset();
                    long end = tails.get(tp).offset();
                    groupEnd.put(tp, end);
                    if (initialize) {
                        if (begin != 0 || end != 0) throw new IllegalStateException("QQ SMTP topic is not empty");
                        baseline.put(tp, new OffsetAndMetadata(0));
                    } else if (committed.get(tp).offset() < begin || committed.get(tp).offset() > end) {
                        throw new IllegalStateException("QQ SMTP group position out of range");
                    }
                }
                ends.put(group, Map.copyOf(groupEnd));
                initial.put(group, baseline);
            }
            if (initialize) {
                // An interrupted initialization leaves evidence and cannot be retried against this state.
                Files.writeString(manifest, "INITIALIZING\n", StandardOpenOption.CREATE_NEW);
                if (business.setnx(markerKey, marker) != 1) {
                    throw new IllegalStateException("QQ SMTP deployment marker already exists");
                }
                for (var entry : initial.entrySet()) {
                    admin.alterConsumerGroupOffsets(entry.getKey(), entry.getValue()).all().get(5, TimeUnit.SECONDS);
                    var actual = admin.listConsumerGroupOffsets(entry.getKey()).partitionsToOffsetAndMetadata()
                            .get(5, TimeUnit.SECONDS);
                    if (!actual.keySet().equals(entry.getValue().keySet())
                            || actual.values().stream().anyMatch(offset -> offset.offset() != 0)) {
                        throw new IllegalStateException("QQ SMTP zero baseline not confirmed");
                    }
                }
                Files.writeString(manifest, state.toString(), StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING,
                        LinkOption.NOFOLLOW_LINKS);
            } else if (!state.toString().equals(Files.readString(manifest))) {
                throw new IllegalStateException("QQ SMTP deployment binding changed");
            }
            endByGroup = Map.copyOf(ends);
            verified = true;
        }
    }

    public void verifyBusinessMarker(Jedis client) {
        if (!Objects.equals(marker, client.get(markerKey)) || marker == null || client.pttl(markerKey) != -1) {
            throw new IllegalStateException("QQ SMTP deployment marker not verified");
        }
    }

    private static Path verifiedRedisDirectory(Environment env, String key, Jedis client, Path workspace) throws IOException {
        var directory = Path.of(env.getRequiredProperty(key)).toRealPath();
        var actual = Path.of(client.configGet("dir").get("dir")).toRealPath();
        if (!directory.startsWith(workspace) || directory.equals(workspace) || !directory.equals(actual)) {
            throw new IllegalStateException("QQ SMTP Redis directory not verified");
        }
        return directory;
    }

    private static boolean overlaps(Path a, Path b) {
        return a.startsWith(b) || b.startsWith(a);
    }

    @Override
    public void close() {
        verified = false;
        try {
            if (lock != null) lock.close();
        } catch (IOException ignored) {
            // Closing the channel below also releases its lock.
        } finally {
            if (stateChannel != null) {
                try {
                    stateChannel.close();
                } catch (IOException failed) {
                    throw new IllegalStateException("QQ SMTP deployment lock did not close");
                }
            }
        }
    }

    private static int isolatedPort(int port) {
        if (port < 1 || port > 65535 || port == 19092 || port == 6379) {
            throw new IllegalArgumentException("QQ SMTP requires independent loopback ports");
        }
        return port;
    }
}
