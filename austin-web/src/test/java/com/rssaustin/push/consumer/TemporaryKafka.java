package com.rssaustin.push.consumer;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.Uuid;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;

final class TemporaryKafka implements AutoCloseable {
    private final Path dir;
    private final Path libraries;
    private final String id = Uuid.randomUuid().toString();
    private final int port;
    private final int controller;
    private Process server;
    Admin admin;

    TemporaryKafka() throws Exception { this(Path.of("D:/kafka/kafka_2.13-4.3.2")); }

    TemporaryKafka(Path kafkaHome) throws Exception {
        libraries = kafkaHome.resolve("libs").toRealPath();
        Path root = Path.of("").toRealPath().resolve("target/ch07");
        for (Path path : List.of(root.getParent(), root)) {
            if (!Files.exists(path)) Files.createDirectory(path);
            assertEquals(path, path.toRealPath());
        }
        dir = Files.createDirectory(root.resolve(UUID.randomUUID().toString()));
        assertEquals(dir, dir.toRealPath());
        try (var first = reserve(); var second = reserve()) {
            port = first.getLocalPort();
            controller = second.getLocalPort();
        }
        assertFalse(Set.of(19092,19093).contains(port));
        assertFalse(Set.of(19092,19093).contains(controller));
    }

    private static ServerSocket reserve() throws IOException {
        return new ServerSocket(0,1,InetAddress.getByName("127.0.0.1"));
    }

    String address() { return "127.0.0.1:" + port; }
    String clusterId() { return id; }
    int controllerPort() { return controller; }
    Path directory() { return dir; }
    Process process() { return server; }

    private Process launch(String log, String... args) throws IOException {
        List<String> command = new ArrayList<>(List.of(System.getProperty("java.home") + "/bin/java.exe",
                "-Xms128m","-Xmx512m","-Djava.io.tmpdir=" + dir,"-Dkafka.logs.dir=" + dir,
                "-Dlog4j2.configurationFile=" + dir.resolve("logging.xml").toUri(),
                "-cp",libraries + File.separator + "*"));
        command.addAll(List.of(args));
        return new ProcessBuilder(command).directory(dir.toFile()).redirectErrorStream(true)
                .redirectOutput(dir.resolve(log).toFile()).start();
    }

    private static void stop(Process process) throws InterruptedException {
        if (process.isAlive()) process.destroy();
        if (!process.waitFor(10,TimeUnit.SECONDS)) {
            process.destroyForcibly();
            assertTrue(process.waitFor(5,TimeUnit.SECONDS));
        }
    }

    void start() throws Exception { start(1); }

    void start(int summaryPartitions) throws Exception {
        start(summaryPartitions,7);
    }

    void start(int summaryPartitions, int realtimePartitions) throws Exception {
        Files.writeString(dir.resolve("logging.xml"), """
                <Configuration><Appenders><Console name="stdout"><PatternLayout pattern="%d %p %m%n"/></Console></Appenders>
                <Loggers><Root level="info"><AppenderRef ref="stdout"/></Root></Loggers></Configuration>
                """);
        // Both Kafka processes run inside dir; keep filesystem paths out of the properties decoder.
        Files.writeString(dir.resolve("server.properties"), """
                process.roles=broker,controller
                node.id=1
                controller.quorum.bootstrap.servers=127.0.0.1:%1$d
                listeners=PLAINTEXT://%2$s,CONTROLLER://127.0.0.1:%1$d
                advertised.listeners=PLAINTEXT://%2$s
                controller.listener.names=CONTROLLER
                listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
                inter.broker.listener.name=PLAINTEXT
                log.dirs=data
                metadata.log.dir=meta
                offsets.topic.replication.factor=1
                offsets.topic.num.partitions=1
                group.initial.rebalance.delay.ms=0
                auto.create.topics.enable=false
                """.formatted(controller,address()));
        Process format = launch("format.log","kafka.tools.StorageTool","format","--standalone","-t",id,"-c","server.properties");
        try {
            assertTrue(format.waitFor(35,TimeUnit.SECONDS));
            assertEquals(0,format.exitValue(),dir.toString());
        } finally {
            stop(format);
        }
        for (String folder : List.of("data","meta")) {
            Properties props = new Properties();
            try (var input = Files.newInputStream(dir.resolve(folder + "/meta.properties"))) { props.load(input); }
            assertEquals(id,props.getProperty("cluster.id"));
        }
        server = launch("broker.log","kafka.Kafka","server.properties");
        System.out.printf("CH07 dir=%s format=0 id=%s pid=%d broker=%s controller=%d%n",
                dir,id,server.pid(),address(),controller);
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        while (true) {
            assertTrue(server.isAlive(),dir.toString());
            try (Socket socket = new Socket()) {
                socket.connect(new InetSocketAddress("127.0.0.1",port),500);
                break;
            } catch (IOException notReady) {
                if (System.nanoTime() >= deadline) throw notReady;
                server.waitFor(100,TimeUnit.MILLISECONDS);
            }
        }
        checkPorts(true);
        admin = Admin.create(Map.of("bootstrap.servers",address(),"default.api.timeout.ms",10000,"request.timeout.ms",8000));
        verifyIdentity();
        admin.createTopics(List.of(new NewTopic(GroupProbe.RT,realtimePartitions,(short)1),
                new NewTopic(GroupProbe.SUM,summaryPartitions,(short)1))).all().get(15,TimeUnit.SECONDS);
    }

    void createTraceTopic(int partitions) throws Exception {
        verifyIdentity();
        admin.createTopics(List.of(new NewTopic("rss.push.trace.v1",partitions,(short)1)))
                .all().get(15,TimeUnit.SECONDS);
    }

    static long remaining(long deadline, int seconds) {
        long left = deadline == Long.MAX_VALUE ? Long.MAX_VALUE : deadline - System.nanoTime();
        assertTrue(left > 0, "Observation deadline elapsed");
        return Math.min(left,TimeUnit.SECONDS.toNanos(seconds));
    }

    private void checkPorts(boolean live) throws Exception { checkPorts(live,Long.MAX_VALUE); }

    private void checkPorts(boolean live, long deadline) throws Exception {
        String script = live ? "$ports = @(Get-NetTCPConnection -State Listen -LocalPort "
                + port + "," + controller + " -ErrorAction Stop);" + "if ($ports.Count -ne 2 -or @($ports | Where-Object {$_.LocalAddress -ne '127.0.0.1' -or $_.OwningProcess -ne "
                + server.pid() + "}).Count) {exit 2}" : "$ports = @(Get-NetTCPConnection -State Listen -ErrorAction Stop | Where-Object {"
                + "$_.LocalPort -in " + port + "," + controller + "}); if ($ports.Count) {exit 3}";
        Process query = new ProcessBuilder("powershell.exe","-NoProfile","-NonInteractive","-Command",script)
                .directory(dir.toFile()).redirectErrorStream(true).redirectOutput(dir.resolve("ports.log").toFile()).start();
        try {
            assertTrue(query.waitFor(remaining(deadline,35),TimeUnit.NANOSECONDS));
            assertEquals(0,query.exitValue(),dir.toString());
        } finally {
            stop(query);
        }
    }

    void verifyIdentity() throws Exception { verifyIdentity(Long.MAX_VALUE); }

    void verifyIdentity(long deadline) throws Exception {
        try {
            checkIdentity(deadline);
        } catch (Exception | AssertionError failure) {
            try {
                close();
            } catch (Exception | AssertionError cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private void checkIdentity(long deadline) throws Exception {
        assertNotNull(server, "Cluster was shut down");
        assertTrue(server.isAlive());
        checkPorts(true,deadline);
        var cluster = admin.describeCluster();
        assertEquals(id,cluster.clusterId().get(remaining(deadline,12),TimeUnit.NANOSECONDS));
        var nodes = cluster.nodes().get(remaining(deadline,12),TimeUnit.NANOSECONDS);
        assertEquals(1,nodes.size());
        var node = nodes.iterator().next();
        assertEquals(address(),node.host()+":"+node.port());
        assertEquals(1,node.id());
    }

    @Override public void close() throws Exception {
        try {
            if (admin != null) admin.close(Duration.ofSeconds(5));
            admin = null;
        } finally {
            if (server != null) {
                stop(server);
                checkPorts(false);
                System.out.println("CH07 stopped pid=" + server.pid() + " ports released");
                server = null;
            }
        }
    }
}
