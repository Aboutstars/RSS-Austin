package com.rssaustin.push.rule;

import redis.clients.jedis.Jedis;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.SecureRandom;
import java.util.*;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.*;

public final class TemporaryRedis implements AutoCloseable {
    private static final String HOST = "127.0.0.1";
    private final Set<String> keys = new LinkedHashSet<>();
    private final Path dir;
    private final Path executable;
    private final int port;
    private final String secret;
    private final boolean persistent;
    private Process server;
    private String runId;
    private volatile boolean trusted;
    private Thread reader;
    private String phase = "STDIN";
    private String category = "UNRECOGNIZED";
    Jedis observer;

    public TemporaryRedis() throws IOException { this(Path.of("D:/redis/redis-server.exe")); }

    public TemporaryRedis(Path executable) throws IOException {
        this(executable, false);
    }

    public TemporaryRedis(Path executable, boolean persistent) throws IOException {
        this.executable = executable.toRealPath();
        this.persistent = persistent;
        dir = Files.createDirectories(Path.of("target/ch10")).toRealPath().resolve(UUID.randomUUID().toString());
        Files.createDirectory(dir);
        try (var reserve = new ServerSocket(0, 1, InetAddress.getByName(HOST))) {
            port = reserve.getLocalPort();
        }
        assertNotEquals(6379, port);
        byte[] random = new byte[32];
        new SecureRandom().nextBytes(random);
        secret = HexFormat.of().formatHex(random);
    }

    private void drain() {
        byte[] bytes = new byte[2048];
        String tail = "";
        int remaining = 65536;
        try (var stream = server.getInputStream()) {
            for (int n; (n = stream.read(bytes)) != -1;) {
                if (remaining == 0) continue;
                int size = Math.min(n, remaining);
                remaining -= size;
                String chunk = tail + new String(bytes, 0, size, StandardCharsets.US_ASCII).toLowerCase(Locale.ROOT);
                tail = chunk.substring(Math.max(0, chunk.length() - 128));
                if (chunk.contains("can't open config") || chunk.contains("cannot open config")
                        || chunk.contains("could not open config") || chunk.contains("failed to open config")) {
                    category = "CONFIG_OPEN";
                } else if (chunk.contains("permission denied") || chunk.contains("access is denied")
                        || chunk.contains("can't chdir") || chunk.contains("can't change dir")) {
                    category = "DIRECTORY_PERMISSION";
                } else if (chunk.contains("address already in use") || chunk.contains("bind:")
                        || chunk.contains("creating server tcp listening socket")) {
                    category = "PORT_BIND";
                } else if (chunk.contains("config file error") || chunk.contains("bad directive")
                        || chunk.contains("wrong number of arguments") || chunk.contains("invalid argument")) {
                    category = "CONFIG_PARSE";
                } else if (category.equals("UNRECOGNIZED") && (chunk.contains("exception")
                        || chunk.contains("assertion failed") || chunk.contains("runtime error"))) {
                    category = "RUNTIME";
                }
            }
        } catch (IOException ignored) {
            // A terminated child may close its pipe. Never log the stream or exception.
        }
    }

    public String address() { return HOST+":"+port; }
    public Path directory() { return dir; }
    public String runId() { return runId; }
    public Process process() { return server; }
    public String fixtureCredential() { return secret; }

    public void start() throws Exception {
        server = new ProcessBuilder(executable.toString(), "--port", "0", "--include", "-").directory(dir.toFile())
                .redirectErrorStream(true).start();
        reader = new Thread(this::drain, "redis-output-drain");
        reader.setDaemon(true);
        reader.start();
        System.out.printf("CH10 dir=%s pid=%d address=%s:%d%n", dir, server.pid(), HOST, port);
        try (var input = server.getOutputStream()) {
            String persistence = persistent ? "appendonly yes\nappendfsync always\nmaxmemory-policy noeviction\n"
                    : "appendonly no\n";
            input.write(("bind " + HOST + "\nport " + port + "\ndir .\nsave \"\"\n" + persistence
                    + "requirepass " + secret + "\n").getBytes(StandardCharsets.US_ASCII));
        } catch (IOException ignored) {
            throw new AssertionError("Redis stdin failure");
        }
        phase = "LISTEN";
        long deadline = System.nanoTime() + SECONDS.toNanos(15);
        while (!ownsPort()) {
            assertTrue(server.isAlive(), "Redis exited before binding stdin configuration");
            assertTrue(System.nanoTime() < deadline, "No verified loopback listener");
            Thread.sleep(100);
        }
        phase = "IDENTITY";
        observer = connect();
        assertEquals("", observer.configGet("save").get("save"));
        assertEquals(persistent ? "yes" : "no", observer.configGet("appendonly").get("appendonly"));
        assertEquals(0, observer.dbSize());
        trusted = true;
        phase = "READY";
        System.out.printf("CH10 verified 5.0.14 run=%s persistence=%s initial=0%n", runId, persistent ? "aof" : "off");
    }

    private boolean ownsPort() throws Exception {
        var query = new ProcessBuilder("netstat.exe", "-ano", "-p", "tcp").start();
        boolean found = false;
        try (var reader = query.inputReader()) {
            for (String line; (line = reader.readLine()) != null;) {
                var fields = line.trim().split("\\s+");
                if (fields.length != 5 || !fields[0].equals("TCP") || !fields[2].endsWith(":0")) continue;
                boolean ours = fields[4].equals(Long.toString(server.pid()));
                if (ours || fields[1].endsWith(":" + port)) {
                    assertEquals(HOST + ":" + port, fields[1]);
                    assertTrue(ours, "Listener owned by another process");
                    found = true;
                }
            }
            assertTrue(query.waitFor(5, SECONDS));
            assertEquals(0, query.exitValue());
            return found;
        } finally {
            if (query.isAlive()) query.destroyForcibly();
        }
    }

    static String field(String info, String name) {
        return info.lines().filter(s -> s.startsWith(name + ":")).findFirst().orElseThrow()
                .substring(name.length() + 1);
    }

    private void identity(Jedis client) throws IOException {
        assertTrue(server.isAlive());
        String info = client.info("server");
        assertEquals("5.0.14", field(info, "redis_version"));
        assertEquals(Long.toString(server.pid()), field(info, "process_id"));
        assertEquals(Integer.toString(port), field(info, "tcp_port"));
        assertEquals(dir, Path.of(client.configGet("dir").get("dir")).toRealPath());
        String actual = field(info, "run_id");
        assertFalse(actual.isBlank());
        if (runId == null) runId = actual;
        assertEquals(runId, actual);
    }

    public Jedis connect() {
        var client = new Jedis(HOST, port, 3000);
        try {
            assertTrue(server.isAlive() && ownsPort());
            assertEquals("OK", client.auth(secret));
            identity(client);
            return client;
        } catch (Throwable error) {
            trusted = false;
            client.close();
            throw new AssertionError("Redis identity check failed at " + error.getStackTrace()[0]);
        }
    }

    /** Benchmark only: the OS ownership probe is outside the measured interval. */
    public java.util.function.Supplier<Jedis> benchmarkConnections(Set<String> keys) throws Exception {
        try {
            assertTrue(trusted && ownsPort());
            identity(observer);
            assertTrue(Collections.disjoint(this.keys,keys),"Duplicate declared benchmark key");
            assertEquals(0,observer.exists(keys.toArray(String[]::new)));
            this.keys.addAll(keys);
        } catch (Exception | AssertionError error) {
            trusted=false;
            throw new AssertionError("Benchmark Redis ownership or key registration failed");
        }
        return this::authenticatedConnection;
    }

    private Jedis authenticatedConnection() {
        var client=new Jedis(HOST,port,3000);
        try {
            assertTrue(server.isAlive());
            assertEquals("OK",client.auth(secret));
            identity(client);
            return client;
        } catch (Exception | AssertionError error) {
            trusted=false;
            client.close();
            throw new IllegalStateException("Benchmark Redis identity not verified");
        }
    }

    public void register(String key) throws Exception {
        try {
            assertTrue(trusted && ownsPort());
            identity(observer);
        } catch (Exception | AssertionError failure) {
            trusted = false;
            throw new AssertionError("Redis registration identity failure");
        }
        assertFalse(keys.contains(key));
        assertFalse(observer.exists(key));
        keys.add(key);
    }

    @Override public void close() throws Exception {
        if (server == null) return;
        try {
            if (trusted && ownsPort()) {
                identity(observer);
                long before = observer.dbSize();
                for (var key : keys) {
                    observer.del(key);
                    assertFalse(observer.exists(key));
                }
                System.out.printf("CH10 cleanup registered=%d before=%d after=%d%n", keys.size(), before, observer.dbSize());
                assertEquals(0, observer.dbSize());
            }
        } finally {
            try {
                if (observer != null) observer.close();
            } finally {
                if (server.isAlive()) server.destroy();
                if (!server.waitFor(5, SECONDS)) server.destroyForcibly();
                assertTrue(server.waitFor(5, SECONDS));
                reader.join(3000);
                if (reader.isAlive()) {
                    server.getInputStream().close();
                    reader.interrupt();
                    reader.join(1000);
                }
                assertFalse(reader.isAlive());
                if (!trusted) System.out.printf("CH10 phase=%s category=%s exit=%d%n",
                        phase, category, server.exitValue());
                assertFalse(ownsPort());
                if (persistent && trusted) Files.deleteIfExists(dir.resolve("appendonly.aof"));
                System.out.printf("CH10 stopped pid=%d released=%d%n", server.pid(), port);
            }
        }
    }
}
