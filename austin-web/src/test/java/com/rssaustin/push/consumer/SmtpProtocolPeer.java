package com.rssaustin.push.consumer;

import jakarta.mail.Session;
import jakarta.mail.internet.MimeMessage;
import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.security.KeyStore;
import java.util.Properties;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import javax.net.ssl.*;

/** Only local test TLS; wire data is never printed or persisted. */
public final class SmtpProtocolPeer implements AutoCloseable {
    public enum Mode { ACCEPT, REJECT_FINAL, DROP_FINAL, NO_FINAL, DROP_AFTER_ACCEPT, SLOW_STEPS, HOLD_FINAL }
    private final SSLServerSocket server;
    private final ExecutorService owner = Executors.newSingleThreadExecutor();
    private final CompletableFuture<Void> exited = new CompletableFuture<>();
    private final Mode mode;
    private final CountDownLatch finalReply = new CountDownLatch(1);
    private volatile SSLSocket connected;
    public final AtomicInteger sessions = new AtomicInteger();
    public final AtomicInteger authenticated = new AtomicInteger();
    public final AtomicInteger senders = new AtomicInteger();
    public final AtomicInteger recipients = new AtomicInteger();
    public final AtomicInteger completeData = new AtomicInteger();
    public final AtomicInteger accepted = new AtomicInteger();
    public final CompletableFuture<MimeMessage> message = new CompletableFuture<>();

    public record Tls(SSLContext server, SSLContext client) {}

    public SmtpProtocolPeer(Tls tls, Mode mode) throws IOException {
        this(tls, mode, 1);
    }

    SmtpProtocolPeer(Tls tls, Mode mode, int connections) throws IOException {
        this.mode = mode;
        server = (SSLServerSocket) tls.server().getServerSocketFactory()
                .createServerSocket(0, 1, InetAddress.getByAddress(new byte[]{127, 0, 0, 1}));
        owner.execute(() -> {
            try {
                for (int i = 0; i < connections; ++i) serveOne();
            } finally {
                exited.complete(null);
            }
        });
    }

    public int port() { return server.getLocalPort(); }

    private void serveOne() {
        try (var socket = (SSLSocket) server.accept()) {
            connected = socket;
            sessions.incrementAndGet();
            socket.setSoTimeout(16000);
            var reader = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.ISO_8859_1));
            var writer = socket.getOutputStream();
            delay();
            reply(writer, "220 loopback");
            String line;
            while ((line = reader.readLine()) != null) {
                if (line.startsWith("EHLO ")) {
                    delay();
                    reply(writer, "250-loopback\r\n250 AUTH PLAIN");
                } else if (line.startsWith("AUTH PLAIN")) {
                    if (line.equals("AUTH PLAIN")) {
                        reply(writer, "334 ");
                        if (reader.readLine() == null) return;
                    }
                    authenticated.incrementAndGet();
                    delay();
                    reply(writer, "235 authenticated");
                } else if (line.startsWith("MAIL FROM:")) {
                    senders.incrementAndGet();
                    delay();
                    reply(writer, "250 sender");
                } else if (line.startsWith("RCPT TO:")) {
                    recipients.incrementAndGet();
                    delay();
                    reply(writer, "250 recipient");
                } else if (line.equals("DATA")) {
                    reply(writer, "354 continue");
                    var bytes = new ByteArrayOutputStream();
                    while ((line = reader.readLine()) != null && !line.equals(".")) {
                        bytes.write(((line.startsWith("..") ? line.substring(1) : line) + "\r\n")
                                .getBytes(StandardCharsets.ISO_8859_1));
                    }
                    if (line == null) return;
                    message.complete(new MimeMessage(Session.getInstance(new Properties()),
                            new ByteArrayInputStream(bytes.toByteArray())));
                    completeData.incrementAndGet();
                    switch (mode) {
                        case ACCEPT, DROP_AFTER_ACCEPT -> {
                            reply(writer, "250 queued");
                            accepted.incrementAndGet();
                            if (mode == Mode.DROP_AFTER_ACCEPT) return;
                        }
                        case REJECT_FINAL -> reply(writer, "554 not accepted");
                        case HOLD_FINAL -> {
                            try {
                                if (!finalReply.await(12, TimeUnit.SECONDS)) return;
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                                return;
                            }
                            reply(writer, "250 queued after test release");
                            accepted.incrementAndGet();
                        }
                        case DROP_FINAL -> { return; }
                        case NO_FINAL, SLOW_STEPS -> {
                            while (reader.readLine() != null) {
                                // The owner expects the client deadline to close the connection.
                            }
                            return;
                        }
                    }
                } else if (line.equals("QUIT")) {
                    reply(writer, "221 done");
                    return;
                } else if (line.equals("RSET")) {
                    reply(writer, "250 reset");
                } else {
                    reply(writer, "500 unexpected command");
                }
            }
        } catch (IOException | jakarta.mail.MessagingException failure) {
            if (!message.isDone()) message.completeExceptionally(new IOException("Local SMTP session ended"));
        }
    }

    private static void reply(OutputStream stream, String value) throws IOException {
        stream.write((value + "\r\n").getBytes(StandardCharsets.US_ASCII));
        stream.flush();
    }

    private void delay() throws IOException {
        if (mode != Mode.SLOW_STEPS) return;
        try {
            Thread.sleep(1800);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IOException("Local SMTP peer interrupted");
        }
    }

    public void awaitExit() throws Exception {
        exited.get(17, TimeUnit.SECONDS);
    }

    public void releaseFinal() { finalReply.countDown(); }

    @Override public void close() throws Exception {
        finalReply.countDown();
        server.close();
        if (connected != null) connected.close();
        owner.shutdown();
        if (!owner.awaitTermination(5, TimeUnit.SECONDS)) throw new IOException("Local SMTP peer still running");
    }

    public static Tls localTls(Path directory) throws Exception {
        Files.createDirectories(directory);
        var store = directory.resolve("local-test.p12").toAbsolutePath();
        char[] fixturePassword = "loopback-test-only".toCharArray();
        var keytool = Path.of(System.getProperty("java.home"), "bin", System.getProperty("os.name").startsWith("Windows") ? "keytool.exe" : "keytool");
        var process = new ProcessBuilder(keytool.toString(), "-genkeypair", "-keyalg", "RSA", "-alias", "local-test",
                "-dname", "CN=localhost", "-ext", "SAN=dns:localhost", "-validity", "1", "-keystore", store.toString(),
                "-storetype", "PKCS12", "-storepass", new String(fixturePassword), "-noprompt")
                .redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD).start();
        if (!process.waitFor(20, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IOException("Local certificate creation timed out");
        }
        if (process.exitValue() != 0) throw new IOException("Local certificate creation failed");
        var keys = KeyStore.getInstance("PKCS12");
        try (var input = Files.newInputStream(store)) { keys.load(input, fixturePassword); }
        Files.delete(store);
        var keyManager = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keyManager.init(keys, fixturePassword);
        var trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("local-test", keys.getCertificate("local-test"));
        var trustManager = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        trustManager.init(trust);
        var server = SSLContext.getInstance("TLS");
        server.init(keyManager.getKeyManagers(), null, null);
        var client = SSLContext.getInstance("TLS");
        client.init(null, trustManager.getTrustManagers(), null);
        return new Tls(server, client);
    }
}
