package com.rssaustin.push.mail;

import jakarta.mail.Address;
import jakarta.mail.MessagingException;
import jakarta.mail.Session;
import jakarta.mail.URLName;
import jakarta.mail.internet.InternetAddress;
import java.io.IOException;
import java.io.OutputStream;
import java.net.*;
import java.nio.channels.SelectionKey;
import java.nio.channels.Selector;
import java.nio.channels.SocketChannel;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.*;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import org.eclipse.angus.mail.smtp.SMTPMessage;
import org.eclipse.angus.mail.smtp.SMTPSendFailedException;
import org.eclipse.angus.mail.smtp.SMTPTransport;

/** The packaged factory has no configurable SMTP endpoint or trust override. */
public final class QqSmtpTransport implements MailTransport, AutoCloseable {
    private final String sender;
    private final String secret;
    private final String host;
    private final int port;
    private final SSLSocketFactory tls;
    private final SmtpDispatchGate gate;
    private final Runnable verifyBusiness;
    private final Cleanup cleanup;
    private final Duration budget;
    private final ExecutorService preflight = bounded("qq-smtp-preflight");
    private final ExecutorService protocols = bounded("qq-smtp-protocol");
    private final ScheduledThreadPoolExecutor deadlines = new ScheduledThreadPoolExecutor(1, daemon("qq-smtp-deadline"));

    static QqSmtpTransport forQq(String sender, String secret, SmtpDispatchGate gate, Runnable verifyBusiness) {
        if (!SmtpDispatchGate.canonicalAddress(sender).endsWith("@qq.com")) {
            throw new IllegalArgumentException("QQ SMTP requires a personal QQ sender");
        }
        return new QqSmtpTransport(sender, secret, gate, verifyBusiness, "smtp.qq.com", 465,
                (SSLSocketFactory) SSLSocketFactory.getDefault(), Duration.ofSeconds(12));
    }

    QqSmtpTransport(String sender, String secret, SmtpDispatchGate gate, Runnable verifyBusiness,
                    String host, int port, SSLSocketFactory tls, Duration budget) {
        this(sender, secret, gate, verifyBusiness, host, port, tls, budget, SMTPTransport::close);
    }

    @FunctionalInterface
    interface Cleanup {
        void close(SMTPTransport transport) throws MessagingException;
    }

    QqSmtpTransport(String sender, String secret, SmtpDispatchGate gate, Runnable verifyBusiness,
                    String host, int port, SSLSocketFactory tls, Duration budget, Cleanup cleanup) {
        this.sender = SmtpDispatchGate.canonicalAddress(sender);
        if (secret == null || secret.isBlank()) throw new IllegalArgumentException("SMTP credential required");
        this.secret = secret;
        this.gate = Objects.requireNonNull(gate);
        this.verifyBusiness = Objects.requireNonNull(verifyBusiness);
        this.host = host;
        this.port = port;
        this.tls = tls;
        this.budget = budget;
        this.cleanup = Objects.requireNonNull(cleanup);
        deadlines.setRemoveOnCancelPolicy(true);
        // Provider FINE/FINEST diagnostics can include envelope or wire contents.
        java.util.logging.Logger.getLogger("org.eclipse.angus.mail.smtp").setLevel(java.util.logging.Level.OFF);
        java.util.logging.Logger.getLogger("org.eclipse.angus.mail.smtp.protocol").setLevel(java.util.logging.Level.OFF);
    }

    @Override
    public Result send(Mail mail) {
        if (!gate.allows(mail.receiver()) || mail.subject().indexOf('\r') >= 0 || mail.subject().indexOf('\n') >= 0) {
            return Result.FAILED;
        }
        long until = System.nanoTime() + budget.toNanos();
        Exchange exchange = null;
        try (var channel = SocketChannel.open()) {
            var socket = channel.socket();
            var timeout = deadlines.schedule(() -> closeSocket(socket), remaining(until), TimeUnit.NANOSECONDS);
            try {
                var session = session();
                String receiver = SmtpDispatchGate.canonicalAddress(mail.receiver());
                var message = new SMTPMessage(session);
                var to = new InternetAddress(receiver, true);
                message.setEnvelopeFrom(sender);
                message.setFrom(new InternetAddress(sender, true));
                message.setRecipient(jakarta.mail.Message.RecipientType.TO, to);
                message.setSubject(mail.subject(), StandardCharsets.UTF_8.name());
                message.setText(mail.body(), StandardCharsets.UTF_8.name());
                message.saveChanges();

                // Verify before resolving and again before opening a connection after a slow resolution.
                checkOutbound(until);
                InetAddress ip = beforeDeadline(() -> InetAddress.getByName(host), until);
                checkOutbound(until);
                connect(channel, new InetSocketAddress(ip, port), until);
                socket.setSoTimeout(socketLimit(until, 4000));
                try (var secure = (SSLSocket) tls.createSocket(socket, host, port, true)) {
                    secure.setSoTimeout(socketLimit(until, 4000));
                    var parameters = secure.getSSLParameters();
                    parameters.setEndpointIdentificationAlgorithm("HTTPS");
                    secure.setSSLParameters(parameters);
                    secure.startHandshake();
                    checkOutbound(until);
                    exchange = new Exchange(session, socket);
                    awaitProtocol(exchange, secure, message, to, until);
                    return exchange.result();
                }
            } finally {
                timeout.cancel(false);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (IOException | MessagingException | ExecutionException | TimeoutException | RuntimeException failed) {
            // Do not let provider exceptions, server text, addresses or credentials reach business logs.
        }
        return exchange == null ? Result.FAILED : exchange.result();
    }

    private void connect(SocketChannel channel, InetSocketAddress endpoint, long until)
            throws IOException, TimeoutException, InterruptedException {
        long connectDeadline = System.nanoTime() + Math.min(remaining(until), TimeUnit.SECONDS.toNanos(3));
        channel.configureBlocking(false);
        try (var selector = Selector.open()) {
            if (!gate.beginConnection(channel, endpoint, connectDeadline)) {
                channel.register(selector, SelectionKey.OP_CONNECT);
                while (!channel.finishConnect()) {
                    if (Thread.currentThread().isInterrupted()) throw new InterruptedException();
                    selector.select(socketLimit(connectDeadline, 3000));
                    selector.selectedKeys().clear();
                }
            }
        }
        channel.configureBlocking(true);
    }

    private void checkOutbound(long until) throws InterruptedException, ExecutionException, TimeoutException {
        if (Thread.currentThread().isInterrupted() || !gate.ready()) {
            throw new IllegalStateException("QQ SMTP outbound stopped");
        }
        try {
            beforeDeadline(() -> {
                verifyBusiness.run();
                return Boolean.TRUE;
            }, until);
        } catch (ExecutionException failure) {
            gate.close();
            throw failure;
        }
        if (Thread.currentThread().isInterrupted() || !gate.ready()) {
            throw new IllegalStateException("QQ SMTP outbound stopped");
        }
    }

    private <T> T beforeDeadline(Callable<T> step, long until)
            throws InterruptedException, ExecutionException, TimeoutException {
        remaining(until);
        var future = preflight.submit(step);
        try {
            return future.get(remaining(until), TimeUnit.NANOSECONDS);
        } finally {
            if (!future.isDone()) future.cancel(true);
        }
    }

    private void awaitProtocol(Exchange exchange, SSLSocket socket, SMTPMessage message, InternetAddress to, long until)
            throws ExecutionException, TimeoutException {
        // After TCP/TLS, the transaction owns the connection. The listener's cancellation is not
        // DATA evidence; the socket deadline, not the listener's interrupt, ends this exchange.
        var work = protocols.submit(() -> {
            try {
                exchange.connect(socket);
                exchange.sendMessage(message, new Address[]{to});
            } finally {
                try {
                    cleanup.close(exchange);
                } catch (MessagingException ignored) {
                    // The DATA reply was captured before cleanup.
                }
            }
            return null;
        });
        boolean interrupted = false;
        try {
            for (;;) {
                try {
                    work.get(remaining(until), TimeUnit.NANOSECONDS);
                    return;
                } catch (InterruptedException stoppedWaiting) {
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) Thread.currentThread().interrupt();
        }
    }

    private Session session() {
        var props = new Properties();
        props.setProperty("mail.smtp.auth", "true");
        props.setProperty("mail.smtp.auth.mechanisms", "LOGIN PLAIN");
        props.setProperty("mail.smtp.sendpartial", "false");
        props.setProperty("mail.smtp.reportsuccess", "false");
        props.setProperty("mail.smtp.quitwait", "false");
        props.setProperty("mail.smtp.localhost", "[127.0.0.1]");
        props.setProperty("mail.debug", "false");
        return Session.getInstance(props);
    }

    private final class Exchange extends SMTPTransport {
        private final Socket socket;
        private volatile boolean dataStarted;
        private boolean connectedOnce;
        private volatile int finalCode = -1;

        Exchange(Session session, Socket socket) {
            super(session, new URLName("smtp", host, port, null, null, null));
            this.socket = socket;
        }

        @Override protected synchronized boolean protocolConnect(String unusedHost, int unusedPort,
                                                                 String unusedUser, String unusedPassword)
                throws MessagingException {
            if (connectedOnce) throw new MessagingException("SMTP connection already attempted");
            connectedOnce = true;
            boolean connected = super.protocolConnect(host, port, sender, secret);
            if (connected && !supportsExtension("AUTH")) {
                throw new MessagingException("SMTP authentication not offered");
            }
            return connected;
        }

        @Override protected OutputStream data() throws MessagingException {
            var stream = super.data();
            dataStarted = true;
            return new OutputStream() {
                @Override public void write(int value) throws IOException {
                    var expiry = limitWrite();
                    try { stream.write(value); }
                    finally { expiry.cancel(false); }
                }

                @Override public void write(byte[] bytes, int start, int length) throws IOException {
                    var expiry = limitWrite();
                    try { stream.write(bytes, start, length); }
                    finally { expiry.cancel(false); }
                }

                @Override public void flush() throws IOException {
                    var expiry = limitWrite();
                    try { stream.flush(); }
                    finally { expiry.cancel(false); }
                }
            };
        }

        @Override protected void sendCommand(String command) throws MessagingException {
            var expiry = limitWrite();
            try { super.sendCommand(command); }
            finally { expiry.cancel(false); }
        }

        @Override protected int simpleCommand(byte[] command) throws MessagingException {
            var expiry = limitWrite();
            try { return super.simpleCommand(command); }
            finally { expiry.cancel(false); }
        }

        private ScheduledFuture<?> limitWrite() {
            return deadlines.schedule(() -> closeSocket(socket), 4, TimeUnit.SECONDS);
        }

        @Override protected void finishData() throws IOException, MessagingException {
            var expiry = limitWrite();
            try {
                super.finishData();
                finalCode = getLastReturnCode();
            } catch (SMTPSendFailedException rejected) {
                finalCode = rejected.getReturnCode();
                throw rejected;
            } finally {
                expiry.cancel(false);
            }
        }

        Result result() {
            if (finalCode == 250) return Result.SMTP_ACCEPTED;
            if (finalCode >= 400 && finalCode < 600 || !dataStarted) return Result.FAILED;
            return Result.UNKNOWN;
        }
    }

    private static long remaining(long until) throws TimeoutException {
        long remaining = until - System.nanoTime();
        if (remaining <= 0) throw new TimeoutException("QQ SMTP transaction deadline");
        return remaining;
    }

    private static int socketLimit(long until, int limit) throws TimeoutException {
        return (int) Math.max(1L, Math.min(limit, TimeUnit.NANOSECONDS.toMillis(remaining(until))));
    }

    private static void closeSocket(Socket socket) {
        try {
            socket.close();
        } catch (IOException ignored) {
            // The owning invocation also closes the socket.
        }
    }

    private static ThreadFactory daemon(String name) {
        return runnable -> {
            var thread = new Thread(runnable, name);
            thread.setDaemon(true);
            return thread;
        };
    }

    private static ExecutorService bounded(String name) {
        return new ThreadPoolExecutor(0, 2, 10, TimeUnit.SECONDS, new SynchronousQueue<>(), daemon(name),
                new ThreadPoolExecutor.AbortPolicy());
    }

    @Override public void close() {
        preflight.shutdownNow();
        protocols.shutdownNow();
        deadlines.shutdownNow();
    }
}
