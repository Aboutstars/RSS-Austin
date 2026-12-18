package com.rssaustin.push.mail;

import com.rssaustin.push.consumer.SmtpProtocolPeer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import javax.net.ssl.SSLSocketFactory;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;

public class QqSmtpTransportTests {
    private static final String RECIPIENT = "recipient@example.invalid";
    private static SmtpProtocolPeer.Tls tls;

    @BeforeAll static void testCertificate() throws Exception {
        tls = SmtpProtocolPeer.localTls(Files.createTempDirectory(Path.of("target"), "qq-smtp-cert-"));
    }

    public static QqSmtpTransport localTransport(SmtpProtocolPeer peer, SmtpProtocolPeer.Tls tls,
                                                 SmtpDispatchGate gate, Runnable verifyBusiness) {
        return transport(peer, (SSLSocketFactory) tls.client().getSocketFactory(), "localhost", gate,
                verifyBusiness, Duration.ofSeconds(12));
    }

    private static QqSmtpTransport transport(SmtpProtocolPeer peer, SSLSocketFactory tls, String host,
                                             SmtpDispatchGate gate, Runnable verify, Duration budget) {
        return new QqSmtpTransport("sender@example.invalid", "synthetic-test-only", gate, verify,
                host, peer.port(), tls, budget);
    }

    private static SmtpDispatchGate activeGate() {
        var gate = new SmtpDispatchGate(List.of(RECIPIENT));
        gate.open();
        return gate;
    }

    private static MailTransport.Mail message() {
        return new MailTransport.Mail("offline-example", RECIPIENT, "实时通知", "第一行\n第二行");
    }

    @Test void realProtocolDistinguishesFinalAcceptedRejectedAndMissing() throws Exception {
        for (var mode : List.of(SmtpProtocolPeer.Mode.ACCEPT, SmtpProtocolPeer.Mode.REJECT_FINAL,
                SmtpProtocolPeer.Mode.DROP_FINAL, SmtpProtocolPeer.Mode.DROP_AFTER_ACCEPT)) {
            try (var peer = new SmtpProtocolPeer(tls, mode);
                 var transport = localTransport(peer, tls, activeGate(), () -> {})) {
                var expected = switch (mode) {
                    case ACCEPT, DROP_AFTER_ACCEPT -> MailTransport.Result.SMTP_ACCEPTED;
                    case REJECT_FINAL -> MailTransport.Result.FAILED;
                    default -> MailTransport.Result.UNKNOWN;
                };
                assertEquals(expected, transport.send(message()), mode.name());
                peer.awaitExit();
                assertEquals(1, peer.sessions.get());
                assertEquals(1, peer.authenticated.get());
                assertEquals(1, peer.senders.get());
                assertEquals(1, peer.recipients.get());
                assertEquals(1, peer.completeData.get());
                var decoded = peer.message.get();
                assertEquals("sender@example.invalid", decoded.getFrom()[0].toString());
                assertEquals(RECIPIENT, decoded.getAllRecipients()[0].toString());
                assertEquals("实时通知", decoded.getSubject());
                assertTrue(decoded.getContent().toString().replace("\r\n", "\n").startsWith("第一行\n第二行"));
            }
        }
    }

    @Test void invalidHeaderAndClosedGateDoNotConnect() throws Exception {
        var gate = activeGate();
        try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
             var transport = localTransport(peer, tls, gate, () -> {})) {
            assertEquals(MailTransport.Result.FAILED,
                    transport.send(new MailTransport.Mail("id", RECIPIENT, "bad\r\nheader", "body")));
            assertEquals(MailTransport.Result.FAILED,
                    transport.send(new MailTransport.Mail("id", RECIPIENT + "\r\n", "subject", "body")));
            gate.close();
            assertEquals(MailTransport.Result.FAILED, transport.send(message()));
            assertEquals(0, peer.sessions.get());
        }
    }

    @Test void untrustedCertificateOrWrongHostCannotReachAuth() throws Exception {
        for (String host : List.of("localhost", "127.0.0.1")) {
            var trust = host.equals("localhost")
                    ? (SSLSocketFactory) SSLSocketFactory.getDefault() : tls.client().getSocketFactory();
            try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
                 var transport = transport(peer, trust, host, activeGate(), () -> {}, Duration.ofSeconds(5))) {
                assertEquals(MailTransport.Result.FAILED, transport.send(message()));
                peer.awaitExit();
                assertEquals(0, peer.authenticated.get());
                assertEquals(0, peer.completeData.get());
            }
        }
    }

    @Test void deadlineClosesSocketAfterCompleteDataWithNoReply() throws Exception {
        try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.NO_FINAL);
             var transport = transport(peer, tls.client().getSocketFactory(), "localhost", activeGate(), () -> {},
                     Duration.ofMillis(1600))) {
            assertEquals(MailTransport.Result.UNKNOWN, transport.send(message()));
            peer.awaitExit();
            assertEquals(1, peer.completeData.get());
            assertEquals(0, peer.accepted.get());
            assertEquals(1, peer.sessions.get());
        }
    }

    @Test void realTwelveSecondBudgetCapsIndividuallySuccessfulSlowSteps() throws Exception {
        try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.SLOW_STEPS);
             var transport = localTransport(peer, tls, activeGate(), () -> {})) {
            long start = System.nanoTime();
            assertEquals(MailTransport.Result.UNKNOWN, transport.send(message()));
            long elapsed = System.nanoTime() - start;
            peer.awaitExit();
            assertEquals(1, peer.completeData.get());
            assertEquals(1, peer.sessions.get());
            assertTrue(elapsed >= Duration.ofMillis(11500).toNanos());
            assertTrue(elapsed < Duration.ofMillis(14000).toNanos());
        }
    }

    @Test void anExpiredAttemptCannotOpenConnectionAfterPreConnectWorkFinishes() throws Exception {
        var hold = new java.util.concurrent.CountDownLatch(1);
        var entered = new java.util.concurrent.CountDownLatch(1);
        try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
             var transport = transport(peer, tls.client().getSocketFactory(), "localhost", activeGate(), () -> {
                 entered.countDown();
                 try {
                     if (!hold.await(5, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("Not released");
                 } catch (InterruptedException failed) {
                     Thread.currentThread().interrupt();
                     throw new IllegalStateException(failed);
                 }
             }, Duration.ofSeconds(2))) {
            var worker = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var result = worker.submit(() -> transport.send(message()));
                assertTrue(entered.await(4, java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(MailTransport.Result.FAILED, result.get(4, java.util.concurrent.TimeUnit.SECONDS));
                hold.countDown();
                assertEquals(0, peer.sessions.get());
            } finally {
                hold.countDown();
                worker.shutdownNow();
                assertTrue(worker.awaitTermination(2, java.util.concurrent.TimeUnit.SECONDS));
            }
        }
    }

    @Test void blockedIdentityCheckCannotHoldDeliveryWorkerPastItsBudget() throws Exception {
        var blocked = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var checkExited = new java.util.concurrent.CountDownLatch(1);
        try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
             var transport = transport(peer, tls.client().getSocketFactory(), "localhost", activeGate(), () -> {
                 blocked.countDown();
                 try {
                     for (;;) {
                         try {
                             if (release.await(5, java.util.concurrent.TimeUnit.SECONDS)) return;
                             throw new AssertionError("Identity fixture was not released");
                         } catch (InterruptedException ignored) {
                             // Model an identity check which does not respond to cancellation.
                         }
                     }
                 } finally {
                     checkExited.countDown();
                 }
             }, Duration.ofSeconds(2))) {
            var delivery = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var result = delivery.submit(() -> transport.send(message()));
                assertTrue(blocked.await(4, java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(MailTransport.Result.FAILED, result.get(4, java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(1, checkExited.getCount(), "checker still blocked when delivery worker returned");
                assertEquals(0, peer.sessions.get());
            } finally {
                release.countDown();
                delivery.shutdownNow();
                assertTrue(delivery.awaitTermination(2, java.util.concurrent.TimeUnit.SECONDS));
                assertTrue(checkExited.await(2, java.util.concurrent.TimeUnit.SECONDS));
            }
            assertEquals(0, peer.sessions.get());
        }
    }

    @Test void closingAfterIdentityVerificationStartedPreventsAnyTcpConnection() throws Exception {
        var gate = activeGate();
        var beforeConnect = new java.util.concurrent.CountDownLatch(1);
        var release = new java.util.concurrent.CountDownLatch(1);
        var checks = new java.util.concurrent.atomic.AtomicInteger();
        try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
             var transport = localTransport(peer, tls, gate, () -> {
                 if (checks.incrementAndGet() != 2) return;
                 beforeConnect.countDown();
                 try {
                     if (!release.await(4, java.util.concurrent.TimeUnit.SECONDS)) throw new AssertionError("Not released");
                 } catch (InterruptedException failed) {
                     Thread.currentThread().interrupt();
                     throw new IllegalStateException(failed);
                 }
             })) {
            var worker = java.util.concurrent.Executors.newSingleThreadExecutor();
            try {
                var result = worker.submit(() -> transport.send(message()));
                assertTrue(beforeConnect.await(4, java.util.concurrent.TimeUnit.SECONDS));
                gate.close();
                release.countDown();
                assertEquals(MailTransport.Result.FAILED, result.get(3, java.util.concurrent.TimeUnit.SECONDS));
                assertEquals(0, peer.sessions.get());
            } finally {
                release.countDown();
                worker.shutdownNow();
                assertTrue(worker.awaitTermination(2, java.util.concurrent.TimeUnit.SECONDS));
            }
        }
    }

    @Test void observedFinal250SurvivesClientCleanupException() throws Exception {
        var thrown = new java.util.concurrent.atomic.AtomicBoolean();
        try (var peer = new SmtpProtocolPeer(tls, SmtpProtocolPeer.Mode.ACCEPT);
             var transport = new QqSmtpTransport("sender@example.invalid", "synthetic-test-only", activeGate(), () -> {},
                     "localhost", peer.port(), tls.client().getSocketFactory(), Duration.ofSeconds(12), smtp -> {
                         assertEquals(250, smtp.getLastReturnCode());
                         smtp.close();
                         thrown.set(true);
                         throw new jakarta.mail.MessagingException("Test client cleanup fault");
                     })) {
            assertEquals(MailTransport.Result.SMTP_ACCEPTED, transport.send(message()));
            peer.awaitExit();
            assertTrue(thrown.get());
            assertEquals(1, peer.accepted.get());
        }
    }
}
