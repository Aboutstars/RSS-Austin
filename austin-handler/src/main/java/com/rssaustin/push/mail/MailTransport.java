package com.rssaustin.push.mail;

public interface MailTransport {
    record Mail(String messageId, String receiver, String subject, String body) {
        @Override public String toString() { return "Mail[redacted]"; }
    }

    enum Result {
        MOCK_ACCEPTED, FAILED, UNKNOWN, SMTP_ACCEPTED;

        public boolean accepted() {
            return this == MOCK_ACCEPTED || this == SMTP_ACCEPTED;
        }
    }

    final class DeliveryException extends RuntimeException {
        private final Result result;

        DeliveryException(Result result) {
            super(result.name());
            this.result = result;
        }

        public Result result() { return result; }
    }

    Result send(Mail mail);
}
