package com.rssaustin.push.mail;

import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.model.PushMessage;
import java.util.Objects;

public final class EmailStrategy implements ChannelStrategy {
    private final MailTransport transport;

    public EmailStrategy(MailTransport transport) {
        this.transport = Objects.requireNonNull(transport);
    }

    @Override public ChannelType channel() { return ChannelType.EMAIL; }

    @Override public void send(PushMessage message) {
        sendObserved(message);
    }

    @Override public java.util.Optional<MailTransport.Result> sendObserved(PushMessage message) {
        var mail = new MailTransport.Mail(message.messageId(), message.receiver(), message.subject(), message.body());
        var result = Objects.requireNonNull(transport.send(mail));
        if (!result.accepted()) {
            throw new MailTransport.DeliveryException(result);
        }
        return java.util.Optional.of(result);
    }
}
