package com.rssaustin.push.mail;

import com.rssaustin.common.enums.ChannelType;
import com.rssaustin.common.model.PushMessage;

public interface ChannelStrategy {
    ChannelType channel();
    void send(PushMessage message);

    default java.util.Optional<MailTransport.Result> sendObserved(PushMessage message) {
        send(message);
        return java.util.Optional.empty();
    }
}
