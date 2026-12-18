package com.rssaustin.push.handler;

import com.rssaustin.common.model.PushMessage;

@FunctionalInterface
public interface MessageDispatcher {
    void dispatch(PushMessage message);
}
