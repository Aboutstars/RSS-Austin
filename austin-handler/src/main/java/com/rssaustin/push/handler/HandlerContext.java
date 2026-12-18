package com.rssaustin.push.handler;

import com.rssaustin.common.model.PushMessage;

/** Read-only view of one invocation. The result is null until normal termination. */
public interface HandlerContext {
    PushMessage message();
    HandlerResult result();
}
