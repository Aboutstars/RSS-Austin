package com.rssaustin.send.publish;

import com.rssaustin.common.model.PushMessage;
import java.util.concurrent.CompletionStage;

public interface MessagePublisher {
    CompletionStage<PublishResult> publish(PushMessage message);
}
