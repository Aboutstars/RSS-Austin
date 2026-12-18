package com.rssaustin.send.web;

import com.rssaustin.common.enums.*;

public record SendRequest(String messageId, long templateId, String receiver, ChannelType channel,
                          MessageType messageType, String subject, String body) {}
