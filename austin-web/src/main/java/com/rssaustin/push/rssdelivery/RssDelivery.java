package com.rssaustin.push.rssdelivery;
public record RssDelivery(String messageId,long subscriptionId,String channel,String receiver,String mode,String state,
                          long dueMs,long createdMs,int attempts,int itemCount) {}
