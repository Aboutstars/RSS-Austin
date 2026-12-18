package com.rssaustin.push.rssdelivery;
public record RssSubscription(long id,String name,String sourceId,String keyword,String mode,String channel,
                              String receiver,boolean quiet,boolean enabled) {}
