package com.rssaustin.push.rssdelivery;

/** Server-managed credentials are deliberately absent from subscription requests. */
public record SubscriptionForm(String name, String sourceId, String keyword, String mode,
                               String channel, String receiver, Boolean quiet, Boolean enabled) {}
