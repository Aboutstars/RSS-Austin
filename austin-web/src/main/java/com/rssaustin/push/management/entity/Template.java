package com.rssaustin.push.management.entity;

public record Template(long id, String name, String owner, String receiverType, String category,
                       String shield, String mode, String channel, long accountId, String subject,
                       String body, String status, Integer xxlJobId) {}
