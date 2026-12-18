package com.rssaustin.push.management.dto;

import java.util.List;
import java.util.Map;

public final class ManagementInput {
    private ManagementInput() {}
    public record AccountForm(String name,String channel,String configRef) {}
    public record TemplateForm(String name,String owner,String receiverType,String category,String shield,
                               String mode,String channel,Long accountId,String subject,String body,String cron) {}
    public record TestForm(String receiver,Map<String,String> variables) {}
    public record Batch(List<Long> ids) {}
}
