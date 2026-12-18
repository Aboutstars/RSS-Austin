package com.rssaustin.push.management.dto;
import java.util.List;
import java.util.Map;
public final class ManagementOutput {
    private ManagementOutput() {}
    public record Delivery(String messageId,String status,String detail) {}
    public record Audience(int rows,String filename) {}
    public record TraceRow(String messageId,long templateId,String channel,String receiver,String stage,long at) {}
    public record ObservedRow(String messageId,long templateId,String channel,String receiver,String stage,long at,String channelEvidence) {}
    public record TraceResult(Long templateId,String date,Map<String,Long> counts,Map<String,Long> channelCounts,List<ObservedRow> rows) {}
}
