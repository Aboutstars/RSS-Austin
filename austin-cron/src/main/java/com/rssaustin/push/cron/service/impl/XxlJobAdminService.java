package com.rssaustin.push.cron.service.impl;

import com.fasterxml.jackson.databind.JsonNode;
import com.rssaustin.push.cron.job.TemplateJobHandler;
import com.rssaustin.push.cron.service.*;
import java.util.*;
import org.springframework.stereotype.Service;

@Service
public final class XxlJobAdminService implements JobAdminService {
    private static final int PAGE_SIZE = 100;
    private final AdminConsoleClient admin;

    public XxlJobAdminService(AdminConsoleClient admin) { this.admin = admin; }

    @Override public int create(long templateId, String description, String cron) {
        var fields = definition(templateId, description, cron);
        var result = command("add", fields).path("content").asInt();
        if (result < 1) throw new JobAdminException("Admin 已响应但未返回任务 ID，请到调度中心核对后再操作");
        return result;
    }

    @Override public void update(int jobId, long templateId, String description, String cron) {
        var existing = owned(jobId);
        if (!Long.toString(templateId).equals(existing.path("executorParam").asText()))
            throw new JobAdminException("调度中心的任务参数与模板 ID 不符，未覆盖");
        var fields = definition(templateId, description, cron);
        fields.put("id", String.valueOf(jobId));
        // Preserve operational tuning performed in the Admin instead of overwriting it with defaults.
        for (var key : List.of("author", "alarmEmail", "misfireStrategy", "executorRouteStrategy",
                "executorBlockStrategy", "executorTimeout", "childJobId")) {
            if (existing.hasNonNull(key)) fields.put(key, existing.get(key).asText());
        }
        command("update", fields);
    }

    @Override public void start(int jobId) { action("start", jobId); }
    @Override public void stop(int jobId) { action("stop", jobId); }
    @Override public void remove(int jobId) { action("remove", jobId); }

    @Override public void trigger(int jobId) {
        var job = owned(jobId);
        // 2.4.1 MANUAL triggers replace a missing argument with "", not the persisted executorParam.
        command("trigger", Map.of("id", String.valueOf(jobId), "executorParam", job.path("executorParam").asText()));
    }

    @Override public JobSnapshot get(int jobId) { return snapshot(owned(jobId)); }
    @Override public List<JobSnapshot> list() { return jobs(true).stream().map(XxlJobAdminService::snapshot).toList(); }

    private void action(String operation, int jobId) {
        owned(jobId);
        command(operation, Map.of("id", String.valueOf(jobId)));
    }

    private JsonNode owned(int jobId) {
        return jobs(false).stream().filter(j -> j.path("id").asInt() == jobId).findFirst()
                .orElseThrow(() -> new JobAdminException("所选执行器组内不存在此模板任务"));
    }

    private List<JsonNode> jobs(boolean includeMalformedParams) {
        int group = admin.groupId();
        List<JsonNode> rows = new ArrayList<>();
        for (int offset = 0; ; offset += PAGE_SIZE) {
            var page = admin.post("jobinfo/pageList", Map.of("jobGroup", String.valueOf(group), "triggerStatus", "-1",
                    "executorHandler", TemplateJobHandler.DISPATCH, "start", Integer.toString(offset),
                    "length", Integer.toString(PAGE_SIZE)));
            if (!page.path("data").isArray() || !page.path("recordsFiltered").canConvertToInt())
                throw new JobAdminException("无法读取调度中心任务列表，请检查版本和权限");
            for (var row : page.path("data")) {
                if (row.path("jobGroup").asInt() == group && "BEAN".equals(row.path("glueType").asText())
                        && TemplateJobHandler.DISPATCH.equals(row.path("executorHandler").asText())
                        && (includeMalformedParams || row.path("executorParam").asText().matches("[1-9][0-9]{0,18}"))) rows.add(row);
            }
            if (offset + PAGE_SIZE >= page.path("recordsFiltered").intValue() || page.path("data").isEmpty()) return rows;
        }
    }

    private static JobSnapshot snapshot(JsonNode j) {
        return new JobSnapshot(j.path("id").asInt(), j.path("jobDesc").asText(),
                "NONE".equals(j.path("scheduleType").asText()) ? "0" : j.path("scheduleConf").asText(),
                j.path("triggerStatus").asInt() == 1, j.path("triggerNextTime").asLong(),j.path("executorParam").asText());
    }

    private Map<String,String> definition(long templateId, String description, String cron) {
        if (templateId < 1 || description == null || description.isBlank() || description.length() > 255
                || cron == null || cron.isBlank() || cron.length() > 128) throw new IllegalArgumentException("模板 ID、任务名称或 cron 表达式无效");
        Map<String,String> fields = new LinkedHashMap<>();
        fields.put("jobGroup", String.valueOf(admin.groupId()));
        fields.put("jobDesc", description.trim());
        fields.put("author", "RSS-Austin");
        fields.put("scheduleType", "0".equals(cron.trim()) ? "NONE" : "CRON");
        fields.put("scheduleConf", "0".equals(cron.trim()) ? "" : cron.trim());
        fields.put("glueType", "BEAN");
        fields.put("executorHandler", TemplateJobHandler.DISPATCH);
        fields.put("executorParam", String.valueOf(templateId));
        fields.put("executorRouteStrategy", "FIRST");
        fields.put("misfireStrategy", "DO_NOTHING");
        fields.put("executorBlockStrategy", "SERIAL_EXECUTION");
        fields.put("executorTimeout", "0");
        fields.put("executorFailRetryCount", "0");
        return fields;
    }

    private JsonNode command(String operation, Map<String,String> fields) {
        var response = admin.post("jobinfo/" + operation, fields);
        if (response.path("code").asInt() != 200)
            throw new JobAdminException("XXL-JOB Admin 拒绝操作 [" + operation + "]，请核对 cron、任务状态及账号权限");
        return response;
    }
}
