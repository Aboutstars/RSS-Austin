package com.rssaustin.push.cron.job;

import com.rssaustin.push.cron.service.TemplateDispatchService;
import com.xxl.job.core.context.XxlJobHelper;
import com.xxl.job.core.handler.annotation.XxlJob;
import org.springframework.stereotype.Component;

@Component
public class TemplateJobHandler {
    public static final String DISPATCH = "rssTemplateDispatch";
    private final TemplateDispatchService service;

    public TemplateJobHandler(TemplateDispatchService service) { this.service = service; }

    @XxlJob(DISPATCH)
    public void dispatch() {
        String param = XxlJobHelper.getJobParam();
        if (param == null || !param.matches("[1-9][0-9]{0,18}")) {
            throw new IllegalArgumentException("执行参数必须是正整数模板 ID");
        }
        String log = java.nio.file.Path.of(XxlJobHelper.getJobLogFileName()).getFileName().toString();
        if (!log.matches("[0-9]{1,19}\\.log")) throw new IllegalStateException("无法识别 XXL 执行日志 ID");
        service.dispatch(Long.parseLong(param), "xxl-" + XxlJobHelper.getJobId() + "-" + log.substring(0, log.length()-4));
    }

    @XxlJob("releaseDeferredMessages")
    public void releaseDeferred() { service.releaseDeferred(); }
}
