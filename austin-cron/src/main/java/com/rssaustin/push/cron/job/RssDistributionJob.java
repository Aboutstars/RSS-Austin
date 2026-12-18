package com.rssaustin.push.cron.job;
import com.rssaustin.push.cron.service.RssDistributionTasks;
import com.xxl.job.core.context.XxlJobHelper;
import com.xxl.job.core.handler.annotation.XxlJob;
import org.springframework.stereotype.Component;
@Component
public final class RssDistributionJob {
    private final RssDistributionTasks jobs;
    public RssDistributionJob(RssDistributionTasks jobs){this.jobs=jobs;}
    @XxlJob("rssDispatchOutbox") public void dispatch(){XxlJobHelper.log(jobs.dispatch());}
    @XxlJob("rssDailyDigest") public void daily(){XxlJobHelper.log(jobs.closeDaily(XxlJobHelper.getJobParam()));}
}
