package com.rssaustin.push.cron.job;

import com.rssaustin.push.cron.service.FeedRefresh;
import com.xxl.job.core.context.XxlJobHelper;
import com.xxl.job.core.handler.annotation.XxlJob;
import org.springframework.stereotype.Component;

@Component
public final class FeedIngestJob {
    private final FeedRefresh refresh;
    public FeedIngestJob(FeedRefresh refresh) { this.refresh = refresh; }

    @XxlJob("rssFeedIngest")
    public void ingest() {
        var run = refresh.refresh();
        XxlJobHelper.log(run.summary());
        if (run.failed()) throw new IllegalStateException(run.summary());
    }
}
