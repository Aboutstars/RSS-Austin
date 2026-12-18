package com.rssaustin.push.cron.service;

import java.util.List;

/** The Admin is the sole schedule source. Creation is paused; starting is explicit. */
public interface JobAdminService {
    int create(long templateId, String description, String cron);
    void update(int jobId, long templateId, String description, String cron);
    void start(int jobId);
    void stop(int jobId);
    void trigger(int jobId);
    void remove(int jobId);
    JobSnapshot get(int jobId);
    List<JobSnapshot> list();
}
