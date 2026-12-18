package com.rssaustin.push.cron.service;

public record JobSnapshot(int id, String description, String cron, boolean running, long nextTriggerTime, String executorParam) {
    public JobSnapshot(int id,String description,String cron,boolean running,long nextTriggerTime) {
        this(id,description,cron,running,nextTriggerTime,null);
    }
}
