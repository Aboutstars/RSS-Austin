package com.rssaustin.push.cron.service;
/** Scheduling bridge only: Admin is the authoritative scheduler. */
public interface RssDistributionTasks {
    String dispatch();
    String closeDaily(String inclusiveDate);
}
