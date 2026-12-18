package com.rssaustin.push.cron.service;

/** Scheduler port; fetching and storage stay outside the handler. */
public interface FeedRefresh {
    record Outcome(String summary, boolean failed) {}
    Outcome refresh();
}
