package com.rssaustin.push.cron.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** The registry token and the Admin console password are distinct, server-side credentials. */
@ConfigurationProperties("xxl.job")
public record XxlJobProperties(boolean enabled, String accessToken, Admin admin, Executor executor) {
    public record Admin(String addresses, String username, String password, int groupId) {
        @Override public String toString() { return "Admin[groupId=" + groupId + "]"; }
    }
    public record Executor(String appname, String address, String ip, int port, String logpath, int logretentiondays) {}
    @Override public String toString() { return "XxlJobProperties[enabled=" + enabled + "]"; }
}
