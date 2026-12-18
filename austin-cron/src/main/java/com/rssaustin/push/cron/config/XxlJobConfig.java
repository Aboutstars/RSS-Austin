package com.rssaustin.push.cron.config;

import com.xxl.job.core.executor.impl.XxlJobSpringExecutor;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(XxlJobProperties.class)
public class XxlJobConfig {
    @Bean
    @ConditionalOnProperty(prefix = "xxl.job", name = "enabled", havingValue = "true")
    public XxlJobSpringExecutor xxlJobExecutor(XxlJobProperties props) {
        var executor = props.executor();
        if (props.admin() == null || !StringUtils.hasText(props.admin().addresses())
                || !StringUtils.hasText(props.accessToken()) || executor == null
                || !StringUtils.hasText(executor.appname()) || !StringUtils.hasText(executor.logpath())
                || executor.port() <= 0 || executor.port() > 65535 || executor.logretentiondays() < 3) {
            throw new IllegalArgumentException("XXL-JOB: 检查 Admin 地址、accessToken、执行器名称、端口、日志目录及保留天数（至少 3 天）");
        }
        XxlJobSpringExecutor bean = new XxlJobSpringExecutor();
        bean.setAdminAddresses(props.admin().addresses());
        bean.setAccessToken(props.accessToken());
        bean.setAppname(executor.appname());
        bean.setAddress(executor.address());
        bean.setIp(executor.ip());
        bean.setPort(executor.port());
        bean.setLogPath(executor.logpath());
        bean.setLogRetentionDays(executor.logretentiondays());
        return bean;
    }
}
