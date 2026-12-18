package com.rssaustin.push.management.config;

import com.rssaustin.push.management.mapper.DeliveryMapper;
import org.mybatis.spring.annotation.MapperScan;
import org.springframework.context.annotation.Configuration;
@Configuration(proxyBeanMethods=false)
@MapperScan(basePackageClasses=DeliveryMapper.class)
public class ManagementConfiguration {}
