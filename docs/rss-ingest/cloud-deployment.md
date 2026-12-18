# 云服务器 RSS 部署与验收

参考 `application-local.yml.example` 配置数据库和 XXL-JOB。
实际配置保存在 `local/application-local.yml`，启动应用时通过
`--spring.config.additional-location=file:./local/application-local.yml`
加载。密码和令牌通过部署环境提供。

在现有配置的 `rss.ingest` 下启用采集并添加订阅源：

```yaml
rss:
  ingest:
    enabled: true
    sources:
      - id: ruanyifeng-weekly
        url: https://www.ruanyifeng.com/blog/atom.xml
```

重启应用后，在 XXL-JOB 的 `rss-austin` 执行器组新建 BEAN 任务：
JobHandler 填 `rssFeedIngest`，调度类型选 NONE，参数留空。
手动执行一次，再到管理台「RSS 采集」查看结果。
管理台的「刷新视图」只读取状态，不触发抓取。

2026-12-18 云端验收：采集成功，新增 3 篇、重复 0 篇，
第 422、423、424 期均可在管理台查看。
本次尚未验证 Mock 邮件投递和重复 GUID 不重复投递。
