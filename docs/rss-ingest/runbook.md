# RSS 采集：配置、启动与验收

本功能读取由运维者配置的 HTTPS RSS 2.0 和 Atom 源。浏览器只查询状态和条目，不提交抓取地址。默认不开启，不会在应用启动时发起抓取。启用后，首次入库会与已启用订阅匹配；调度流程另见[订阅与投递](../rss-delivery/runbook.md)。

## 配置

1. 按根目录 README 配置 MySQL、XXL-JOB Admin 和执行器。数据库初始化由应用的 `schema.sql` 完成。
2. 在服务端额外配置文件中添加下列设置，把占位地址换成你有权访问的可信 HTTPS 源的最终地址。不要将授权、私有 URL 或真实凭据提交进仓库：

   ```yaml
   rss:
     ingest:
       enabled: true
       sources:
         - id: example-news
           url: https://example.test/feed.xml
   ```

   `id` 是持久化标识；更换来源时用新的 ID。加载方式同样适用于 Windows：把 `SPRING_CONFIG_ADDITIONAL_LOCATION` 设为配置文件的位置，例如 `optional:file:./local/application-local.yml`，再启动应用。
3. 在 XXL-JOB Admin 的 `rss-austin` 执行器组新建 BEAN 任务，JobHandler 填 `rssFeedIngest`。Cron 由 Admin 按业务需要配置，不在 Java 中硬编码。首次先执行一次，核对调度日志与页面，之后再启用日程。

## 验收

- 第一次成功采集：在「RSS 采集」选择来源，确认状态、最近成功时间及条目列表。通过同源 `GET /api/manage/rss/sources` 和 `GET /api/manage/rss/items?sourceId=example-news&limit=20` 复核。
- 再次触发相同内容：若上游支持条件请求，应见 304 对应状态；若返回同一批条目，应显示重复数，已收录条目不增加。区分同一源去重和跨源聚合；后者不是阶段 1 的功能。
- 一个源失败时，确认另一个源仍能采集；失败来源不把上一次成功收录的条目标为本次新增。
- 调度、抓取、写库三者分别查验。不把 Handler 返回、页面 200 或缓存旧条目单独视作抓取成功。

## 当前范围

- 条目身份优先用 RSS GUID/Atom ID，无 ID 才用链接。同一源可保留稳定的条目身份。没有可用身份的条目不入库。
- 来源并发限制依赖数据库租约；唯一键是条目去重的最终保障，不依赖 Redis 作为条目主存。
- 匹配关键词后，实时、静默和日报有独立持久化状态；详情见[从 RSS 到通知](../rss-delivery/runbook.md)。
- 不以这些功能宣称 50+ 源、吞吐、延迟或正式通道送达率；先测量再记录。

## 浏览器同源验收

在测试库执行过一次 RSS 采集后，从 `frontend/` 运行以下命令（Bash 示例，也可用 PowerShell 逐项设置环境变量）。测试读取真实 HTTP 响应，校验某一条已经入库的标题实际显示在页面；不替换接口响应：

```bash
npm ci
npm run browser:install
RSS_ACTUAL_ORIGIN=http://127.0.0.1:8080 \
RSS_LIVE_SOURCE=example-news \
RSS_LIVE_ITEM='已入库的测试文章标题' \
npx playwright test -c playwright.live.config.ts
```

同一命令还会在指定应用中创建与清理虚构账号和模板，因此**只对可丢弃的本机实例和测试业务库运行**。整个浏览器用例不调用发送、调度或渠道外发接口。无这两个 RSS 断言变量时，只验来源列表，不能算作验证了真实入库条目。
