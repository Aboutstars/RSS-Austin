# 本地完整演示：从抓取到 Mock 结果

只有渠道最后一步使用本地 Mock；浏览器、Spring、HTTPS、MySQL、Kafka、Redis、XXL-JOB 都可用真实进程。默认 `start.sh`/`start.ps1` 仍是轻量演示。全栈实例是**本机开发环境**，不是生产部署，也没有认证网关。

## 1. 一次启动

准备 JDK 17+（`java`、`keytool`）、Maven 3.9+、Node.js 22.12+（含 npm）、Docker Engine/Desktop 和 Compose V2。确保 Docker 有足够内存且端口空闲；不要让 compose 与已有 `-Xxl` 实例抢占相同端口。这里起独立 Compose 项目 `rss-austin-full`，不会删除已有业务卷。

1. 项目根复制 `.env.example` → `.env`（Windows：`Copy-Item .env.example .env`，Bash：`cp .env.example .env`）。把七个 `CHANGE_ME` 密钥替换为**互不相同**的随机值，每个至少 12 位，只用字母、数字、下划线、短横线。不要提交 .env。
2. 两种系统均运行 `node scripts/full-demo.mjs`。首次构建前端和 JAR，随后启动容器、建立 3 个 Kafka 主题、实查两个 Redis 实例的身份、启动一次性 TLS 测试源和主程序，需要下载依赖与镜像。
3. 打开应用 **http://127.0.0.1:8080**；调度后台 **http://127.0.0.1:18080/xxl-job-admin**，用户名 `admin`、密码取自你本机 .env 的 `XXL_ADMIN_PASSWORD`。应用自身没有账号登录，限定本机使用。`GET /api/manage/mock-runtime` 可查 Mock 工作线程；Kafka 受理不能代替渠道结果。
4. 严格使用 Mock 运行模式：脚本明确选取 `local-kafka,local-demo,local-trace`，拒绝启用真实外发。不需要供应商账号。固定本地 HTTPS 夹具 `local-qa` 用 JDK 新建临时证书，凭据不写进源码。浏览器仅管理虚构订阅、实例数据；没有可提交任意抓取地址的接口。

| 端口 | 用途 |
|---|---|
| 8080 / 18080 | 本机应用（前后端同源） / XXL-JOB Admin |
| 13306 | MySQL 8.4.5，业务库 `rss_austin`、Admin 库 `xxl_job`，应用账号默认 `rss_austin` |
| 29092 | Kafka 4.3.2 单机 KRaft；只对正在宿主机上运行的客户端通告回环地址 |
| 16379 / 16380 | 两个 Redis 7.4.2：业务与追踪分别认证，绝不指向个人开发库 |
| 18443 | `local-qa` HTTPS 订阅源，仅读合成测试文件 |
| 9999 | XXL 执行器回调端口，Admin 容器通过 `host.docker.internal` 访问宿主机。限制宿主防火墙仅允许回环及本机 Docker 网桥，切勿转发到局域网/公网 |

遇到超时先检查 Admin 勾选的执行器组、`host.docker.internal` 的解析和访问、宿主防火墙、组件健康状态；不要改为公开反代、通配 CORS 或禁用鉴权。Docker 发布映射均限定 127.0.0.1。重启 Redis 后需要重启应用以重新获取 run ID。完整启动器固定使用上表业务端口；只允许 .env 中自定义 MySQL 与 Admin 的发布端口。

## 2. 建规则，按顺序触发

先不要启动周期调度。打开「订阅规则」为源 `local-qa` 建 2 条实时规则：关键词均为 `Java`、启用、暂不开静默，邮件收件人分别用 `one@example.test`、`two@example.test`。可再建一个关键词 `unmatched` 的规则作为对照，和一条 `DAILY` 规则作为日报。已有条目不回填：必须在抓取前建立规则。

在 Admin 的 `rss-austin` 自动注册组新建 **BEAN** 任务。先只“执行一次”观察结果，再按业务频率配置和启用 cron；Java 不保存 cron。新建消息模板与 RSS 规则是两条独立路径；RSS 任务不要填模板 ID。

| 顺序与 Handler | 参数 | 验收 |
|---|---|---|
| 1. `rssFeedIngest` | 空 | 页面「RSS 采集」看到 `Java 发布周报（测试）`；两条实时规则各有一条 PENDING，不命中的规则无记录 |
| 2. `rssDispatchOutbox` | 空 | 将已到期的行送 Kafka。通过「订阅投递」复制原 messageId，在相同的邮件部署查消息追踪。最终渠道证据为 `MOCK_ACCEPTED`，不是实际送达 |
| 3. `rssDailyDigest` → `rssDispatchOutbox` | 日报默认关账截至昨日；本机测试可手动指定当日上海日期 `YYYY-MM-DD` | 有命中时生成摘要再投递；重复关同一天不产生第二份。生产勿提前关当日 |
| 4. 再跑 `rssFeedIngest` | 空 | 文件未变化时 304，原条目数、实时投递数不增长。可只改 `docs/full-demo/fixture.xml` 的标题保留 GUID，验证 ETag 变化但 DB 仍去重 |
| 原版 `rssTemplateDispatch` / `releaseDeferredMessages` | 前者管理台关联模板 ID，后者空 | 仅用于原消息模板、CSV 人群与延期任务，不是 RSS 拉取或摘要任务 |

启用静默的规则在上海时间 22:00 至次日 09:00 延后；非静默的规则不因其他订阅延期。查询、定向重试及 UNKNOWN 的人工核对见[投递手册](../rss-delivery/runbook.md)。不要因“结果不明”重发整批。演示源、浏览器夹具与真实互联网的成功率是三件不同的事。

## 3. 自己的来源、验证和退出

- 要改用公开源或自建受信 HTTPS 源，由**服务端运维者**建立 `local/rss-sources.json`：`[{"id":"my-news","url":"https://你的可信域名/实际订阅地址"}]`（替换占位符），用 `node scripts/full-demo.mjs --sources`；这会使用系统 JVM 信任库，不会启动本地夹具。不要把令牌、URL 密码或私有源写进仓库。
- 相同源码、相同 full-demo 构建配置且 JAR 已存在时可追加 `--skip-build`；修改源码、页面或部署配置后必须重新完整构建。
- 在 `frontend/` 下运行 `npm run browser:install`。打开第二个终端，仅对可丢弃的 full-demo 实例运行真实浏览器测试：
  - Bash：`RSS_ACTUAL_ORIGIN=http://127.0.0.1:8080 RSS_LIVE_SOURCE=local-qa RSS_LIVE_ITEM='Java 发布周报（测试）' npx playwright test -c playwright.live.config.ts`。
  - PowerShell：分别执行 `$env:RSS_ACTUAL_ORIGIN='http://127.0.0.1:8080'`、`$env:RSS_LIVE_SOURCE='local-qa'`、`$env:RSS_LIVE_ITEM='Java 发布周报（测试）'`，再执行 `npx playwright test -c playwright.live.config.ts`。
  - 可额外指定已有 `RSS_LIVE_DELIVERY_ID`（及 `RSS_LIVE_DELIVERY_SUBSCRIPTION`），断言页面上的具体投递行。用例会创建、修改、清理虚构的订阅/账号/模板。不要用真实收件人。
- 按 **Ctrl+C** 停止主程序/夹具；随后项目根运行 `node scripts/full-demo.mjs --down` 停止本次 Compose 项目，保留命名卷；不执行 `down -v`，以免误删数据。
- Compose 需 Docker daemon；交付中的云端联调在隔离的原生组件进程上完成，**不等于** Docker Desktop 或本机网络/防火墙已经代测。

## 4. 数据初始化与已有数据

首次空卷：官方 MySQL 镜像创建 `rss_austin` 库和应用用户；独立初始化脚本加载 2.4.1 版本的 Admin SQL，初始化执行器组与管理账号。启动 Spring 时，类路径中的 `schema.sql`（源文件 `sql/schema.sql`）幂等创建业务表。CSV、模板、采集、订阅与投递记录写入业务库，不写入 Admin 库。

已有卷：先备份业务库与 `xxl_job`；不要重复导入 Admin 全量初始化 SQL，也不要用同名 volume 覆盖旧数据。升级自阶段 1 时用同版 `sql/schema.sql` 补齐新增业务表，重启应用，再用无外发的可丢弃规则验证。`CREATE TABLE IF NOT EXISTS` **不会修改已存在表的列**；若曾自行改过 DDL，先比对各表 `SHOW CREATE TABLE`，按差异编写并审阅迁移，不可假设应用会自动更正。更改 .env 的密码不会自动改动已有 MySQL 账号。已有手工 Admin 要显式选择正确组并匹配 appname/token；cloud 验收不构成对历史数据升级的备份。

## 性能与恢复复验

以下只针对专用、可丢弃的本机 Mock 部署，使用虚构地址，不测真实渠道：

```bash
python3 scripts/bench-local.py --origin http://127.0.0.1:8080 --count 120 --workers 6 --timeout 45
```

脚本先核对 Mock 模式，再分别测纯实时及实时与汇总混合提交。HTTP 202 的吞吐和 P99 指的是应用确认 Kafka 受理；端到端观察止于 Mock 通道受理，单独记录且必须同时报告追踪缺失数。二者不能写成真实送达吞吐或时延。监控页面上的受理时间也不代表用户已读。不要在共享数据库、消息主题或真实发送实例上执行这些用例。
