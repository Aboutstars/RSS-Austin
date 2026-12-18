# RSS-Austin

Spring Boot 3.5.16 / Java 17、Vue 3 / TypeScript / Vite、XXL-JOB 2.4.1。保留 QQ 邮箱 / 飞书消息、旧发送 API 与基于 Kafka/Redis 的本地链路追踪；增加渠道账号引用、消息模板、人群 CSV、调度管理和按模板查询。账号页面存储非秘密的服务端部署引用，不编辑或返回授权码、Webhook、签名密钥。当前可用渠道为 EMAIL、FEISHU，其他渠道不宣称可外发。

## 从 RSS 到渠道：本地完整链路

服务端按源增量读取 RSS 2.0 / Atom，新条目与匹配的订阅在同一数据库事务中入库。实时通知、夜间延迟和每日摘要经持久化投递队列进入 Kafka；真实消费、Redis 防重/频控和追踪可以对接本机 Mock 邮箱。UI 把“已入 Kafka”与“Mock 已受理”分开，不把两者当成收件人已收到。**先建订阅，后抓取新条目**，不开启真实渠道也可验证全链路。

**Windows / macOS / Linux 完整演示：** 准备 JDK 17+（含 keytool）、Maven 3.9+、Node.js 22.12+ 和 Docker Compose V2；复制 `.env.example` 为 `.env` 并替换所有占位密钥，然后从项目根目录运行：

```bash
node scripts/full-demo.mjs
```

[完整部署与验收（端口、DB 初始化、调度、GUI 检查、关闭）](docs/full-demo/runbook.md) · [采集规则](docs/rss-ingest/runbook.md) · [订阅、投递状态与恢复](docs/rss-delivery/runbook.md)。不需要全栈时，可用下方 H2 演示或单独的 MySQL + XXL-JOB 配置。

## 模块

| 模块 | 职责 |
| --- | --- |
| austin-common | 公共消息协议、模板/消息类型和序列化支持 |
| austin-service-api | 发送应用接口、发布契约与跨模块类型 |
| austin-service-api-impl | 发送用例与 Kafka 消息发布实现 |
| austin-support | 通用校验与跨模块基础设施工具，包括 RSS/Atom 读取 |
| austin-handler | 消费、渠道策略、限流去重、Redis 投影 |
| austin-cron | XXL-JOB 执行器、管理员端适配、无业务逻辑的 Handler |
| austin-web | Spring Boot 入口、前端静态托管、发送和管理 API、账号/模板与 RSS 采集持久化 |
| frontend | 同源 Vue 管理台和原发送/追踪页面 |

数据库中的 `xxl_job_id` 仅关联业务模板与调度中心任务，不是本地调度表。Cron、启停状态与触发由 Admin 管理。监控页的「Kafka 已受理」「通道已受理」都不是实际送达或已读；缺乏 Redis 证据时只展示观察到的提交状态。

## 1. 本地启动（不外发，无需 Docker）

需 JDK 17+、Maven 3.9+、Node.js 22.12+。默认监听 **127.0.0.1:8080**，无公网/账号登录入口，仅供单机可信用户。业务库使用本机 H2 文件，用户名 `sa`；由 `sql/schema.sql` 自动初始化。默认不启动 XXL 执行器，未配置 Kafka 时测试发送明确拒绝，不伪造受理。可完整操作实时模板与账号 CRUD；定时模板需要 Admin。

Linux/macOS：

```bash
bash scripts/start.sh
```

Windows PowerShell：

```powershell
.\scripts\start.ps1
```

脚本先执行 `npm ci` 和 `npm run build`，再构建并启动 `austin-web` 可执行 Jar；在 **http://127.0.0.1:8080** 打开前端。需要手动拆分启动时：

```bash
mvn clean compile
mvn test
cd frontend
npm ci
npm run build
cd ..
mvn -DskipTests package
java -jar austin-web/target/austin-web-0.0.1-SNAPSHOT.jar
```

开发服务器 `cd frontend && npm run dev` 默认回环 5173；真实管理 API 的联调以 Spring 静态托管的 8080 同源方案为准，不开启通配 CORS。浏览器夹具仅用于前端演示，不能作为真实后端证据。

## 2. MySQL 和 XXL-JOB Admin

1. 安装 Docker Compose。复制 `.env.example` 为 `.env`，将所有 `CHANGE_ME` 替换为独立的本机值（脚本支持字母、数字、下划线、连字符，至少 12 字符）。`.env` 与 `local/` 必须保持未跟踪。
2. Windows 运行 `.\scripts\start.ps1 -Xxl`；Linux/macOS 运行 `bash scripts/start.sh --xxl`。也可单独 `docker compose up -d --wait` 后以根目录的 `application-local.yml.example` 为模板启动应用。示例中生产参数均来自环境变量；Docker 路径与现有数据卷保持一致。已有卷不会二次执行初始化脚本。
3. 默认端口：应用 8080，MySQL 13306（应用库/账号 `rss_austin`），Admin 18080（独立 `xxl_job` 数据库），执行器 9999。访问 **http://127.0.0.1:18080/xxl-job-admin**，用 `admin` 和自己设置的 `XXL_ADMIN_PASSWORD` 登录。初次空库由 Compose 初始化为默认组 ID 1、AppName `rss-austin`；生产建议换用仅拥有该组权限的 Admin 账号。
4. 核对执行器组为自动注册，Admin 能访问执行器通告地址。Windows/macOS Docker Desktop 通常使用 `http://host.docker.internal:9999/`；Linux Compose 已配置 host gateway。在特殊网络中设置 `XXL_EXECUTOR_ADDRESS` 为 Admin 能访问的实际地址。多个实例分别设置 `XXL_EXECUTOR_PORT`、通告地址与日志目录，不把端口公开到互联网。Admin 与执行器的 token 必须一致。
5. 在应用建立定时模板。Cron 由 Admin 保存；填 `0` 表示仅手动触发，不等于点击保存就立即发送。上传 CSV，首列名 `userId`，其余列与模板的 `{$变量}` 一一对应。示例用下面的虚构地址：
   ```csv
   userId,title,content
   operator@example.test,测试标题,测试正文
   ```
   管理台支持查看调度详情、启动、停止和触发。撤回表示停用模板、取消未发布延期记录并阻止后续提交，不撤销已经进入 Kafka 或已经发出的消息。
6. `rssTemplateDispatch` 是群发模板 Handler，参数由 Admin 保存为业务模板 ID。`releaseDeferredMessages` 是延期释放 Handler：如使用夜间「次日 09:00」选项，需在 Admin 新建并启用释放任务、按本机业务时区配置运行时间。Java 中无 Cron 调度。勿在真实外发未经许可时触发配置了真实渠道的任务；不确定结果不会自动整批重发。

应用业务 `sql/schema.sql` 和 XXL-JOB 官方初始化 SQL 互不混用。账号口令不落在源码。若使用已有的 Admin，创建同名执行器组，填实际组 ID 及管理员端 URL，不要覆盖现有 Admin 数据。

## 3. 发送和追踪联调

- 保留 `POST /send`、`POST /send/feishu`、`POST /local/trace/query` 的原配置门槛。真实 QQ SMTP 和飞书是独立部署，不共用同一后端实例。各实例先按对应 [QQ SMTP runbook](docs/qq-smtp/runbook.md) 和 [飞书 runbook](docs/feishu-webhook/runbook.md) 准备回环 Kafka、业务 Redis 和追踪 Redis，再配置前端非秘密部署地址与别名，不能将密钥上传到浏览器。
- 首轮优先跑 [Kafka / Redis 邮件 Mock 联调](docs/ch14/runbook.md)；使用虚构接收者。Admin 触发成功仅证明执行器处理任务，渠道证据仍需查原 message ID。测试模板以 `{$var}` 渲染；默认拒绝实际外发。真实管理外发还要求服务端显式配置并授权 `RSS_MANAGEMENT_ALLOW_REAL_SEND=true`。
- 发送、模板追踪与单条消息追踪要访问原发送部署。模板图表按 UTC 日期聚合该管理库的提交，优先保留已观测的渠道状态、其余显示提交或未知；不是整个组织的全量收件统计。
- 未配置或未启用的渠道不会显示发送成功。兼容性以当前有实现的邮件/飞书和原消息运维页面为准，不包含短信供应商业态、其他渠道物料平台或外部日志平台。

## 4. 提交 GitHub

目录不含生成产物、真实配置或仓库历史。检查 `git status --short` 后可执行 `git init`、`git add .`。保留上游 XXL-JOB SQL 的许可证（见 `sql/xxl-job/`）。无需提交 npm 安装目录、JAR、运行日志或数据文件。未自动推送。

## 5. 本机验收命令

- `mvn clean compile`、`mvn test`：默认测试使用嵌入式 H2、模拟发布器及隔离的调度协议测试。无需真实中间件服务。
- `cd frontend && npm test && npm run build`：前端类型、契约与构建；浏览器夹具 `npm run test:e2e`（首次需 `npm run browser:install`）。
- 启动同源 Spring 后，使用仅包含测试数据的应用实例，令 `RSS_ACTUAL_ORIGIN=http://127.0.0.1:8080`，在 `frontend` 运行 `npx playwright test -c playwright.live.config.ts`。执行真实账号、模板和查询；提供 RSS 变量后还验证规则与投递列表。仅对可丢弃的测试库执行。
- 真实 Admin 注册与触发测试：准备专用回环 XXL-JOB 2.4.1 实例，给测试账号临时组创建权限，设置 `RSS_TEST_ADMIN_URL`、`RSS_TEST_ADMIN_USER`、`RSS_TEST_ADMIN_PASSWORD`、`RSS_TEST_ADMIN_TOKEN`，运行 `mvn -f austin-cron/pom.xml -Dtest=XxlAdminLiveIT test`。该用例用隔离执行器、模拟业务派发，不发送 QQ 或飞书消息。该独立用例与前端夹具不是同一验收；最终版实测边界见交付的验收报告。
