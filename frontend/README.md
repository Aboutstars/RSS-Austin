# RSS-Austin · 本地消息工作台

Vue 3 + TypeScript + Vite。完整管理台由 Spring Boot 同源托管，默认打开服务端模板列表，提供账号与模板管理、CSV、XXL-JOB 调度和模板追踪。独立静态预览保留原有草稿、夹具发送、单条追踪、本机记录、渠道与说明；服务端不可用时不把本机数据冒充后台记录。

## Windows 启动（PowerShell）

从仓库根目录进入 `frontend/`，使用 Node.js 22.12 或以上。

**静态离线演示**（首次启动先构建）：
```powershell
cd frontend
npm ci
npm run build
node scripts/serve.mjs
```
打开 http://127.0.0.1:4174 。只提供静态资源，明确拒绝 POST，不转发请求、不开放公网。不要双击 dist/index.html。Ctrl+C 停止。

**开发和重建**：
```powershell
cd frontend
npm ci
npm run dev
# 打开 http://127.0.0.1:5173
# 在新的 PowerShell 运行：
npm test
npm run build
npm run browser:install
npm run test:e2e
```
首次安装依赖、Playwright 浏览器需要网络；若有合适的现有 Chromium，可设置环境变量 CHROMIUM_PATH 指向可执行文件后执行 E2E。默认 dev 只监听回环，不配 API 代理或通配 CORS。固定 5173，不自动切换其他端口。构建过程包含 vue-tsc 类型检查。自动化浏览器测试运行后生成截图，默认位于 artifacts/screenshots/。

## 独立静态预览验收

1. 模板页可按名称、模板 ID 和渠道搜索，支持新建、编辑和删除本机模板。选「试发」会生成新的草稿和 ID，目标需重新选择，不会自动提交。发送页也可独立编辑，切换 QQ/飞书后只显示各自字段。
2. 邮件选择“400 · 字段错误”，提交后定位 receiver；飞书对应 targetAlias。503 展示“未就绪或拒绝”。模拟器返回的 400 与本地必填校验分别处理。
3. 正常夹具提交，收到“Kafka 已受理”。此处描述模拟返回的 HTTP 202；没有真实 Kafka。改动编辑区 ID 后点“按原 ID 查询”，仍查上一次实际提交使用的部署和 ID。右侧反馈是上一次尝试，不是当前草稿结果。
4. 手动用同一 ID 再次提交，确认重放，查询结果保留多次独立 API 和消费尝试，每次保留节点、序号、时间、状态及事件 ID。相同 ID 换部署不会命中原记录。
5. 选择 502、504 或网络超时，输入及 ID 保留。无自动重试/轮询；先查原 ID。手动重放需再次确认。模拟的过滤、限流、幂等重放、渠道失败、渠道结果未知和写回失败均可查看。夹具的阶段名只用于演示；新/不同阶段保留原始码，不推断成功。
6. 查不存在的 ID 显示“暂未观察到记录”；模拟追踪服务不可用显示错误，不能当作没有记录。单独实例暂无记录不代表另一实例也没有。
7. 本机记录只含消息 ID、渠道、部署 ID、提交时间和提交状态，最多 200 条，同 ID 多次提交不覆盖。无收件人、别名、主题、正文、原始响应、密钥、草稿持久化。可确认清除。不要把个人信息写进 ID。浏览器 localStorage 按 origin 隔离。夹具追踪只在内存，刷新后丢失；本机提交记录可仍存在。

## 后端接入

- 适配器使用 JSON POST /send（EMAIL）、/send/feishu（FEISHU）、/local/trace/query（仅 messageId）。400 按顶层 field 定位；追踪按 API 和实际消费尝试分组，节点状态来自真实 stage / status，不推测缺失阶段。后端部署细节见 `docs/qq-smtp/runbook.md` 与 `docs/feishu-webhook/runbook.md`。
- 群别名由运行者在 public/deployments.json 配置；夹具使用 demo-reading 等演示别名。真实别名必须来自该部署批准的白名单。这里是公开配置，不得放入 Webhook、密钥、SMTP 授权码或其他秘密；不支持群发现和凭据管理。templateId 是正整数，不代表服务端已有模板库。
- 离线内存夹具与后端“EMAIL Mock 模式”不是同一个东西。后者也必须按后端 runbook 使用真实部署地址和 /send 适配器验证。没有验证后端 Mock 的真实配置。
- 只有在管理员确认本机同源静态托管方式、实际 Host/Origin 校验，并另行获得外发许可后才配置 local-backend；每个真实实例使用独立回环 origin（示意：http://127.0.0.1:端口）。在相应实例**同源**提供 dist 静态文件和原有 API；两个实例分别部署前端副本，禁止公有代理或通配 CORS。此包**不提供**真实反向代理或后端静态托管改造。若项目暂不能同源托管，这是接入阻塞，不要关闭校验。
- 运行者可为每个部署添加形如 {"id":"mail-local","label":"本机邮件","channel":"EMAIL","mode":"local-backend","origin":"http://127.0.0.1:18080","targetAliases":[]} 的条目。端口仅示例，不代表已运行；飞书须独立 origin 并提供非秘密 targetAliases。重新构建，或在已经合法部署的 dist/deployments.json 更新配置。在非原部署界面，只可按链接跳至对应同源前端，不能跨源发请求。链接不携带正文或收件人；跨 origin 的草稿不复制；追踪链接携带原 ID 于 URL fragment，不自动查询。真实提交前还有二次确认。
- 实际适配器拒绝跨源、重定向；不附带凭据。已核实真实后端需要身份认证等新契约时，请先说明缺口。仅 HTTP 202 认作 Kafka 已受理；SMTP_ACCEPTED 不代表邮箱收件、FEISHU_ACCEPTED 不代表群成员已读、MOCK_ACCEPTED 不代表真实送达。无可用证据时不作成功判断。

### 浏览器到 Java 的离线联调

以下用例在测试 JVM 的回环同源地址临时托管 `dist`，使用实际 Java API、Kafka、Redis、追踪和本地协议端点，不连接 QQ 或飞书。先执行上面的 `npm ci` 和 `npm run build`，安装 Playwright Chromium 或设置 `CHROMIUM_PATH`。从工程根分别运行：

```powershell
mvn -pl austin-web -am verify "-Pqq-smtp-it" "-Dit.test=QqSmtpDeliveryIT#browserSameOrigin" "-Doffline.browser=true"
mvn -pl austin-web -am verify "-Pfeishu-it" "-Dit.test=FeishuWebhookIT#browserSameOrigin" "-Doffline.browser=true"
```

两个配置分开执行；测试夹具的托管方式不代表上线部署方案。真实渠道仍需单独确认。

## 完整 Java 管理台

从项目根目录启动 Spring Boot 后，打开同源的 `http://127.0.0.1:8080/`（以启动输出的端口为准）。先在 `frontend` 执行 `npm ci` / `npm run build`，再按根目录说明打包；Maven 将 `frontend/dist` 作为 Spring 静态资源。本机 Vite 与纯静态预览默认不转发管理 API、Kafka 或外发请求；服务端账号或模板不可用时，列表明确提示，不将模拟数据冒充真实记录。

- **账号管理**：创建、详情、编辑、删除，按关键字与渠道过滤；只显示后端允许的配置描述符（`qq-smtp`、`feishu-webhook`），不读取或传输凭据。
- **消息模板**：实时/定时设置、查看详情、编辑、复制、按关键字搜索、选择并批量删除；可明确切换原有“本机草稿”，两种存储互不冒充。使用 `{$name}` 格式，试发时输入相应变量和目标。试发、触发、启动均会影响配置中的实际服务，操作前需要确认。未获得明确信息时先核对记录，不自动重试。
- **定时模板**：依赖实际 XXL-JOB Admin；创建后上传 UTF-8 CSV，最多 1 MiB / 1,000 条，第一列 `userId`，后续列与模板变量一致。上传不自动触发，不保存浏览器端 CSV 内容；界面只回显服务端返回的文件名和行数。Cron `0` 为手动触发；其它表达式以 Admin 校验为准。状态和下次触发取自 Admin；不接通时显示未知。
- **模板 / 用户追踪**：按模板 ID 或接收者和 UTC 日期查询服务端的管理提交日志。整张图是观测阶段计数，非送达统计。原消息 ID 的发送链路仍由“消息追踪”查看；原部署发生变化或旧历史缺少部署指纹时，不自动发到新实例。
- **短信 / 独立素材库**：当前未接入，明确标注，CSV 附在相应定时模板，不进入共有素材库。截图中的所有示例是浏览器拦截用的数据；真实 QQ 和飞书不参与验收。

### RSS 采集（只读）
在「订阅内容 → RSS 采集」查看本部署配置的订阅源、最近尝试/成功时间，以及所选源最近 20 条入库记录。来源和文章详情均作为纯文本展示，不自动打开或抓取外站。此页面不发起采集任务，不管理源地址，也不发送消息。状态和文章数据仅来自 Spring 的同源 `GET /api/manage/rss/sources`、`GET /api/manage/rss/items?sourceId=…&limit=20`；原发送页面选择夹具不会影响此处。没有配置、功能未启用、源抓取失败、管理接口不可用是不同状态。最近抓取失败的源仍能展示已入库的历史条目。

运行真实页面验收：先把 Vue 产物打入 Spring 应用并启动。指定同源访问地址，按需指定已经在数据库中的源和条目标题（仅填写合成测试数据）。下例为 PowerShell：
```powershell
$env:RSS_ACTUAL_ORIGIN = 'http://127.0.0.1:8080'
$env:RSS_LIVE_SOURCE = 'operator-demo'
$env:RSS_LIVE_ITEM = '已入库的合成条目标题'
npx playwright test -c playwright.live.config.ts tests/rss-live.spec.ts
```
仅设置 `RSS_ACTUAL_ORIGIN` 时，只验收实际源列表；加上后两项才会核对真实条目 GET 响应和页面标题。该用例不拦截、不构造接口响应，也不发送任何消息；`tests/feeds.spec.ts` 则是独立的夹具 UI 回归。


### RSS 规则、投递与运行恢复

订阅规则均由服务端保存，支持创建、编辑、暂停和删除。关键词匹配标题/摘要，留空匹配全部；接收者只能是单个邮箱或批准的飞书群别名。规则列表不提供新增外部 RSS 地址和编辑渠道凭据。

「订阅投递」每次查询上限 100 条，按规则 ID 查询。仅提交被明确拒绝的记录可人工重新排队；Kafka 受理不代表渠道已送达，结果未知不可自动重试。查询当前实例证据前请先核对原发送部署。

「运行恢复」提供只读调度绑定差异和批次行检索。只能继续从未尝试的行或重试明确被拒绝的单行；标记超时提交只会改变状态，不会产生重发。

真实同源浏览器用例使用 `playwright.live.config.ts`。在可丢弃的本机后端和数据库上设置 `RSS_ACTUAL_ORIGIN`、`RSS_LIVE_SOURCE`。需要验证目标投递时另设 `RSS_LIVE_DELIVERY_ID` 和可选 `RSS_LIVE_DELIVERY_SUBSCRIPTION`；验证真实批次打开 `RSS_LIVE_RECOVERY_TEMPLATE`、`RSS_LIVE_RECOVERY_RUN`。订阅用例会创建并清除一条带随机、不命中关键词的虚构邮箱规则，不调用发送接口。
