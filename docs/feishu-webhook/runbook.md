# 飞书群机器人 Webhook：本地复跑与接入约定

飞书只开放**文本群通知**。请求用已配置的群别名，不接收 Webhook、签名、`chat_id` 或任意 URL。普通启动不启用飞书；真渠道独立使用 `feishu-webhook` profile，不使用 QQ 授权码。现有 EMAIL v1 保持原路径、字段和 Topic。

## 离线复跑

在工程根运行（Java 17、Maven、PowerShell）。以下测试自启独占的回环 Kafka、两个 Redis 和可控的 HTTP 协议端点，只使用虚构数据，不需要 QQ、飞书或真实群：

```powershell
mvn -pl austin-web -am verify "-Pfeishu-it"
# 工具路径不同时：
mvn -pl austin-web -am verify "-Pfeishu-it" "-Dfeishu.it.kafka-home=D:\kafka\kafka_2.13-4.3.2" "-Dfeishu.it.redis=D:\redis\redis-server.exe"
```

专属报告在 `austin-web/target/feishu-failsafe-reports/`，集成类为 `FeishuWebhookIT`。普通 `test` 中的 `FeishuWebhookTests` 验证签名、消息大小、HTTP 与业务码、超时和拒绝跟随重定向。

## 提交与查看进度

前端将**已获准群别名**作为选择项；别名由运行者提供，在当前部署中没有公开的群发现或凭据 API。实时或汇总决定 Kafka 路由，不改变群目标。消息格式只有纯文本。

```http
POST /send/feishu
Content-Type: application/json

{
  "messageId": "demo-feed-001",
  "templateId": 7,
  "channel": "FEISHU",
  "messageType": "REALTIME",
  "targetAlias": "test-group",
  "text": "订阅通知\n本轮仅演示文本消息"
}
```

| HTTP 与响应示例 | 前端显示与动作 |
|---|---|
| 202 `{"status":"ACCEPTED","messageId":"demo-feed-001"}` | 显示「已入队」。只有 Kafka 已确认；继续用原 ID 查询，不显示群内已收到。 |
| 400 `{"status":"INVALID_REQUEST","field":"targetAlias","message":"群机器人不在允许名单"}` | 保留输入并提示选已获准的群；未入队。非法字段、未知类型及超大小请求也在 HTTP 阶段拒绝。 |
| 503 `{"status":"REJECTED","messageId":"demo-feed-001"}` | 当前未获准发布或入口还没就绪。先查运行状态，不自动生成新 ID。 |
| 502 / 504 `{"status":"UNKNOWN","messageId":"demo-feed-001"}` | Kafka 结果不明；查询原 ID，不自动重发。 |
| 400 / 403（来源门禁） | 检查是否为字面回环地址、同源或本机 CLI。此类拒绝在控制器前发生，可无 JSON 业务体。 |

只读查询与 EMAIL 共用形状，但要查**发出该 ID 的部署**：

```http
POST /local/trace/query
Content-Type: application/json

{"messageId":"demo-feed-001"}
```

例如成功的消费尝试里 `channel` 是 `FEISHU_ACCEPTED`，节点分别可见 `CHANNEL/FEISHU_ACCEPTED` 和 `WRITEBACK/COMPLETED`。`FEISHU_ACCEPTED` 只代表收到飞书 webhook `code:0`，不是群成员已读。其他情况：

- `FEISHU_RATE_LIMITED`：飞书业务码 11232 或 HTTP 429；业务记录为 `FAILED`，当前分区不提交，无自动重试。
- `FAILED`：明确拒绝；不同于内容频控拒绝，后者显示 `RULE/LIMITED` 或 `DAILY_LIMITED`，且未调用渠道。
- `UNKNOWN`：超时、传输/响应不确定、5xx、重定向或不可核实的应答；保留原位点，不能补发。追踪缺记录不是未发送证据。
- `COMPLETED_REPLAY`：通过相同 ID 和指纹识别已经完成的数据，只推进相应位点，不再次调用 Webhook。

飞书按群别名、模板和文本计算内容窗，日额度按群别名及上海业务日计算。Redis 幂等、内容、日额度使用 `rss:feishu:*:v2` 分区键；不会写入 EMAIL 的旧键。HTTP 保持独立端点；同一个实例只开一个真实渠道，需同时联调可各起独立资源和回环端口的实例。当前不允许把本地服务经反向代理暴露；前端接入前应先确定同源部署与访问控制，不添加通配 CORS。

## 将来申请真实联调时

本节是准备要求，不能用来替代单独的真实发送授权。按 [QQ SMTP 手册的独占 Kafka 与双 Redis 资源步骤](../qq-smtp/runbook.md#从零准备专用部署) 创建**新的**资源，替换业务 Topic 为 `rss.feishu.realtime` 和 `rss.feishu.summary`，保留 `rss.push.trace.v1`。不要使用 QQ 的 Topic IDs、组、数据目录或部署文件。准备只在回环监听的 Kafka、业务 AOF Redis、独立追踪 Redis及新的部署 UUID。

- 环境：`spring.profiles.active=local-kafka,local-trace,feishu-webhook`、`server.address=127.0.0.1`、独立 HTTP 端口。配置 `rss.kafka.realtime=rss.feishu.realtime`、`rss.kafka.summary=rss.feishu.summary`；`rss.kafka.bootstrap-servers`、`rss.push.trace.bootstrap-servers`、`rss.push.feishu.bootstrap-servers` 必须是同一个显式核验的回环 Kafka。
- 部署：将原手册中的 `rss.push.smtp.` 部署字段改成 `rss.push.feishu.`，包括 `cluster-id`、三个 `topic-id.*`、`deployment-id`、`deployment-mode`、`state-directory`、`delivery-directory`、`trace-directory`。追踪组仍为 `rss.trace.timeline.v1-<部署 UUID>`。`rss.push.delivery.*` 与 `rss.push.trace.*` 仍按双 Redis 各自核验和开启。QQ 的 `sender`、`recipients`、SMTP 授权码不用于飞书。
- 群目标：`rss.push.feishu.enabled=true`、`rss.push.feishu.aliases=test-group`；多个别名用逗号分隔。密钥只由运行者经不回显的本地输入注入应用进程，变量如 `RSS_FEISHU_WEBHOOK_TEST_GROUP`、`RSS_FEISHU_SIGNING_TEST_GROUP`，并配原有两个 Redis 密码变量。Webhooks 仅允许 `https://open.feishu.cn/open-apis/bot/v2/hook/<token>`。不要把地址、签名或密钥放进 API、日志、仓库或聊天。
- 启动：首次 `initialize` 只允许空的本部署 Feishu Topic 和 Redis；日志出现 `Feishu deployment READY` 后才接单。恢复应用用 `resume`，同一 Kafka/双 Redis、Topic ID、部署绑定和原组位点。旧记录没有本进程许可时仅可依据匹配的 Redis 终态推进；不能手工跳点或换新 ID 绕过。关闭时先停应用与新输入，再停止自己启动的 Kafka/Redis。

**参考实现与取舍。** 参考本机 Austin 的 `FeiShuRobotHandler`（Apache-2.0）：沿用按后端账户选机器人与组装文本的结构，不复制它的账号查询、完整日志或仅检查历史 `StatusCode` 的做法。签名、`code`、文本 JSON 及请求大小按[飞书开放平台《自定义机器人使用指南》](https://open.feishu.cn/document/client-docs/bot-v3/add-custom-bot?lang=zh-CN)实现：时间戳是秒，签名使用 `timestamp + "\n" + secret` 为 HMAC-SHA256 的密钥，对空字节串计算后 Base64。端点只允许固定域名和路径、不跟随重定向。测试端点只通过测试源码注入，不进正式包。
