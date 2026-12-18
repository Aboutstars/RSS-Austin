# 从 RSS 到通知：订阅、投递和恢复

## 启动与调度

先按项目根 README、采集手册配置可信 HTTPS 源、业务数据库和 XXL-JOB 执行器。没有一个浏览器端接口允许登记秘密或任意抓取网址。**先建立订阅，再抓新条目**；新规则不向历史条目补发消息。管理 API 仅供本机同源使用，不应公开。

在同一个部署上创建所需的 BEAN 任务，运行频率及开关交给 Admin，不使用 Java 内置定时器：

| Handler | 作用 |
| --- | --- |
| `rssFeedIngest` | 抓取运维配置的可信源。成功持有来源租约且条目首次入库时，同一业务数据库事务写出匹配的实时投递记录，或加入日报分组。HTTP 304 或重复 GUID 不会再次路由。 |
| `rssDailyDigest` | 每次最多关闭 100 个「订阅、业务日」分组，不调用外部渠道。无参数关闭截至昨天的所有到期分组；可指定上海业务日 YYYY-MM-DD（最晚今天）提前关闭。关闭后当日后续匹配会进入明日分组。 |
| `rssDispatchOutbox` | 每次扫描本部署当前渠道最早到期的 100 条，成功抢占后才发布。EMAIL 部署消费邮件待投递记录；FEISHU 部署只消费飞书记录；不要复用一个部署假装两个通道均可真实发送。 |

`rssFeedIngest`、`rssDailyDigest`、`rssDispatchOutbox` 支持分开触发。任务每次处理的数据量有上限；调度频率决定积压处理速度。实际向第三方外发需要独立配置和授权；在测试中使用本地 Mock，不放入真实收件地址、授权码或 webhook。

## 订阅规则

- `GET/POST /api/manage/rss/subscriptions`：列表/创建。项目 JSON 示例：

  ```json
  {"name":"开发资讯","sourceId":"example-news","keyword":"Java","mode":"REALTIME","channel":"EMAIL","receiver":"reader@example.test","quiet":true,"enabled":true}
  ```

- `GET/PUT/DELETE /api/manage/rss/subscriptions/{id}` 读取、整体更新和逻辑删除。修改源需新建，以免历史投递身份错绑。**仅改名字不会撤销待发项**。暂停、修改匹配/目标/静默规则、删除会取消未提交项及未封日的日报；已在途、已受理及不明结果不会回滚。删除保留历史投递记录。
- `keyword` 是一个子串，不是正则，空串表示匹配全部。对标题或清洗后的摘要做 NFKC 归一和与语言环境无关的小写转换，再匹配。同一源/接收者/渠道/模式只有一条未删除的规则，避免重叠订阅重复通知；每个源最多 100 条规则。
- `mode`：`REALTIME` 或 `DAILY`。日报以**收录日期**的 Asia/Shanghai 业务日分组，而非内容发布时间；每份摘要一条消息，输出总数及前 20 个有序条目（链接与文案有长度上限）。只有命中条目才会生成日报。两个不同收件人可以分别收到同一篇文章。
- `quiet=true`：上海时间 [22:00,次日 09:00) 延后到 09:00。排队时和真正提交前均检查，所以队列积压到夜间也不会绕开静默。
- 租约、入队和状态审计使用**数据库真实 Epoch 时间**。默认业务 ID `890001` 用于 RSS 通道消息，消息 ID 来自订阅 ID 和条目/日报业务身份的稳定哈希。该 ID 不表示模板管理中存在同 ID 的可编辑模板。

## 投递查询与异常操作

`GET /api/manage/rss/deliveries?subscriptionId=1&limit=50` 返回最近投递（limit 1–100，可省略 subscriptionId）。同一个消息 ID 可继续查原发送部署的 `/local/trace/query`。投递表记录**向 Kafka 提交的结果**，并非第三方送达回执。

| 状态 | 含义与动作 |
| --- | --- |
| PENDING | 等待到期或通道任务提取；不是已发出。 |
| SUBMITTING | 已提交本地认领事务，渠道调用可能正在进行。 |
| KAFKA_ACCEPTED | Kafka 已受理，实际效果查消息 ID，对端未必已收到。 |
| REJECTED | 明确未受理，修复原因后可 `POST /api/manage/rss/deliveries/{messageId}/retry`，只把这一条放回待投递队列，保持同 ID。 |
| UNKNOWN | 网络结果不明，或认领超过 5 分钟仍无写回。后续本渠道扫描标记该状态；**不自动重发**，不可用 retry 接口。用原 ID 查询证据并人工确认。 |
| CANCELLED | 规则撤销时尚未发出，不再提交。 |

数据库唯一键和短事务负责去重与认领。外部调用不在数据库事务内；一次崩溃可能留下不明状态。本实现不声明对外部渠道 Exactly Once，也不把“停止订阅”当作撤回已经发出的通知。QQ 与飞书真实发送及高并发指标需独立授权、实测。
