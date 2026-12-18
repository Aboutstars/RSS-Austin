# 原生全链路验收与可复验口径

本次使用本机 Spring/JDK 17、XXL-JOB Admin 2.4.1、MySQL 8.4.5、Kafka 4.3.2、两份 Redis 7.4.2、Chromium。RSS 为本机 HTTPS 合成源，最终发信 transport 只用 Mock。没有调用真实 QQ、飞书或公网 RSS；本记录不等于在用户电脑或 Docker Desktop 已运行。

## 真实功能验收

- 配置 50 个本地 HTTPS URL；50 个新条目入库；保持每源 GUID 不变、改变 ETag 后重抓，50 个全部判重复且原条目总数不变；下一轮 50 个均返回 304。**不代表公网覆盖或通用降重率。**
- 先在同源建立两条不同接收地址的实时规则、一条日报、一条静默和一条不匹配规则。用 Admin 手动触发抓取、日报及出队任务；两个实时规则均产生独立消息 ID，不匹配无投递。重复关账不再生成日报。静默用例在白天将专用测试记录的 due_ms 调到未来来验证「未到期不出队，改为已到期后出队」；22:00/09:00 的日历边界另由自动化测试覆盖。
- 两份实时、日报和静默记录均仅有一次渠道 Mock 受理，数据库状态为 Kafka 已受理。重启 Spring 后，原 ID 的 MySQL 状态和 Redis 追踪仍可查。同一个旧批次恢复后，两个 CSV 收件人的总尝试数仍为 2，未重发已受理行。
- 隔离库中注入一条非法待发布载荷和一条已超时的 SUBMITTING，真实任务回调失败（调度 200、执行 500）。前者记为 REJECTED，修正并人工单条重试后最终一次 Mock 受理；后者记为 UNKNOWN；对 UNKNOWN 和已受理行调用 retry 都返回 409。该场景是受控故障注入，不是实际供应商故障。
- 打包后的 Vue 通过实际 Spring 同源 HTTP 测试：4/4 Chromium 通过。覆盖账号/模板增查改删、空追踪，50 源中具体文章，订阅增改停用启用删除与按数字规则 ID 查看实际投递，以及已存在批次的恢复界面。

## 50 来源夹具复验（可选）

只用全新的可丢弃实例，先用[基础启动说明](runbook.md)完成一次构建，然后退出基础启动器，释放夹具和应用端口。以下 Bash 命令从仓库根运行，需 Python 3、OpenSSL 和 JDK。只在 **local/** 下创建临时证书或配置，勿覆盖已有来源清单。不要设置系统全局信任或关闭 TLS 校验。

```bash
mkdir -p local
umask 077
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj '/CN=localhost' \
  -addext 'subjectAltName=IP:127.0.0.1' -keyout local/fixture.key -out local/fixture.pem
keytool -importcert -noprompt -alias rss-qa -file local/fixture.pem \
  -storetype JKS -keystore local/fixture.jks -storepass changeit
printf '1\n' > local/fixture-version.txt
python3 scripts/qa-feed-server.py --catalog > local/rss-sources.json
python3 scripts/qa-feed-server.py --cert local/fixture.pem --key local/fixture.key --round 1
```

保持新夹具运行，在另一终端启动全栈。这里的 `changeit` 是仅含测试公钥的信任库口令，不是服务凭据。`--skip-build` 仅适用于此前已用**相同源码**构建好的 full-demo JAR；没有 JAR 不要跳过构建。

```bash
JAVA_TOOL_OPTIONS="-Djavax.net.ssl.trustStore=$PWD/local/fixture.jks -Djavax.net.ssl.trustStoreType=JKS -Djavax.net.ssl.trustStorePassword=changeit" \
  node scripts/full-demo.mjs --sources --skip-build
```

1. 在抓取前，为 `loopback-feed` 创建 2 条实时、1 条日报、1 条静默规则，均用独立 `@example.test` 地址、关键词「云端验收」。再建 1 条不匹配规则。
2. Admin 手动执行 `rssFeedIngest`；通过界面或 API 确认 50 个源均为 OK。将 `local/fixture-version.txt` 唯一一行改成 `2`，再抓一次：条目不变且每源重复数为 1。直接再触发一次：均为 NOT_MODIFIED。
3. 按基础手册触发日报（今天的上海日期，仅用于提前关账测试）与出队；用投递表取得原 ID，再查同实例追踪。不要把 Kafka 已受理当作实际送达。
4. 用基础手册的真实浏览器命令，将 `RSS_LIVE_SOURCE` 设为 `loopback-feed`、`RSS_LIVE_ITEM` 设为「云端验收 RSS 文章 loopback-feed」。同时传入已知的 `RSS_LIVE_DELIVERY_ID` 和 `RSS_LIVE_DELIVERY_SUBSCRIPTION`。另创建定时模板，上传两行虚构 CSV，执行一次，填写 `RSS_LIVE_RECOVERY_TEMPLATE` 与 `RSS_LIVE_RECOVERY_RUN`，才能执行第 4 类恢复用例而非跳过。可配置的端口请参见基础手册。
5. 复验完成后分别停止应用与 HTTPS 夹具。仅在可丢弃环境做故障注入或高并发测试。

## 本机压力样本：不是生产容量承诺

执行 `python3 scripts/bench-local.py --count 120 --workers 6 --timeout 45`。每场只提交 120 条；并发 6/6/12；虚构收件人，不复用消息 ID。事务终点分两种：HTTP 202 是 Kafka 受理；渠道延迟是从客户端开始提交到同机记录 MOCK_ACCEPTED，按消息类型分别计算 P99。每轮完整样本下结果如下：

| 场景 | Kafka 受理 / Mock 受理 | Kafka 受理条/秒 | HTTP 202 P99 | 实时 / 汇总 Mock P99 |
| --- | --- | ---: | ---: | ---: |
| 纯实时 | 120 / 120 | 209.42 | 106.91 ms | 1109 ms / 不适用 |
| 实时与汇总各半 | 120 / 120 | 234.01 | 55.39 ms | 369 / 329 ms |
| 混合突发 | 120 / 120 | 428.49 | 52.29 ms | 355 / 261 ms |

初版 256 格追踪队列的相同三场，分别只在窗口内找到 72、53、43 条 Mock 追踪；该缺口不是 Kafka 错误，也不能靠忽略缺样本美化 P99。为此仅把 Mock 专用队列默认容量调为 4096，保留有界、不阻塞业务的设计，并增加确认数和丢弃数。上表复测每场确认 720 个追踪事件，dropped 增量为 0；查询窗口内未确认消息为 0。其他模式仍使用原有上限。更高负载、网络故障或进程终止时追踪仍可缺失。**不支持“持续 600 TPS”“全链路 P99<200ms”或真实渠道送达的简历表述。**
