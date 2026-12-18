# QQ SMTP 本地运行手册

**先跑离线验收。** 普通 JAR 不启动业务消费，也不会发信。只有明确启用 QQ 模式并通过部署核验后，才开放本机发送入口。真实 QQ 的认证和单封自测另行审批；下方的真实模式启动说明只在获准后使用。

## 离线验证

在工程根准备 JDK 17、Maven、PowerShell、Kafka KRaft 本地发行版及 Redis Windows 发行版。测试自启随机回环 Kafka、业务 AOF Redis、独立追踪 Redis 和本地 TLS SMTP，不需要 QQ 账号。路径与示例不同则显式覆盖：

```powershell
mvn -pl austin-web -am test
mvn -pl austin-web -am verify "-Pqq-smtp-it" "-Dqq.it.kafka-home=D:\kafka\kafka_2.13-4.3.2" "-Dqq.it.redis-executable=D:\redis\redis-server.exe"
```

用 `austin-web/target/qq-smtp-failsafe-reports/` 下的 XML 核对 `QqSmtpDeliveryIT` 实际执行。只分享脱敏断言与结果，不分享 AOF、部署状态文件、测试信任材料或原始日志。

## 从零准备专用部署

1. 为本次部署生成一个 UUID（`[guid]::NewGuid().ToString()`），在工程根下创建一个末级目录名为该 UUID 的私有状态目录。Kafka、业务 Redis、追踪 Redis 分别使用全新的数据目录与本机回环端口；不要复用 19092、6379、测试组或旧业务目录。记录端口、进程句柄与启动时间，后续只停这些自有进程。
2. 使用本机 Kafka 发行版初始化单节点 KRaft。Broker 与 Controller 的监听及 Broker 对外宣告地址均为 `127.0.0.1`，关闭自动建 Topic；单机将内部组位点 Topic 副本数设为 1。用本轮专有配置和数据目录格式化，记录实际 cluster ID。启动后，在该 Broker 上各创建一个分区、副本数 1 的 `rss.email.realtime`、`rss.email.summary`、`rss.push.trace.v1`，使用 `kafka-topics.bat --bootstrap-server 127.0.0.1:<本轮端口> --describe` 记录 TopicId 和分区。三 Topic 必须真实为空；不要向它们手工补样本或改组位点。
3. 启动两个空的 Redis 私有实例，显式 `bind 127.0.0.1`。业务实例须设 `appendonly yes`、`appendfsync always`、`maxmemory-policy noeviction`；两个都要有各自密码与数据目录。使用各自安全的本机连接方式读取 `INFO server`，记录两个不同的 run_id，核对 PID、端口、目录和空库。不要在 Redis CLI 命令行传密码或打印配置。用本章离线夹具复验时，密码仅由该测试进程经标准输入交给自有 Redis。
4. 首次只用 `initialize`。JAR 核验部署身份后创建专用组的零位点和部署绑定。失败先看本次资源与状态；禁止删除部署标识、重新初始化或重设位点来强行打开入口。

Kafka 的 KRaft 配置可从以下最小值起步。三个端口/路径占位符必须替换为本轮值，日志路径使用斜杠。存为本轮目录里的 `server.properties`：

```properties
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:<Controller端口>
controller.listener.names=CONTROLLER
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
listeners=PLAINTEXT://127.0.0.1:<Broker端口>,CONTROLLER://127.0.0.1:<Controller端口>
advertised.listeners=PLAINTEXT://127.0.0.1:<Broker端口>
inter.broker.listener.name=PLAINTEXT
log.dirs=<本轮 Kafka data 路径>
metadata.log.dir=<本轮 Kafka meta 路径>
offsets.topic.replication.factor=1
auto.create.topics.enable=false
```

```powershell
$kafkaBin = 'D:\kafka\kafka_2.13-4.3.2\bin\windows'
$config = '<本轮目录>\server.properties'
$clusterId = (& "$kafkaBin\kafka-storage.bat" random-uuid | Select-Object -Last 1).Trim()
& "$kafkaBin\kafka-storage.bat" format --cluster-id $clusterId --config $config
if ($LASTEXITCODE -ne 0) { throw 'Kafka 格式化未成功，停止' }
# 将下句在专用窗口运行；先确认是本轮目录及端口，日后从该窗口正常停止。
& "$kafkaBin\kafka-server-start.bat" $config
```

随后在另一窗口创建并检查 Topic。若集群或端点不符，停止；不要加 `--if-not-exists` 来沿用旧 Topic。

```powershell
$kafkaBin = 'D:\kafka\kafka_2.13-4.3.2\bin\windows'
$broker = '127.0.0.1:<已核验的本轮 Broker 端口>'
& "$kafkaBin\kafka-cluster.bat" cluster-id --bootstrap-server $broker
# 比对输出与本轮 $clusterId 后再执行：
foreach ($topic in 'rss.email.realtime','rss.email.summary','rss.push.trace.v1') {
    & "$kafkaBin\kafka-topics.bat" --bootstrap-server $broker --create --topic $topic --partitions 1 --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw "创建失败：$topic" }
    & "$kafkaBin\kafka-topics.bat" --bootstrap-server $broker --describe --topic $topic
}
```

对于本机 Windows Redis 5.0.14，每个实例可从自己的空数据目录由前台启动器执行 `redis-server.exe --port 0 --include -`，通过标准输入写入完整配置（不是将密码作为命令参数，也不把配置保存到报告）。配置行依次为 `bind 127.0.0.1`、`port <本轮端口>`、`dir .`、`save ""`、`maxmemory-policy noeviction`、`requirepass <本机隐藏输入>`；业务再加 `appendonly yes` 与 `appendfsync always`，追踪用 `appendonly no`。用 `ProcessStartInfo.RedirectStandardInput=$true`、`UseShellExecute=$false`，在写入后关闭子进程的 StandardInput，保留句柄以便正常停止。进程未读到整个配置时，命令行的 0 不会打开默认 6379。

## 配置与启停

将以下非秘密属性放进仅本地可读的配置文件，占位符替换成本轮值。公司共享机器、端口转发和反向代理不属于此模式。回环及 Host/Origin 保护只限定入口范围，同机进程仍是受信边界。

```properties
spring.profiles.active=local-kafka,local-trace,qq-smtp
server.address=127.0.0.1
server.port=<本轮 HTTP 端口>
rss.kafka.bootstrap-servers=127.0.0.1:<Kafka 端口>
rss.push.smtp.enabled=true
rss.push.smtp.bootstrap-servers=127.0.0.1:<Kafka 端口>
rss.push.smtp.cluster-id=<实际 cluster ID>
rss.push.smtp.topic-id.rss.email.realtime=<实际 Topic ID>
rss.push.smtp.topic-id.rss.email.summary=<实际 Topic ID>
rss.push.smtp.topic-id.rss.push.trace.v1=<实际 Topic ID>
rss.push.smtp.deployment-id=<UUID>
rss.push.smtp.state-directory=<工程根下末级名为 UUID 的私有路径，建议使用斜杠>
rss.push.smtp.delivery-directory=<工程根下独占业务 Redis 数据目录>
rss.push.smtp.trace-directory=<工程根下独占追踪 Redis 数据目录>
rss.push.smtp.deployment-mode=initialize
rss.push.smtp.sender=<本人完整 QQ 邮箱>
rss.push.smtp.recipients=<获准的唯一本人地址>
rss.push.delivery.enabled=true
rss.push.delivery.host=127.0.0.1
rss.push.delivery.port=<业务 Redis 端口>
rss.push.delivery.run-id=<业务 Redis run_id>
rss.push.delivery.daily=3
rss.push.trace.publish-enabled=true
rss.push.trace.projector-enabled=true
rss.push.trace.query-enabled=true
rss.push.trace.bootstrap-servers=127.0.0.1:<Kafka 端口>
rss.push.trace.group=rss.trace.timeline.v1-<UUID>
rss.push.trace.redis.host=127.0.0.1
rss.push.trace.redis.port=<追踪 Redis 端口>
rss.push.trace.redis.run-id=<追踪 Redis run_id>
```

**仅在另获真实自测批准后**，由本人在 [QQ 邮箱账号与安全](https://help.mail.qq.com/detail/106/985) 开启服务并生成授权码，使用本机不回显的输入把以下变量注入此次 Java 子进程；不要把真实值放进命令字符串、配置文件、截图或聊天。PowerShell 7 的进程环境可按下例单独设置：

```powershell
$jar = (Resolve-Path '.\austin-web\target\austin-web-0.0.1-SNAPSHOT.jar').Path
$cfg = (Resolve-Path '.\qq-smtp-local.properties').Path
$launch = [Diagnostics.ProcessStartInfo]::new((Get-Command java).Source)
$launch.WorkingDirectory = (Get-Location).Path
$launch.UseShellExecute = $false
foreach ($arg in @('-jar', $jar, "--spring.config.additional-location=$cfg")) { $launch.ArgumentList.Add($arg) }
foreach ($key in @('RSS_QQ_SMTP_AUTH_CODE','RSS_DELIVERY_REDIS_PASSWORD','RSS_TRACE_REDIS_PASSWORD')) {
    $secret = Read-Host -Prompt $key -AsSecureString
    try { $launch.Environment[$key] = [Net.NetworkCredential]::new('', $secret).Password }
    finally { $secret.Dispose() }
}
try { $ownedApp = [Diagnostics.Process]::Start($launch) }
finally {
    foreach ($key in @('RSS_QQ_SMTP_AUTH_CODE','RSS_DELIVERY_REDIS_PASSWORD','RSS_TRACE_REDIS_PASSWORD')) {
        [void]$launch.Environment.Remove($key)
    }
}
[void]$ownedApp.WaitForExit()
```

观察应用的就绪日志后，才从 PowerShell 向 `http://127.0.0.1:<本轮端口>/send` 提交获准的单封，使用新 `messageId`、确认的唯一收件人和无敏感正文。HTTP 202 只代表 Kafka 已确认；向同一回环端口 `POST /local/trace/query`，请求体为 `{"messageId":"本轮ID"}`，分别查看 `CHANNEL/SMTP_ACCEPTED` 和 `WRITEBACK/COMPLETED`。收件箱由本人核对，不把 SMTP 受理当收件证据。遇超时或结果未知，不用新 ID 补发。

单封已获准时，在第二个 PowerShell 窗口发送一次，再重复只读查询：

```powershell
$port = [int](Read-Host '已核验的本机 HTTP 端口')
$receiver = Read-Host '唯一获准的本人收件地址'
$id = 'qq-self-' + [Guid]::NewGuid().ToString('N')
$request = @{
    messageId=$id; templateId=1; receiver=$receiver; channel='EMAIL'; messageType='REALTIME'
    subject='RSS Austin SMTP 自测'; body='一封已获准的本机联调测试邮件。'
} | ConvertTo-Json -Compress
$reply = Invoke-WebRequest -NoProxy -SkipHttpErrorCheck -Method Post -ContentType 'application/json; charset=utf-8' `
    -Uri "http://127.0.0.1:$port/send" -Body $request
$reply.StatusCode
$reply.Content
# 真发请求不重跑；只重跑下面的证据查询。
Invoke-RestMethod -NoProxy -Method Post -ContentType 'application/json' `
    -Uri "http://127.0.0.1:$port/local/trace/query" -Body (@{messageId=$id} | ConvertTo-Json -Compress)
```

正常先在启动应用的控制台用 Ctrl+C 停应用、观察关闭完成，再停自有 Kafka/Redis。已失去正常停止入口时，核对进程归属后才可采取异常退出；已有发送结果按未决处理。需要恢复只重启应用，保持原 Kafka 和 Redis 进程、数据/位点与发信策略不变，把模式改为 `resume`。实例身份不明、位点缺失，或者历史幂等记录缺失、过期或未决时，保留原位点：重新启动不会解锁，先对照 Kafka 记录、业务 Redis 与原收件结果。

关闭门禁会挡住尚未发起的 SMTP 连接。若 SMTP 事务已经开始，Kafka 监听可能先等满 20 秒并停止提交；这不证明邮件未发。事务仍按自身 12 秒截止判断，原尝试若拿到最终 250，仍可写回已受理结果。等查清原 ID 的状态再决定，不能通过重启或换 ID 补发。
