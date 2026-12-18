# 本地演示：从 HTTP 请求查到发送结果

一轮演示输出四条路径：A 首次获准、B 同 ID 重放、C 内容过滤、D Mock 明确失败。命令结束后打印本轮证据目录；服务退出也能读取快照。HTTP 202 只表示 Kafka 已受理，Mock 受理不表示真实邮件送达。

## 准备与运行

使用 Windows、JDK 17、Maven 和 PowerShell。本机预检为 JDK 17.0.2、Maven 3.8.1、PowerShell 7.7.0。演示使用 Kafka 4.3.2 发行版和 Windows Redis 5.0.14。安装路径可与下例不同；Kafka 参数指发行版根（包含 libs），Redis 参数指 redis-server.exe，不指向已有服务地址。脚本不安装组件。新机器先确认 Maven 也选择 JDK 17（`mvn -version`）；程序或版本不符时，修正环境或传入正确发行版路径再执行。

在 `rss_austin` 根目录执行：

```powershell
$kafka = 'D:\kafka\kafka_2.13-4.3.2'
$redis = 'D:\redis\redis-server.exe'
.\docs\ch14\Invoke-Demo.ps1 -KafkaHome $kafka -RedisServer $redis
```

脚本先预检，再使用随机回环端口启动一台 Kafka 和两台 Redis，分隔业务数据与追踪数据；不连接现有 19092/6379。应用显式使用 local-kafka、local-demo、local-trace；运行器调用正式业务监听入口。A/B/C 用 SUCCESS Mock，D 关闭旧上下文后用 FAILURE Mock 接续原两组位点。Redis 凭据只用于本轮进程，不要求供应商账号，也不会发送真实邮件。默认不 clean。

| 步骤 | 从快照看到什么 | 本次 Mock 调用 |
|---|---|---:|
| A | 202；窗口内首次放行；Mock 受理，写回 COMPLETED | 1 |
| B | 同 ID 又得到 202，但业务 offset 不同；新消费尝试是 COMPLETED_REPLAY | 0 |
| C | 新 ID、同内容；LIMITED，无渠道节点 | 0 |
| D | 202；真实 Mock FAILED，失败写回；业务组没有提交这一条 | 1 |

在完整证据目录里，`run.json` 只有在四步通过、资源回收及本轮 Maven/用例验证完成后才显示 `PASSED`。中途失败会保留已写入的快照，不把部分结果当成功。

## 离线排查和第二轮

将 FIRST-RUN 替换成脚本打印的本轮目录：

```powershell
$first = '.\docs\ch14\evidence\FIRST-RUN'
Get-Content -Raw -Encoding UTF8 (Join-Path $first 'run.json') | ConvertFrom-Json
$steps = 'A','B','C','D' | ForEach-Object {
    Get-Content -Raw -Encoding UTF8 (Join-Path $first "$_.json") | ConvertFrom-Json
}
$steps | Format-Table case,httpStatus,offset,committedAfter,mockDelta
$steps | Where-Object case -In 'A','B' |
    Select-Object case,messageId,offset,consumeAttemptId,newEventIds
```

A/B 的 messageId 相同，两个 offset、consumeAttemptId 与本步新增 eventId 不同。在 B.json 的 traceSnapshot 中找到 B 的 consumeAttemptId，检查 RULE/COMPLETED_REPLAY 和没有 CHANNEL 节点；A 的渠道记录仍可见。D 的 committedAfter 等于自身 offset，表示从该条恢复，而不是本条已提交。查看同一例的业务状态、窗口和日值、追踪区间与投影位点，不用 HTTP 202 代替发送结论。

第二轮明确以上面这一轮的 `run.json` 为对照：

```powershell
.\docs\ch14\Invoke-Demo.ps1 -KafkaHome $kafka -RedisServer $redis -CompareTo (Join-Path $first 'run.json')
```

新轮使用新目录和新实例，并真实查询前轮的一个虚构 ID，预期 NO_VISIBLE_RECORDS；不会把前轮快照合入本轮。分享时只选本轮 A–D 快照和结果表，不分享本地历史备份或原始 XML/JAR。

## 受控停止与恢复

第一窗口从工程根原样再运行演示（不加对照参数），记录开始时打印的目录：

```powershell
.\docs\ch14\Invoke-Demo.ps1 -KafkaHome $kafka -RedisServer $redis
```

第二窗口同样从工程根，等待该目录的 live.json 至少已列一个本轮 PID，再请求停止：

```powershell
$stopping = '.\docs\ch14\evidence\STOP-RUN'
Get-Content -Raw -Encoding UTF8 (Join-Path $stopping 'live.json') | ConvertFrom-Json
New-Item -ItemType File -Path (Join-Path $stopping 'stop.request') -ErrorAction Stop
```

第一窗口应非零退出。检查 run.json 为 STOPPED、execution.json 确认读取本轮标记并记录命中阶段、所登记进程均退出；停止前生成的快照不代表全轮通过。若窗口被强关而无法正常回收，只用 live.json 中该轮记录核对 PID、创建时刻、工作目录和监听端口；只有归属确认的本轮残留才可手动停止。PID 已复用或归属不明时不要终止，不按进程名扫杀。

如果跨过上海业务午夜或 A 的五分钟窗口，结束本轮，不调时、不清键，在安全时段用新前缀重跑。若日志或查询缺节点，查看该步 broker 记录、追踪区间与投影位点；缺证据不等于没消费或未发送。

## 独立构建核验（不必每轮做）

清理前先确认当前工程无活跃构建、应用、历史测试 Kafka/Redis 或不明占用；只备份有效验收需要的 XML、summary 和正式包到 target 之外的本地目录。确认 target 的绝对路径均在目标根内、无重解析点；存在不能确认的目录或服务时不要 clean。不要备份服务数据、凭据，也不要将原始备份作为可分享材料。

```powershell
mvn clean verify
mvn dependency:tree
jar tf .\austin-web\target\austin-web-0.0.1-SNAPSHOT.jar
```

从目标根用 `java -jar .\austin-web\target\austin-web-0.0.1-SNAPSHOT.jar --server.address=127.0.0.1 --server.port=0 --spring.profiles.active=default --rss.kafka.enabled=false` 起独立 JAR。看到启动和随机回环端口后验证最小 HTTP 响应，并停止此进程。默认 JAR 启动不等同于自动消费；四例由上面的验收运行器驱动。

Windows 上，历史自有 Kafka 测试目录的 checkpoint 可能带 ReadOnly，导致 Maven clean 停止。先核实历史实例确已退出、文件可独占打开、每级目录均不是重解析点，并保留验收证据。只有已确认归属、处于 `austin-web/target/ch07/<UUID>/meta/__cluster_metadata-0/` 的具体只读 checkpoint，才可按受控恢复批准逐个解除 ReadOnly 后重跑原 clean；不可对整棵目录递归改属性或清除共享数据。此恢复不在日常演示脚本执行。
