# 本地 Mock 消费：积压、重放和失败隔离

这是一次性破坏性场景的**隔离测试**。脚本自己启动新的本机 Kafka 和两个 Redis，在临时目录随机选择端口；不会重启或修改现有环境，不连接真实邮件或飞书。负责消费、投递判定和追踪投影的是应用进程，不是脚本模拟的消费者。此场景不涉及管理表，数据库用内存 H2，不替代 MySQL、XXL-JOB 和浏览器联调。

Linux，Java 17+、Python 3、可执行的 Kafka 4.x 二进制分发（支持静态 KRaft voters）、Redis 7.x 的 redis-server / redis-cli。先构建仓库主应用，再运行：

```bash
mvn -pl austin-web -am package -DskipTests
JAR=$(find austin-web/target -maxdepth 1 -name '*.jar' ! -name '*-sources.jar' ! -name '*-javadoc.jar' | head -1)
python3 scripts/check-mock-recovery.py --jar "$JAR" \
  --kafka-home /opt/kafka --redis-bin /usr/bin --per-lane 8
```

脚本相继断言：

1. 只启 API，不启消费器和投影；实时、汇总各 8 条经 HTTP 202 排队，尚无 Mock 终态。
2. 重启为显式开启 Mock 的实例，两个独立业务组均追平，全部 16 个 ID 各出现 1 次 MOCK_ACCEPTED；Redis 中能查到由真实追踪投影产生的记录。
3. 重放 1 个已受理 ID，出现 COMPLETED_REPLAY，没有第二次渠道受理；实时组位点与日志末端均为 9。
4. 切到明确失败的 Mock 适配器，只给实时组再投 1 条。HTTP 202 后出现 FAILED，不出现 MOCK_ACCEPTED；实时工作线程停止且 Kafka 已提交位点不动，积压为 1；汇总线程仍在轮询。

“重启到追踪齐全”包括启动及观测开销，仅描述这一次小规模故障恢复。不可换算吞吐上限、外部渠道可靠性、持久化宕机恢复率或客户端 P99。脚本不读取/提供真实渠道凭据。标准输出为 JSON，任何断言失败都以非零状态退出。

本地 Mock 运行时的异步追踪队列默认容纳 4096 个**事件**（不是 4096 条消息）；可用 `rss.push.mock-runtime.trace-queue-capacity` 调整到 1..65536。其他部署仍固定为 256。队列满或发布失败只计为追踪事件丢弃，不改变业务消费结果。`GET /api/manage/mock-runtime` 的 `traceQueueCapacity` 和 `tracePublisher.queued/confirmed/dropped` 可用于比较同一进程压测前后差值；`confirmed` 是 Kafka 确认的事件数，不是渠道受理数、Redis 投影数或邮件到达数。
