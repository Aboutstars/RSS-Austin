# 定时群发：只恢复原执行，不要把「重新触发」当作重试

每次 XXL 执行的日志 ID 与任务 ID 一起构成批次键（例如 `xxl-11-32`）。在发送任何一行前，服务用同一笔本地事务保存最多 1,000 行的接收者、已渲染正文、稳定消息 ID 和行号。对同一批次再次回调时，先前已认领或已提交的行不会重新发送。模板撤回、删除会取消未发的待处理消息，不会撤回已进入 Kafka 的消息。

- `GET /api/manage/templates/{id}/runs?limit=20`：最近批次。
- `GET /api/manage/templates/{id}/runs/{runKey}`：逐行查看 `messageId`、状态和尝试次数。单条消息的渠道受理仍以原部署的消息追踪为准。
- `POST /api/manage/templates/{id}/runs/{runKey}/resume`：仅处理原快照中未认领的 `READY` 行。
- `POST /api/manage/templates/{id}/runs/{runKey}/rows/{rowNo}/retry`：仅 `REJECTED` 可显式重试，保留原消息 ID 与渲染内容；`UNKNOWN`、`SUBMITTING`、已受理等返回 409。
- `POST /api/manage/recovery/stale-submissions`：每次最多将 100 个认领超过 5 分钟的 `SUBMITTING` 标为 `UNKNOWN`，不自动重发。应结合业务 Kafka/Redis 追踪核对。升级前没有认领时间的历史记录不自动推测为失败。
- 点击 Admin 「执行一次」或手工在 Admin 重跑失败日志，将产生**新的执行日志 ID**，视为新的业务群发，不是恢复制定的批次。保持 XXL 自带的整批失败重试次数为 0（管理台创建/更新模板会设置为 0）；若手工更改则无法保证不同执行日志之间不重复。恢复请使用以上按批次/明细接口。发生故障时保留归档以便排查。

## 调度中心对账

`GET /api/manage/recovery/schedules` 每次对比**该执行器组下的模板分发任务**和数据库的模板关联。不检查其他执行器或 RSS 抓取等独立任务。返回差异列表，无差异为 `[]`，Admin 不可达返回 503（不是“健康”）。支持发现未绑定模板、引用丢失、执行参数指向不同模板及远端孤儿任务。

`POST /api/manage/recovery/schedules/{templateId}/bind/{jobId}` 是人工确认后的非破坏性修复：只绑定唯一一个执行参数与模板一致、未被其他本地模板引用的现有任务；若旧绑定仍指向已存在的不同任务则拒绝。成功 204、证据不足 409。此操作不修改远端，不启动、停止、创建或删除任务。多余远端任务请先在 Admin 人工确认归属。
