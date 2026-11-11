## 存储位置

消息（任务）全部保存在 **Redis** 中，配置见 [config.yaml](file:///e:/code/dms-server-queue/configs/config.yaml#L6-L10)：

- 地址：`192.168.10.120:6001`
- DB：`5`
- 实际写入由 [client.go](file:///e:/code/dms-server-queue/internal/adapter/outbound/asynq/client.go#L69-L82) 的 Asynq 客户端完成

Asynq 的 key 结构为 `asynq:{<queue>}:*`，队列有 `critical`、`default`、`low` 三个：

| Key | 内容 |
|---|---|
| `asynq:{q}:t:<task_id>` | 完整任务消息（含 JSON 信封、payload、重试信息） |
| `asynq:{q}:pending` | 待消费任务 ID 列表 |
| `asynq:{q}:active` | 正在执行的任务 |
| `asynq:{q}:scheduled` | 延迟任务（`ProcessIn`） |
| `asynq:{q}:retry` | 等待重试的任务 |
| `asynq:{q}:archived` | 重试耗尽/永久失败的任务（dead） |
| `asynq:{q}:completed` | 成功且设置了保留期的任务 |

另外还有业务侧的 Redis 幂等记录（不含消息正文）：

- `dmsq:idem:{producer}:{task_type}:{key}`：投递幂等，默认保留 **5 分钟**
- `dmsq:biz:{business_id}`：email/http 业务幂等，默认保留 **24 小时**

## 保留时长

当前 [worker.go](file:///e:/code/dms-server-queue/internal/adapter/inbound/worker/worker.go#L37-L42) 和 [client.go](file:///e:/code/dms-server-queue/internal/adapter/outbound/asynq/client.go#L69-L73) 都**没有设置 `Retention`**，因此：

- **成功任务**：执行完立即从 Redis 删除，`completed` 列表为空，不保留历史记录（这与 [decisions.md](file:///e:/code/dms-server-queue/docs/development/decisions.md#L53) 的记录一致）。
- **待消费/延迟/执行中的任务**：一直保留，直到被消费；没有固定过期时间。
- **失败重试**：按指数退避重试，内置任务 `MaxRetry` 为 5（[registry.go](file:///e:/code/dms-server-queue/internal/domain/task/registry.go#L63-L93)）。
- **最终失败（archived/dead）**：保留 **90 天**，每个队列最多 **10,000 条**，超出后按时间/SIZE 淘汰。
- **队列日统计计数**：保留 **90 天**。

如果需要保留成功任务记录，可在投递时加 `asynq.Retention(d)`（保存到 `completed` 集合，按该 TTL 清理），或在 Asynqmon 中查看 dead 任务；目前配置文件中没有对应的可调项。