# ADR 0002：任务历史落 MySQL 旁路存储

- 状态：已采纳（2026-11-11）
- 关联：ADR 0001「应用配置以 YAML 为唯一来源」、`docs/dependency-policy.md`、`migrations/0001_create_queue_task_history.sql`
- 涉及代码：`internal/config`、`internal/application/port`、`internal/adapter/outbound/mysql`、`internal/adapter/inbound/worker`、`cmd/dms-queue`

## 背景

任务执行结果此前只存在于 Redis 的瞬时状态：成功任务执行完立即从 Redis 删除，`asynq:{queue}:completed` 为空，运维与业务方无法按 `task_id` 追溯成功记录。失败任务虽然会进入 dead（archived）并保留一段时间，但其状态仍随 Asynq 的清理策略变化，不能作为长期查询来源。

平台需要一份「每次终态一行」的历史记录，支持按 `task_id` 查询成功与最终失败结果，同时不能因为历史库故障改变任务本身的结果，也不能把 MySQL 变成 Worker 启动或消费的前置条件。

## 决策

1. **MySQL 只承担任务历史旁路**。新增表 `queue_task_history`，只由 Worker 在终态写入；不替代 Asynq 的 pending/retry/dead，也不替代现有两套 Redis 幂等存储。成功终态与最终失败终态在同一位置写入；中间重试不写历史。
2. **六边形边界**：Application 层只定义 `port.TaskHistory` 与 `port.TaskHistoryRecord`；`database/sql` 与 `github.com/go-sql-driver/mysql` 只出现在 `internal/adapter/outbound/mysql`；依赖装配只在 `cmd/dms-queue`。Domain/Application 不感知 MySQL。
3. **写入语义为 best-effort**：
   - 终态钩子位于 Worker 适配器（`internal/adapter/inbound/worker`），与任务结果解耦；MySQL 任何错误只输出 WARN，任务仍按成功/失败原语义返回。
   - 写入使用 `context.WithoutCancel(ctx)` 派生独立 2s 超时，任务因超时被取消后仍能落库。
   - 日志只包含 `task_id`、`task_type`、`queue` 与错误摘要，不输出 DSN、密码或 `data`。
4. **MySQL 不进入 readiness**：`/readyz` 仍只检查 Redis；MySQL 启动时不可达只输出一次 WARN 并禁用历史写入，Worker 正常启动与消费。
5. **配置遵循 ADR 0001**：`configs/config.yaml` 为唯一来源，新增可选 `mysql` 节；整节缺失即禁用历史并输出一次 WARN；敏感值只通过不入库的 YAML 或 Secret 只读挂载注入，不实现环境变量覆盖，也不提交到 Git。
6. **DDL 与应用权限分离**：表结构只由仓库内 `migrations/0001_create_queue_task_history.sql` 与 `migrations/0002_add_queue_task_history_error_message.sql` 提供，由运维人工执行；应用账号只需该表的 `SELECT`/`INSERT`/`UPDATE`/`DELETE` 权限（`DELETE` 用于过期清理），不需要 `CREATE`/`ALTER`/`DROP`。不引入 ORM 与自动迁移框架。
7. **`task_id` 唯一 + UPSERT**：历史表以 `task_id` 为唯一键，重复写入用 `INSERT ... ON DUPLICATE KEY UPDATE` 覆盖为最后一次终态，重复消费不产生重复行。
8. **`data` 原样存 JSON，单条上限 64KB**：超过 65536 字节时 `data` 置 `NULL`、`data_truncated = 1` 并输出 WARN；不因载荷过大改变任务结果。
9. **最终失败判定与原因**：
   - 永久错误（未注册类型、信封非法、Handler 未注入、`PermanentError`）立即写 `failed`；可恢复错误仅在 Asynq 不再重试（`retry_count >= asynq.GetMaxRetry`，不可用时回退注册表 `MaxRetry`，含超时耗尽）时写 `failed`。
   - `error_message` 入库前截断到 1024 字节并保证 UTF-8 有效，对 `password/passwd/token/secret/authorization/cookie/api_key` 形式的键值脱敏为 `***`。
   - 中间重试不产生历史行；成功记录不写 `error_message`（`NULL`）。
10. **保留 90 天与每日批量清理**：
   - 保留窗口 `mysql.retention` 默认 `2160h`（90 天）；删除条件固定为 `completed_at < now - retention`，使用现有 `idx_queue_task_history_completed_at`。
   - 清理编排在 Application 用例（`CleanupTaskHistory`），端口只暴露 `TaskHistoryMaintenance.DeleteExpired(ctx, before, batchSize)`；MySQL 适配器（`internal/adapter/outbound/mysql`）只负责 `DELETE ... ORDER BY completed_at LIMIT ?`，Worker 入站适配器不执行 SQL。
   - 每批一条短 DELETE（自动提交），命中满批继续下一批，不足一批或 ctx 取消即结束；不开跨批长事务、不做全表锁。
   - 调度：Worker 启动即清理一次，之后按 `mysql.cleanup_interval`（默认 24h）周期执行；随进程 ctx 取消退出，`runWorker` 在返回前等待清理 goroutine 结束。
   - 失败语义：任何一批失败只输出 WARN 并结束本轮，下一周期重试；进程关闭导致的 ctx 取消记录为 INFO `cancelled`，不误报为 WARN；不退出 Worker、不影响任务执行与历史写入。
   - 多副本安全：多个 Worker 并行清理不报错；已删除行对另一方表现为 0 行，不产生重复副作用。
   - 清理只针对 `queue_task_history`，不触碰 Redis/Asynq 的 pending/retry/dead 保留策略。

## 表结构

```sql
CREATE TABLE IF NOT EXISTS queue_task_history (
    id             BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    task_id        VARCHAR(64)  NOT NULL,
    task_type      VARCHAR(64)  NOT NULL,
    queue          VARCHAR(64)  NOT NULL,
    producer_id    VARCHAR(64)  NOT NULL DEFAULT '',
    correlation_id VARCHAR(128) NOT NULL DEFAULT '',
    retry_count    INT          NOT NULL DEFAULT 0,
    status         VARCHAR(16)  NOT NULL,
    started_at     DATETIME(3)  NOT NULL,
    completed_at   DATETIME(3)  NOT NULL,
    duration_ms    BIGINT       NOT NULL DEFAULT 0,
    data           JSON         NULL,
    data_truncated TINYINT(1)   NOT NULL DEFAULT 0,
    error_message  VARCHAR(1024) NULL,
    created_at     DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
    updated_at     DATETIME(3)  NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
    PRIMARY KEY (id),
    UNIQUE KEY uk_queue_task_history_task_id (task_id),
    KEY idx_queue_task_history_completed_at (completed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
```

- `error_message` 由 `migrations/0002_add_queue_task_history_error_message.sql` 以 `ALTER TABLE` 追加，只在 `failed` 终态写入；成功记录为 `NULL`。
- `completed_at` 索引用于后续「保留 90 天 + 按批清理」故事，不改变本期写入语义。
- `data` 使用 MySQL `JSON` 类型；`created_at`/`updated_at` 由数据库维护，应用不写。

## 配置

`configs/config.yaml` 新增可选节：

```yaml
mysql:
  host: mysql.example.internal
  port: 3306
  database: dms_queue
  username: dms_queue
  password: change-me
  max_open_conns: 10
  max_idle_conns: 5
  conn_max_lifetime: 1h
  write_timeout: 2s
  retention: 2160h
  cleanup_interval: 24h
  cleanup_batch_size: 1000
```

默认值：`port=3306`、`max_open_conns=10`、`max_idle_conns=5`、`conn_max_lifetime=1h`、`write_timeout=2s`、`retention=2160h`（90 天）、`cleanup_interval=24h`、`cleanup_batch_size=1000`。`host`/`database`/`username` 必填；端口、池大小、时长与批量大小非法时启动失败（保留窗口、清理间隔、批量大小必须大于 0）。`configs/config.example.yaml` 只放占位值。

## 依赖评估（go-sql-driver/mysql）

```text
Dependency: github.com/go-sql-driver/mysql
Version: v1.10.1
Purpose: 任务历史 UPSERT 写入（database/sql 驱动）
Used by: internal/adapter/outbound/mysql（仅此包）
Why this library: MySQL 官方推荐之外的事实标准纯 Go 驱动，兼容 database/sql，无 ORM 与额外抽象
Alternatives considered: GORM/Ent（dependency-policy 明确默认不引入）；手写协议（成本与风险不可接受）
Maintenance / compatibility: 维护活跃，Go 1.27 构建通过；API 稳定（Config/Connector/ExecContext）
License: MIT
Known security concerns: 暂无已知高危；govulncheck 由 CI 执行
Transitive dependency impact: 新增 filippo.io/edwards25519（认证协议依赖）
Removal or replacement plan: 若未来引入统一数据访问层，需先提出 ADR，不在本故事范围
```

## 后果

正面：

- 成功与最终失败都有可长期查询的 `task_id` 维度记录，不再依赖 Redis 的短暂状态。
- 历史表按 90 天保留并按批清理，长期运行不会无限膨胀；单批短语句避免长事务锁表，多副本并行清理安全。
- 历史写入与任务结果彻底解耦，MySQL 故障不会把成功任务拖成失败，也不会改变失败任务的 dead/返回语义。
- DDL 人工执行 + 最小权限，降低误改表结构与权限过大的风险。

负面与风险：

- 多了一套需要运维的存储与账号；数据库不可达期间的历史会永久缺失（best-effort，不补录、不重试历史写入）。
- 终态钩子位于 Worker 内，Worker 崩溃在「任务完成」与「历史写入」之间的时间窗会导致该条历史缺失。
- `data` 可能包含收件人、URL 等业务数据，且按 2026-11-11 用户决策保持原样入库（不脱敏）；历史表本身需要按业务数据等级管理访问权限（见 D-019）。
- `error_message` 的脱敏基于「敏感键名 + 分隔符」模式，能覆盖常见 `key=value`/JSON/Authorization 形式，但无法保证识别任意自由文本中的秘密；因此任务错误信息仍不应主动拼接敏感值。
- UPSERT 使用 `VALUES()` 语法：MySQL 8.0.20 起标记为 deprecated（仍可用）。未来大版本移除时需改为 `INSERT ... AS new` 别名语法。

## 迁移与回滚

- 上线前由运维在目标库依次执行 `migrations/0001_create_queue_task_history.sql` 与 `migrations/0002_add_queue_task_history_error_message.sql`，并创建只有该表读写权限的账号。0002 只新增可空列，对既有数据与 5.1 成功写入无破坏性影响。
- 回滚时先移除 `configs/config.yaml` 的 `mysql` 节（历史立即禁用、进程正常启动），再按需停用账号；表与 `error_message` 列可保留，不影响队列与任务执行。若必须回退列，需人工执行 DDL 并确认无查询依赖。
- 本期不提供历史数据回填；上线前结束的任务不补录。
