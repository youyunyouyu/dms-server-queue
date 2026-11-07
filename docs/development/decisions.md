# 开发决策记录

本文件记录 epic 平台基线（1.1–1.9）期间做出的、未单独立项为 ADR 但影响后续实现的决策。需要正式修订架构基线（AD-x）的变更以 `docs/adr/` 下的 ADR 为准，本文件只做索引与补充。

## 2026-11-07

### D-001：应用配置以 `configs/config.yaml` 为唯一来源

- 相关 ADR：`docs/adr/0001-config-source-yaml.md`
- 修订：AD-8、AD-4、AD-13
- 摘要：gateway 与 worker 只读 `configs/config.yaml`，不实现 `DMS_QUEUE_*` 环境变量对应用配置的覆盖；`DMS_QUEUE_` 前缀仅用于部署编排变量（镜像 tag、监控绑定）与 Asynqmon 等第三方容器参数。Asynqmon 因无法读取 YAML，继续使用 `DMS_QUEUE_REDIS_ADDR`/`PASSWORD`/`DB`，部署时人工核对与 YAML 一致。
- 理由：避免应用配置出现两个来源导致漂移；Asynqmon 是第三方镜像，单列例外。

### D-002：Gateway 健康端点骨架并入故事 1.2

- 原计划：故事 1.2 只交付镜像与三容器，故事 1.4 交付 gateway 健康端点。
- 实际：1.2 的三容器验收需要 gateway 容器进入 healthy，因此 `/healthz`（恒 200）与 `/readyz`（go-redis PING，1s 超时失败 503）随 1.2 一并实现；故事 1.4 只补票务文件与断路验收，无生产代码变更。
- 影响：go-redis 升为直接依赖（仅 gateway `/readyz` 使用，Worker 不经 go-redis 直连 Redis）。

### D-003：Asynqmon 移除 `--read-only`

- 相关 ADR：`docs/adr/0001-config-source-yaml.md`（修订 AD-13）
- 摘要：`hibiken/asynqmon:0.7.2` 启动参数不再传 `--read-only`，允许对 dead 任务执行重试与删除。
- 理由：epic R3 要求 dead 任务可手动重试或删除，`--read-only` 与该验收目标冲突。
- 安全约束：管理面仍只经内网/VPN/反代认证可达，不暴露公网；重试/删除属于写操作，运维文档已明确操作规范。

### D-004：Asynqmon 0.7.2 不支持 ACL username

- 摘要：Compose 不传 `--redis-username`，也不提供 `DMS_QUEUE_REDIS_USERNAME` 变量。
- 理由：`hibiken/asynqmon:0.7.2` 只识别 `--redis-addr`/`--redis-password`/`--redis-db`，传 username 会导致启动失败。启用 ACL username 的 Redis 需改用 `--redis-url` 或升级镜像。
- 文档：`.env.example`、`README.md`、`deployments/docker/README.md` 均已注明该限制。

### D-005：Worker 优雅关闭复用 Asynq `ShutdownTimeout`

- 摘要：Worker 收到 SIGTERM/SIGINT 后调用 `asynq.Server.Shutdown()`，等待时长由 `worker.shutdown_timeout`（默认 30s）经 `asynq.Config.ShutdownTimeout` 控制；不自建计时器。
- 日志序列：停止接收 → 等待 N 个任务（`in_flight` 快照）→ 退出；超时后若仍有在途任务，额外输出 warn 但不改变退出码。
- 理由：Asynq 已提供停止拉取 + 等待在途任务的原语，自建计时器会与 Asynq 内部等待重叠。

### D-006：集成测试默认由 Testcontainers 自启一次性 Redis

- 摘要：`internal/adapter/inbound/worker/worker_integration_test.go`（`//go:build integration`）的 `TestMain` 默认用 Testcontainers 启动 `redis:7-alpine`；设置 `DMS_QUEUE_TEST_REDIS_ADDR` 时复用外部提供的一次性 Redis，CI 使用 GitLab `redis:7-alpine` 服务。
- 理由：`go test ./...` 默认不启动容器，不依赖外部长期运行的 Redis；CI 不使用 dind，通过服务别名连接。

### D-007：Go 版本统一为 1.27.3

- 摘要：`go.mod` 的 `go` 指令为 1.27.0（最低语言版本），CI 与 Dockerfile 构建镜像固定 `golang:1.27.3`。
- 理由：`golang:1.27.4-alpine` 在构建时不可用，按 epic Assumption 统一降级到可用 patch 版本；本地、CI、镜像三处保持一致。

### D-008：验收脚本的断路验证使用一次性临时容器

- 摘要：`scripts/verify-baseline`（故事 1.9）验证 `/readyz` 断路 503 时，不停止真实/共享 Redis，而是启动一个挂载「不可达 Redis 地址（127.0.0.1:63979）」临时配置的一次性 gateway 容器；Redis DB 隔离检查对共享实例只读 SCAN，不写、不停、不清空。
- 理由：epic Done when 要求断路验收，但共享 Redis 可能同时承载其他业务；任何停写操作都有不可接受的风险，一次性容器可达到同等证据强度。
- 附带发现：Asynqmon 0.7.2 的按状态任务端点为 `/api/queues/{q}/completed_tasks`（`tasks?state=` 落到 SPA 页面）；asynq 默认 Retention=0 不保留已完成任务，completed 列表恒为空，故用队列日累计计数 `succeeded≥1` 作为任务处理可见性的机器证据。
