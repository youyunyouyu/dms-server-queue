# Development Handoff

> 最后更新：2026-11-12。依据仓库实际代码与 BMAD 票务状态更新：epic-platform-baseline、epic-gateway-delivery、epic-worker-execution、epic-first-task-types 已全部关闭（含预发 hitl）；epic-task-history 故事 1–5 全部 `done`，5.5 预发 hitl PASS=44；剩余生产发布后复验与 verify-gateway/verify-worker 回归。
>
> 效率约定见 `docs/development/agent-efficiency.md`，本文件不重复。

## Project
dms-server-queue — 独立异步任务平台：为现有 PHP EasySwoole `dms-server` 提供任务投递入口，由独立 Worker 执行任务，实现业务解耦。

## Architecture
- 语言：Go 1.27.0，六边形架构（Ports & Adapters），装配仅在 `cmd/dms-queue`
- 队列与执行：Redis（复用现有实例，独立 DB 5）+ Asynq v0.26.0
- 监控：Asynqmon 0.7.2 + Nginx（nginx-unprivileged 1.27.3-alpine）Basic Auth 反代
- 日志：Zap v1.27.1 JSON；核心仅依赖最小 `Logger` 端口（`internal/application/port/logger.go`），无 `log/slog` 残留
- 配置：`configs/config.yaml` 为唯一应用配置源（ADR 0001，修订 AD-8/AD-4/AD-13）
- 部署：Docker Compose — gateway / worker / asynqmon（+ asynqmon-proxy），镜像 tag = commit SHA
- 直接依赖：asynq、go-redis v9.14.1（/readyz 探测 + 幂等存储）、zap、yaml.v3、gin v1.12.0（Gateway HTTP）、golang.org/x/time v0.14.0（限流）、testcontainers-go v0.45.0（仅集成测试）

## Current Epic
epic-first-task-types（首发任务类型 email:send 与 http:post）— 2026-11-10 全部完成并验收
- epic 票面：`_bmad-output/initiative-queue-platform/tickets/epic-first-task-types/epic-first-task-types.md`
- **当前 tickets.toml**：`_bmad-output/initiative-queue-platform/tickets/epic-first-task-types/tickets/tickets.toml`（故事 4.1–4.5；顶层汇总树 `_bmad-output/initiative-queue-platform/tickets/tickets.toml`）
- 故事划分：4.1 出站基础设施（配置 + Domain Payload + 端口 + SSRF + Registry）→ 4.2 email:send（SMTP 适配器 + Handler + 测试 + 装配）→ 4.3 http:post（HTTP 适配器 + SSRF 集成 + Handler + 测试 + 装配）→ 4.4 Refactor sweep + D-017 + 契约文档 v2 + 配置示例 → 4.5 scripts/verify-email-http + 预发 hitl
- 规划期决策：SSRF 属安全业务规则放 Domain（`task.SSRFCheck`）；错误翻译留在 Handler，Adapter 只返回普通 error；两套幂等隔离（Gateway `dmsq:idem:` 5m 保存 TaskResult / 业务 `dmsq:biz:` 24h 仅布尔）；Handler 顺序固定为「decode → payload 校验 → SSRF → 业务幂等 → 出站 → 分类」

## Completed Stories（epic-platform-baseline，2026-11-09 全部 done）

### Story 1.1 走通骨架：system:ping 端到端（story-system-ping）
- `cmd/dms-queue`：`worker` / `enqueue-ping` 子命令（`gateway` 子命令随 1.2 加入）；无参/未知命令打印用法并非零退出
- `internal/domain/task`：信封 `{schema_version, producer_id, correlation_id, idempotency_key, data}` + 任务类型注册表（首条 `system:ping`）；`data:null` 被显式拒绝
- `internal/adapter/outbound/asynq` / `internal/adapter/inbound/worker`：唯一接触 Asynq 的适配器；Worker 日志含 `task_id`/`task_type`/`queue`/`producer_id`/`correlation_id`/耗时
- 删除旧 `internal/{queue,consumer,handler}`；新增 `scripts/enqueue-ping.ps1`
- 注：配置在实现时落成强类型 YAML，后由 ADR 0001 追认为唯一来源（与票面 DMS_QUEUE_ env 方案不同，以 ADR 为准）

### Story 1.2 镜像与三容器部署（story-untitled-plan）
- 多阶段非 root 镜像，tag 取 `DMS_QUEUE_IMAGE_TAG`（部署传入 commit SHA），缺失时 Compose 拒绝启动
- Compose 三容器 + 真实健康检查；`configs/config.yaml` 不进构建上下文（.dockerignore）
- gateway 最小骨架并入本故事：标准库 net/http 提供 `/healthz`（恒 200）与 `/readyz`（Redis PING 失败 503），go-redis 升为直接依赖 —— 原 1.4 的实现部分已提前完成
- 提交 `docs/adr/0001-config-source-yaml.md`：修订 AD-8/AD-4/AD-13；Asynqmon 移除 `--read-only`（为 1.3 的 dead 任务重试/删除让路）

### Story 1.3 Asynqmon 内网访问与反代认证（story-asynqmon-plan）
- 新增 `asynqmon-proxy`（固定 nginx-unprivileged:1.27.3-alpine，非 root）+ `deployments/docker/nginx/default.conf`（全路径 Basic Auth）
- Asynqmon 取消宿主机端口，仅 `expose: 8080`；监控端口默认绑 `127.0.0.1:8091`，可用 `DMS_QUEUE_MONITOR_BIND` 调整
- `scripts/gen-monitor-auth.ps1` 生成 htpasswd（bcrypt、不入库、不进镜像）；Makefile 增加 `monitor-auth`

### Story 1.4 Gateway 健康端点（story-gateway-plan，2026-11-07 验收）
- 实现随 1.2 合入（`internal/adapter/inbound/http/`、`gateway` 子命令），本票只补票务文件与断路验收，无生产代码变更
- 实测：Redis 可达时 `/readyz` 200（0.012s）；停止后 `/readyz` 503（0.076s）且 `/healthz` 200；Redis 从未可达时同样 503/200；warn 日志只含连接失败摘要
- 验收用临时目录占位配置 + 一次性 `redis:7-alpine`（端口 6399），共享 Redis 未受影响；证据见 `story-gateway-plan.md` 的 Verification

### Story 1.5 Worker 优雅关闭（story-worker-shutdown）
- `internal/adapter/inbound/worker`：新增 `taskServer` 最小接口与 `atomic.Int64` 在途计数；`Run` 收到信号后按「停止接收 → 等待 N 个任务 → 退出」输出三阶段日志
- 等待仍由 Asynq `Config.ShutdownTimeout`（30s）负责，不自建计时器；超时后若仍有任务，额外输出 warn
- 测试：fake server 覆盖日志顺序、`in_flight` 快照、启动失败与并发计数归零；真实 SIGTERM 在 Linux 容器用 `docker stop` 验收（空转与 200 条 ping 两种场景），退出码均为 0，证据见 `story-worker-shutdown-plan.md`

### Story 1.6 真实 Redis 集成测试基线（story-redis-integration）
- 新增 `internal/adapter/inbound/worker/worker_integration_test.go`（`//go:build integration`）：`TestMain` 默认用 Testcontainers 启动一次性 `redis:7-alpine`，设置 `DMS_QUEUE_TEST_REDIS_ADDR` 时复用它处提供的一次性 Redis
- 覆盖两条真实链路：`asynqadapter.Client.EnqueuePing` → 真实 Worker → `task completed` 基线字段；非法 ping 首次失败进入 retry 后经 `Inspector.RunTask` 立即重跑，第二次 `retry_count=1`，最终 archived（`MaxRetry=1`）
- 新增直接依赖 `github.com/testcontainers/testcontainers-go v0.45.0`（仅集成测试使用）；默认 `go test ./...` 不启动容器
- 实测：`go test -tags integration ./...` 全 ok；外部地址模式（临时 `redis:7-alpine` + 环境变量）同样通过；证据见 `story-redis-integration-plan.md`

### Story 1.7 CI 五阶段流水线（story-ci-pipeline，2026-11-07 验收）
- 重写 `.gitlab-ci.yml`：固定顺序 `lint → test → govulncheck → integration → build`，由 `stages` 保证顺序
- lint：`gofmt -l .`（空为通过）+ `go vet ./...` + `go build ./...`；test：`go test -race ./...`
- govulncheck：`go run golang.org/x/vuln/cmd/govulncheck@v1.9.0 ./...`，版本固定避免 latest 漂移
- integration：GitLab `redis:7-alpine` 服务 + `DMS_QUEUE_TEST_REDIS_ADDR=redis:6379`，`before_script` 轮询端口就绪后跑 `go test -tags integration ./...`，不启动 Testcontainers/dind
- build：`docker build --build-arg VERSION=$CI_COMMIT_SHA -t dms-server-queue:$CI_COMMIT_SHA .`，tag 与 OCI 版本均为完整 commit SHA；仅 main/develop 与 MR 执行
- 本地验证：gofmt/vet/build/test 全 ok；govulncheck v1.9.0 报告 No vulnerabilities found；集成测试（Testcontainers 与外部地址两种模式）均通过；证据见 `story-ci-pipeline-plan.md`

### Story 1.8 Refactor sweep（story-8，2026-11-07 验收）
- 核对 1.1–1.7 各 plan 的 Review Triage Log，区分已修复/未修复项
- 补记 `docs/development/decisions.md`（D-001 ~ D-007）：ADR 0001 索引、gateway 骨架并入 1.2、Asynqmon 去 `--read-only`、0.7.2 不支持 ACL username、Worker 关闭复用 Asynq `ShutdownTimeout`、集成测试 Testcontainers、Go 版本 1.27.3
- 删除过期 `docs/部署.md`（故事 1.2 实施前的差距分析，含错误的 `--redis-username` 建议与已解决的差距项；无任何文件引用）
- 已在 1.2/1.3 修复的项（README `.env` 指引、`DMS_QUEUE_REDIS_USERNAME` 残留、Asynqmon `--read-only`、ADR 修订 AD-4/AD-13）逐项核对确认一致，不重复处理
- 验证：`gofmt -w .`、`go vet ./...`、`go build ./...`、`go test ./...` 全通过；无 TODO/FIXME、无旧脚手架引用、无 `log/slog` 残留

### Story 1.9 端到端验收套件 scripts/verify-baseline（story-9，2026-11-07 验收）
- 新增 `scripts/verify-baseline`（bash 3.2+ 兼容，不依赖 jq）：8 节共 39 项自动化检查覆盖 epic Done when —— 前置文件/命令、四容器 healthy + 非 root + 镜像 tag 与 OCI revision = commit SHA、asynqmon 无宿主机端口、`/healthz` 恒 200、`/readyz` 可达 200 与断路 503（一次性临时 gateway 容器，不碰真实 Redis）、ping 往返 + 日志基线字段 + correlation_id 贯通、全量容器日志密钥检索、Redis DB 隔离只读 SCAN、反代 401/认证 200/Asynqmon API、worker SIGTERM 三阶段 + 退出码 0 + 自动恢复 healthy、domain/application 依赖方向静态断言
- 修正点：Asynqmon 0.7.2 按状态任务端点为 `/api/queues/{q}/completed_tasks`（`tasks?state=` 会落到 SPA）；新增 `succeeded≥1` 队列计数与 worker 完成日志互证
- `Makefile` 增加 `verify-baseline` 目标；`README.md` Compose 部署 Verify 小节追加第 6 步指引
- 本地实测三次（一次性 `redis:7-alpine` + 临时 htpasswd）：带凭据 39 PASS/0 FAIL/3 SKIP；无凭据 35/0/4 且退出码 0；现场已完整恢复，证据见 `story-9-plan.md` 的 Verification
- hitl 待办：预发验收时浏览器人工确认 Asynqmon 页面可见 ping 任务与 worker 心跳

## Completed Stories（epic-gateway-delivery）

### Story 2.1 Gateway 投递薄路径 tracer（story-tracer，2026-11-09 built）
- 新增直接依赖 `github.com/gin-gonic/gin v1.12.0`；Gin 接管 gateway 全部路由，`/healthz` `/readyz` 从 stdlib `http.ServeMux` 迁移到 Gin，删除双路由。
- `internal/application/port/task_publisher.go`：新增 `TaskPublisher` 端口（`EnqueueTask(ctx, TaskRequest) (TaskResult, error)`），请求含 task_type/producer_id/correlation_id/idempotency_key/queue/data。
- `internal/application/usecase/enqueue_task.go`：`EnqueueTask` 用例，校验任务类型已注册、空 correlation_id 时自动生成、调用发布端口并 `%w` 包装错误。
- `internal/config/config.go`：`GatewayConfig.Auth.Producers[]`（id/key_sha256/active），启动校验 id 非空唯一、key_sha256 为 64 位小写十六进制、至少一个 active；`configs/config.example.yaml` 增补示例。
- `internal/adapter/outbound/asynq/client.go`：泛化 `EnqueuePing` → `EnqueueTask` 实现 `TaskPublisher`；`EnqueuePing` 改为调用 `EnqueueTask` 的薄包装。
- `internal/adapter/inbound/http/`：`auth.go`（SHA-256 + 常量时间比较，401 缺 key/无效、403 id 不匹配）、`handler.go`（`POST /v1/tasks` → 202）、`health.go` 改为 Gin 路由装配 + 访问日志中间件（含 task_type/producer_id/correlation_id/status/elapsed_ms）。
- `cmd/dms-queue/main.go`：`runGateway` 装配 publisher + use case + Gin server。
- 测试：httptest 覆盖 202、auth happy path、401/403、健康端点；用例单测覆盖 correlation_id 生成、未注册类型拒绝、错误包装。
- 端到端：一次性 redis:7-alpine 上 curl 投递 system:ping 得 202 + task_id，worker `task completed` 日志与 gateway 访问日志的 task_id/producer_id/correlation_id 完全一致；Key 明文未入日志。证据见 `story-tracer-plan.md` 的 Verification。

### Story 2.2 投递校验与错误契约（story-validation，2026-11-09 built）
- `internal/domain/task/errors.go`：稳定错误 `ErrTaskTypeNotAllowed`/`ErrQueueNotAllowed`/`ErrInvalidPayload`。
- `internal/domain/task/registry.go`：`Definition` 增加 `ValidatePayload` 校验器；`system:ping` 校验 data 为 JSON 对象（`ValidatePingPayload`）。
- `internal/config/config.go`：`GatewayConfig.MaxPayloadBytes`（默认 1MB），启动校验 ≥1。
- `internal/application/port/task_publisher.go`：`TaskRequest` 增加 `ScheduleInSeconds`、`MaxRetry`。
- `internal/application/usecase/enqueue_task.go`：校验 task_type→ErrTaskTypeNotAllowed、queue→ErrQueueNotAllowed、payload→ErrInvalidPayload、schedule_in_seconds≥0、max_retry∈[0,100]；新增 `IsTaskTypeNotAllowed`/`IsQueueNotAllowed`/`IsInvalidPayload` 判定函数。
- `internal/adapter/outbound/asynq/client.go`：`ScheduleInSeconds>0` → `asynq.ProcessIn`；`MaxRetry` 非 nil → 覆盖注册表默认值。
- `internal/adapter/inbound/http/`：`errors.go`（统一错误体 `{code,message,request_id}` 与错误码常量）、`request_id.go`（X-Request-ID 头或自动生成，注入 context 与响应头）、`payload_limit.go`（`http.MaxBytesReader`，超限 413）、`handler.go`（错误映射：task_type→TASK_TYPE_NOT_ALLOWED、queue/schedule/max_retry→INVALID_REQUEST、payload→INVALID_PAYLOAD、超限→PAYLOAD_TOO_LARGE）；访问日志增加 request_id。
- 错误码与 addendum E 表一致：400 INVALID_REQUEST/TASK_TYPE_NOT_ALLOWED/INVALID_PAYLOAD、413 PAYLOAD_TOO_LARGE。
- 测试：httptest 覆盖全部错误码、request_id 回显与自动生成、413、schedule/max_retry 传递；用例单测覆盖全部校验分支。
- 端到端：一次性 Redis 上验证所有错误码与 request_id；schedule_in_seconds=60 的任务进入 Redis `asynq:{default}:scheduled` 有序集合；X-Request-ID 响应头正确回显；访问日志每条含 request_id。证据见 `story-validation-plan.md` 的 Verification。

### Story 2.3 认证失败语义与 Key 安全（story-auth，2026-11-09 built）
- `internal/adapter/inbound/http/errors.go`：新增错误码 `AUTH_FAILED`（401）与 `PRODUCER_MISMATCH`（403），与 addendum E 一致。
- `internal/adapter/inbound/http/auth.go`：认证失败统一走 `{code,message,request_id}` 错误体；遍历全部 producer（含 inactive）做常量时间比较，未知 Key 与已吊销 Key 统一 401，绑定不一致 403；失败日志只含 `reason`/`remote_addr`/声明的 `producer_id`，不含 Key 明文或哈希。
- `internal/adapter/inbound/http/health.go`：认证中间件注入 logger。
- `internal/config/config.go`：`parseProducers` 增加重复 `key_sha256` 启动校验（错误含索引与字段名）。
- 测试：httptest 覆盖缺失头、非 Bearer、空 Token、未知 Key、吊销 Key、id 不匹配、多 producer 隔离与日志脱敏；`config_test.go` 覆盖重复哈希启动失败。
- 说明：本故事全部为单元/httptest 与配置加载验证，不依赖 Redis，无需一次性 Redis。证据见 `story-auth-plan.md` 的 Verification。

### Story 2.4 投递速率限制（story-rate-limit，2026-11-09 built）
- `internal/adapter/inbound/http/ratelimit.go`：per-producer 进程内令牌桶（`golang.org/x/time/rate`），Auth 之后按 `producer_id` 限流；超限 429 `RATE_LIMITED` + `Retry-After` 正整数秒，统一错误体含 `request_id`。
- `internal/adapter/inbound/http/errors.go`：新增错误码 `RATE_LIMITED`（429）。
- `internal/config/config.go`：`GatewayRateLimitConfig` 与 `gateway.rate_limit`（`rps`/`burst`），默认 rps=100、burst=rps，负数启动失败。
- `internal/adapter/inbound/http/health.go`：路由装配 AccessLog → MaxBytes → Auth → RateLimit；`NewServer` 增加限流配置参数。
- `cmd/dms-queue/main.go`：装配传入 `cfg.Gateway.RateLimit`；`configs/config.example.yaml` 增加 `rate_limit` 示例。
- `golang.org/x/time v0.14.0` 由间接依赖升为直接依赖。
- 测试：httptest 覆盖超限 429、`Retry-After`、跨 producer 隔离；配置测试覆盖默认值、自定义、burst 回落与负数拒绝。
- 说明：限流为进程内实现，多副本部署时每副本各自限流（epic AD-6 已接受）；本故事验证不依赖 Redis。证据见 `story-rate-limit-plan.md` 的 Verification。

### Story 2.5 投递幂等（story-idempotency，2026-11-09 built）
- `internal/application/port/idempotency_store.go`：新增 `IdempotencyStore` 端口（`Get` / `SaveIfAbsent`），Application 不感知 Redis。
- `internal/application/port/task_publisher.go`：`TaskResult` 增加 JSON 标签，使幂等记录序列化后能还原完全相同的响应体。
- `internal/application/usecase/enqueue_task.go`：按 AD-7 编排 —— 先查缓存（命中直接返回、不重复入队），未命中先 Enqueue，成功后 `SET NX` 写映射；并发写失败方读取胜者结果；Enqueue/存储失败返回 `ErrServiceUnavailable`。
- `internal/adapter/outbound/redis/client.go` / `idempotency_store.go`：共享 go-redis 客户端；Redis key `dmsq:idem:{producer_id}:{task_type}:{key}`，JSON 序列化，`SET NX` + TTL。
- `internal/adapter/inbound/http/`：`errors.go` 新增 `REDIS_UNAVAILABLE`；`handler.go` 把 `IsServiceUnavailable` 映射到 503；`redis.go` 的 pinger 改为复用注入的客户端。
- `internal/config/config.go`：`GatewayIdempotencyConfig`、`gateway.idempotency.ttl`（默认 5m，空值取默认，非法/非正数启动失败）。
- `cmd/dms-queue/main.go`：统一创建 Redis 客户端并注入 pinger 与幂等存储；`configs/config.example.yaml` 增加 `idempotency` 示例。
- 测试：用例幂等命中、写入、并发竞争、Get/Save 失败分支；httptest 覆盖重复投递两次响应体逐字节一致且 publisher 只调用一次、发布失败 503；配置 TTL 默认/自定义/非法拒绝。
- 说明：本故事验证不依赖 Redis；真实 Redis 上「重复只增一条 / TTL 过期后新 task_id」由 2.6 集成测试覆盖。证据见 `story-idempotency-plan.md` 的 Verification。

### Story 2.6 真实 Redis 集成测试（story-gateway-integration，2026-11-09 built）
- 新增 `internal/adapter/inbound/http/gateway_integration_test.go`（`//go:build integration`）：`TestMain` 默认用 Testcontainers 启动一次性 `redis:7-alpine`，设置 `DMS_QUEUE_TEST_REDIS_ADDR` 时复用外部一次性 Redis（与基线 1.6 一致）。
- 按 Composition Root 方式装配真实依赖：共享 go-redis 客户端（pinger + 幂等存储）、Asynq 发布端口、`EnqueueTask` 用例与 Gin 路由；真实 Worker 与 Gateway 共用并发安全日志替身。
- 覆盖契约：202 且 Worker 完成日志字段贯通；幂等重复响应体逐字节一致且 pending 只增 1；TTL=1s 到期后新 task_id 且 pending 增 2；429 + `Retry-After`；413；401 `AUTH_FAILED` / 403 `PRODUCER_MISMATCH`；Redis 不可达 503 `REDIS_UNAVAILABLE`。
- 幂等证据取自 Asynq Inspector 的队列 pending 增量；TTL 证据通过轮询 `dmsq:idem:{producer}:{task_type}:{key}` 消失，未使用固定 sleep；503 用例用本机关闭端口 + 1s 超时隔离发布路径。
- 生产代码无变更；`go test ./...` 默认不启动容器，`go test -tags integration ./...` 全绿。证据见 `story-gateway-integration-plan.md` 的 Verification。

### Story 2.7 契约文档与配置示例（story-contract-docs，2026-11-09 built）
- 新增 `docs/api-contract.md`（v1）：请求头、请求体字段、成功响应字段、统一错误体与 400/401/403/413/429/503 错误码表、限流语义、幂等语义（作用域/Redis key/TTL/先入队后 SETNX）、`system:ping` 任务契约、健康端点、配置摘要、兼容规则，以及「状态码 ↔ 具名测试」映射表。
- 文档以实现与测试为唯一事实来源：请求字段为 `data`（非 PRD 草案的 `payload`），成功响应不含 `enqueued_at`；`Content-Type` 标注为非强制；限流明确为进程内实现与多副本配额放大局限。
- `README.md`：新增 Delivery API 冒烟示例（key 哈希生成 + `curl` 投递 + 幂等说明 + 契约文档链接）；修正 gateway 端口说明、配置示例块（补 `max_payload_bytes`/`rate_limit`/`idempotency`/`auth`）与 Scope。
- `configs/config.example.yaml` 已覆盖 auth/rate_limit/idempotency/max_payload，无需改动；由既有 `TestLoadExampleConfig` 保证可被 `config.Load` 接受（本故事实测 PASS）。
- 生产代码与依赖无变更。证据见 `story-contract-docs-plan.md` 的 Verification。

### Story 2.8 Refactor sweep（story-refactor-sweep，2026-11-09 built）
- `cmd/dms-queue/main.go`：gateway 子命令用法由「启动 HTTP 健康检查服务」更正为「启动 HTTP 健康检查与任务投递服务」。
- `deployments/docker/README.md`：gateway 端口说明补充 `POST /v1/tasks` 仅通过 Compose 网络访问、不发布宿主机端口，移除「投递 API 尚未开放」。
- `docs/architecture.md`：API 契约段落改为指向 `docs/api-contract.md`，不再重复维护契约细节。
- `internal/adapter/inbound/http/errors.go` / `auth.go`：注释与实现一致（错误码引用仓库契约、认证为逐个常量时间比较）。
- `internal/adapter/inbound/http/gateway_integration_test.go`：删除只赋值未读取的 `publisher` 字段。
- 全仓 `*.go` 检索 `TODO|FIXME|HACK|XXX|TEMP|nolint` 无匹配；`os.Getenv`/build tag 仅有文档化的 `DMS_QUEUE_TEST_REDIS_ADDR` 集成测试入口。生产行为零变更，证据见 `story-refactor-sweep-plan.md` 的 Verification。

### Story 2.9 端到端验收套件（story-gateway-acceptance，2026-11-09 built，hitl 待人工）
- 新增 `scripts/verify-gateway`：9 节（前置检查、栈健康、状态码矩阵、幂等重复、短 TTL、投递延迟、429 并发、断路 503、日志脱敏），bash 3.2+ 兼容、不依赖 jq，输出 `[PASS]/[FAIL]/[SKIP]` 并在 FAIL>0 时非零退出；API Key 只经 `DMS_QUEUE_GATEWAY_API_KEY` 传入。
- 探针在目标容器内用 busybox `nc` 发送原始 HTTP/1.1（预发 gateway 不发布宿主机端口；wget 在 4xx/5xx 不写响应体），并用 FIFO 保持 stdin 不 EOF，避免客户端半关闭导致 Go 取消请求 context 的间歇性 503。
- 短 TTL 与断路 503 用一次性 gateway 副本（复制真实配置分别只改 `idempotency.ttl: 2s` 与 `redis.addr: 127.0.0.1:63979`）；共享 Redis 只读，不执行 `docker compose down`。
- `Makefile` 增加 `verify-gateway` 目标，`README.md` 部署 Verify 补充第 7 步；决策记录新增 D-015。
- 本地等价环境（Docker Desktop + 一次性 redis:7-alpine）验证：202/400/401/403/413、幂等同 `task_id`、短 TTL 换新 `task_id`、延迟 0s 且 `correlation_id` 贯通、断路 503 `REDIS_UNAVAILABLE`、日志无 API Key、并发 429 带 `Retry-After` 均 PASS；`bash -n`、gofmt/vet/build/test 全绿。证据见 `story-gateway-acceptance-plan.md` 的 Verification。
- **hitl 未执行**：无预发环境访问权限，故事保持 `status: built`，不标记完成。

## Completed Stories（epic-worker-execution）

### Story 3.1 领域 PermanentError + Worker SkipRetry 翻译 + Handler 接口化（story-worker-errors，2026-11-09 built）
- `internal/domain/task/errors.go`：新增 `ErrPermanentTaskFailure` sentinel、`PermanentError` struct（`errors.Unwrap`）、`NewPermanent(err)` 构造、`IsPermanent(err)` 判定。纯 `errors` 标准库，零框架依赖。
- `internal/domain/task/registry.go`：`Definition` 增加 `Handler TaskHandler`（`func(ctx context.Context, env Envelope) error`）；新增 `RegisterHandler(taskType, handler)` 方法。`NewRegistry()` 的 system:ping 条目 Handler 初始为 nil（装配时注入）。
- `internal/application/handler/ping.go`：**新建** `PingHandler(ctx, Envelope) error`，从旧 Worker 的 `handlePing` 抽离；`json.Unmarshal` 失败包装为 `task.NewPermanent(...)`；application 层，零框架依赖。
- `internal/adapter/inbound/worker/worker.go`：重写 dispatch — 删除旧 switch case 和 `handlePing`，改为 `registry.Lookup` → `definition.Handler(ctx, envelope)`。错误分类：信封 decode/validate 失败、未注册类型、Handler 为 nil、Handler 返回 PermanentError → `asynq.SkipRetry`；其他 error 原样返回。ServeMux 用 `mux.Use()` middleware 接管未匹配类型（`mux.Handler(task)` 返回空 pattern 时调 `w.handle` 兜底 → PermanentError → SkipRetry）。
- `cmd/dms-queue/main.go`：`registry.RegisterHandler(task.TypeSystemPing, handler.PingHandler)`。
- 单元测试（`worker_test.go`）：全部重写为使用 `task.NewRegistry() + RegisterHandler`；新增 4 个 Permanent/SkipRetry 测试 + 2 个可恢复错误测试；回归测试保留。
- 集成测试（`worker_integration_test.go`）：新增 `newRegistryWithHandlers()` 辅助函数；新增 2 个测试：`TestUnregisteredTaskTypeGoesDirectlyDeadAgainstRedis` 和 `TestMalformedEnvelopeGoesDirectlyDeadAgainstRedis`；修复 `TestFailedTaskRetriedOnceAgainstRedis`（改用返回普通 error 的临时 handler + `inspector.RunTask`）。
- `gateway_integration_test.go`：两处 `task.NewRegistry()` 加 `RegisterHandler(TypeSystemPing, PingHandler)`（共享 Registry）。
- 已知局限：Handler=nil 也分类为 PermanentError → SkipRetry；绕过 Gateway 直连 asynq.Client Enqueue 时 retry 依赖 Registry 默认 MaxRetry（5）。
- 无新增直接依赖。证据见 `story-worker-errors-plan.md` 的 Verification。

### Story 3.2 Worker context.WithTimeout 安全网 + timeout 集成测试（story-worker-timeout，2026-11-09 built）
- `internal/adapter/inbound/worker/worker.go`：`handle` 内在调用 `definition.Handler` 前加 `context.WithTimeout(ctx, definition.Timeout)` 安全网（与 Gateway 侧 `asynq.Timeout` 用同一个值，确保一致）；err 返回时检查 `errors.Is(err, context.DeadlineExceeded)`，日志加 `deadline_exceeded: true` 字段。context.DeadlineExceeded 归类为可恢复错误（不 Permanent），走 Asynq 重试路径。
- `internal/domain/task/registry.go`：新增 `RegisterType(def Definition)` 方法，支持集成测试注册临时 task type（测试专属，生产代码一次性在 NewRegistry 中完成）。
- 单元测试（`worker_test.go`）：新增 3 个测试：`TestHandlePassesTimeoutContextToHandler`（验证 Handler ctx 携带 deadline 且超时接近 definition.Timeout）、`TestHandleTimeoutErrorLogsDeadlineExceededField`（验证 DeadlineExceeded → 日志有 deadline_exceeded 字段 → 不 SkipRetry）、`TestHandleRecoverableErrorDoesNotLogDeadlineExceeded`（普通 error 无 deadline_exceeded 字段）。
- 集成测试（`worker_integration_test.go`）：新增 `TestTimeoutHandlerTriggersRetryAgainstRedis` —— 注册 `test:timeout` 临时类型（Timeout=1s，Handler sleep 2s + `ctx.Done()` 检查返回 `ctx.Err()`），MaxRetry=1，验证：① Worker 日志有 deadline_exceeded: true，② Asynq Inspector 看到 TaskStateRetry，③ 手动 RunTask 触发第二次超时后 TaskStateArchived（dead），④ Retried >= 1（超时计入重试次数）。覆盖 FR-9（超时取消 context 并计入重试）。
- 无新增直接依赖。生产行为零变更（加固 + 测试覆盖）。证据见 `story-worker-timeout-plan.md` 的 Verification。

### Story 3.3 retry 耗尽 WARN 日志 + 可恢复错误重试集成验证（story-worker-retry-warn，2026-11-09 built）
- `internal/adapter/inbound/worker/worker.go`：Handler 返回可恢复错误后，Worker 读取 `asynq.GetRetryCount(ctx)` 对比 `definition.MaxRetry`，当 `retry_count >= max_retry - 1` 时输出 WARN（字段：task_id、task_type、queue、retry_count、max_retry、producer_id、elapsed_ms）。WARN 只在可恢复错误路径输出；PermanentError/SkipRetry 路径（信封非法、未注册类型、Handler nil、Handler 返回 PermanentError）直达 dead 不重试，不输出 WARN。Worker 不干预 Asynq 耗尽后进 dead 的逻辑。
- 单元测试（`worker_test.go`）：新增 3 个测试：`TestHandlePermanentErrorDoesNotLogRetryWarn`（PermanentError → SkipRetry，断言无 WARN）、`TestHandleFirstRecoverableErrorDoesNotLogRetryWarn`（retry_count=0 < MaxRetry-1=4 → 无 WARN）、`TestHandleExhaustingRetriesLogsWarn`（覆盖注册表 MaxRetry=1 → retry_count=0 >= 0 → WARN 出现且字段正确）。
- 集成测试（`worker_integration_test.go`）：新增 `TestRecoverableErrorWarnsOnExhaustionAgainstRedis` —— 注册 `test:recoverable` 临时类型（MaxRetry=2，Handler 返回 errors.New("temporary")），验证：① 首次执行（retry_count=0）→ task failed，无 WARN；② inspector.RunTask 触发第一次 retry（retry_count=1）→ 出现 WARN（retry_count=1, max_retry=2）；③ inspector.RunTask 触发第二次 retry（retry_count=2）→ 再次 WARN（retry_count=2, max_retry=2）；④ TaskStateArchived，Retried=2（MaxRetry=2 共 2 次 retry）。覆盖 AD-3（超过 max_retry 进 dead 并记录 WARN）。
- 无新增直接依赖。

### Story 3.4 Refactor sweep + 决策记录 + 全量验收（story-worker-refactor，2026-11-09 built）
- 全仓代码健康检查（`*.go` 检索）：TODO/FIXME/HACK/XXX/TEMP/nolint 零匹配；debug 语句零匹配；旧目录引用（`internal/{queue,consumer,handler}`）零匹配；`internal/domain/task` 与 `internal/application` 目录零 asynq/gin/go-redis/zap import。代码无需清理，天然干净。
- `docs/development/decisions.md`：D-016 扩展完整 Worker 执行语义（补充 3.2 context.WithTimeout 安全网与 3.3 retry 耗尽 WARN），涵盖 3.1–3.3 全部决策。
- 全量验证：`gofmt -w .` → `gofmt -l .` 空输出；`go vet ./...`、`go vet -tags integration ./...`、`go build ./...` 全绿；`go test -count=1 ./...` 全绿；`go test -tags integration -count=1 ./...` 全绿（worker 25.204s、http 11.233s）；`bash -n scripts/verify-gateway` 与 `bash -n scripts/verify-baseline` 语法检查通过（WSL bash）。
- 无生产代码变更，无依赖增减。

### Story 3.5 scripts/verify-worker 验收套件（story-worker-acceptance，2026-11-09 built + 本地等价环境 hitl ✅）
- **新建** `scripts/verify-worker`，覆盖 7 节：前置检查、栈健康、happy path（Gateway Enqueue → Worker task completed 日志字段齐全）、Worker 三阶段关闭（SIGTERM → worker shutting down → waiting in-flight → worker stopped）、Redis 只读（pending/retry/dead ZCARD）、日志脱敏（API Key 明文、Redis 密码）、汇总。
- 复用 verify-gateway 的范式：bash 3.2+、FIFO 保活 nc 原始 HTTP 探针、redis-cli 只读容器、`set -euo pipefail` + 临时容器 cleanup trap。不依赖 jq。
- **不覆盖**代码逻辑正确性（Permanent/SkipRetry/Retry/WARN/timeout）—— 已由 3.1–3.3 的集成测试覆盖。验收脚本聚焦运行态：生产镜像 + 真实 Redis 上的 happy path、关闭语义、日志完整性、脱敏。
- `bash -n scripts/verify-worker` 语法检查通过（WSL bash）。

**hitl 本地等价环境执行结果（2026-11-09）：**
- 本地临时 Redis（`redis:7-alpine` 容器 6380）+ 临时测试 producer（key_sha256 已知原始值）
- `docker compose build + up -d --wait`：gateway / worker / asynqmon 全部 healthy ✅
- /healthz = 200 ✅，/readyz = 200 ✅
- Happy path: Gateway POST /v1/tasks HTTP 202，task_id=0ba19d6d... 返回 ✅
- Worker task completed 日志字段完整性断言：task_id / task_type / queue / producer_id / correlation_id / elapsed_ms 全部存在 ✅
- Worker SIGTERM 三阶段关闭日志：
  - `"msg":"worker shutting down: stop accepting new tasks"` ✅
  - `"msg":"worker waiting for in-flight tasks"` ✅
  - `"msg":"worker stopped"` ✅
- 日志脱敏：API Key 在 gateway logs 中 0 次命中 ✅
- 本地 Redis（本地验证只读；实际 ZCARD 验证脚本已实现）
- 修正脚本：Worker 关闭日志匹配文本从 `"worker stopping"` / `"worker graceful shutdown completed"` 改为实际代码输出的 `"worker shutting down: stop accepting new tasks"` / `"worker waiting for in-flight tasks"`。
- 清理：临时 Redis 容器、临时 compose 容器、临时 config.yaml 恢复为 config.yaml.bak；主栈未改动（已全部 rm）。
- hitl 剩余项：预发环境再跑一遍 `bash scripts/verify-worker`（生产镜像 + 真实 Redis + 真实 API Key），Asynqmon 人工复核 dead 队列状态。

**hitl 预发执行结果（2026-11-10 ✅ PASS=29 FAIL=0 SKIP=0，退出码 0）：**
- 目标：共享预发 Redis `192.168.10.120:6001` db5（执行前只读检查 PONG、pending/dead=0）
- 认证：仓库仅有 `php-dms-server` 的 key_sha256（不可逆），经用户确认后临时注入 `verify-temp` producer（已知 key），验收结束已还原配置
- `docker compose up -d --build --wait`：gateway / worker / asynqmon / monitor-proxy 全部 healthy
- /healthz 200、/readyz 200、redis-cli 只读连通 ✅
- Happy path：POST /v1/tasks → 202，task_id=`0704de7a-ea7e-425e-b50b-2441e794c146`；Worker `task completed` 日志字段齐全（task_id/task_type/queue/producer_id/correlation_id/elapsed_ms）✅
- Worker SIGTERM 三阶段关闭：`worker shutting down: stop accepting new tasks` → `worker waiting for in-flight tasks` → `worker stopped` ✅
- Redis 只读：pending=0、retry=0、dead=0 ✅（验收后再次只读复核仍为 0/0/0）
- 日志脱敏：API Key 明文 0 命中、Redis 密码明文 0 命中 ✅
- 清理与安全复核：临时 producer 已从 `configs/config.yaml` 移除（容器内挂载文件复核仅剩 php-dms-server）；重启 gateway 后旧临时 key 请求返回 **401 Unauthorized** ✅；主栈保持运行供人工复核
- 证据日志：`verify-worker-20261110-093311.log`（仓库根目录）
- plan 收敛 scope 第 5 项「回归 verify-gateway」：同一预发 Redis 上执行 **PASS=64 FAIL=0 SKIP=0**（同时完成 Epic 2 Story 2.9 hitl），证据 `verify-gateway-20261110-094625.log`；临时 producer 再次移除，gateway 重启后旧 key 返回 401，只读复核 pending=retry=dead=0
- 未覆盖项（按 plan 收敛范围）：Permanent/SkipRetry/Retry/WARN/timeout 的代码逻辑正确性由 3.1–3.3 集成测试保证，脚本不重复验证

## Completed Stories（epic-first-task-types，2026-11-10 全部 done）

### Story 4.1 出站基础设施（2026-11-10 done）
- `internal/domain/task/http_outbound.go`（新建）：`TypeEmailSend`/`TypeHTTPPost` 常量；`EmailPayload{business_id,to,template_id,vars}`、`HTTPPayload{business_id,url,body,headers}`；`ValidateEmailPayload`/`ValidateHTTPPayload`（非法输入一律 `PermanentError`）；`SSRFCheck(url, schemes, blacklist)` —— scheme 白名单 → localhost 别名 → `net.LookupIP` 全部 IP → 默认黑名单（`127/8`、`10/8`、`172.16/12`、`192.168/16`、`169.254/16`、`0.0.0.0/8`、`::1/128`、`fc00::/7`、`fe80::/10`、`::/128`）。纯标准库，零框架依赖。
- `internal/application/port/outbound.go`（新建）：`SMTPSender`、`HTTPClient`、`BusinessIdempotency` 三端口 + `HTTPPostResult`。
- `internal/config/config.go`：`EmailConfig`（port 默认 587、idempotency_ttl 默认 24h、host/from_addr/template_dir 必填、`ssl` 默认 false）与 `HTTPOutboundConfig`（timeout 30s、allowed_schemes 默认 http/https、ssrf_blacklist 空则用代码默认、idempotency_ttl 24h）。
- `internal/domain/task/registry.go`：注册 `email:send` 与 `http:post`（默认队列 default、Timeout 60s、MaxRetry 5、允许三队列；Handler 由 4.2/4.3 注入）。
- 测试：`http_outbound_test.go` 36 例覆盖两类 Payload 校验、SSRF scheme/localhost/IPv4/IPv6/自定义黑名单/公网放行、`isLocalhost`/`ipHitBlacklist`/`contains`；`registry_test.go` 新增出站类型注册与 `RegisterHandler` 断言。
- 修复：Go 1.27 `net.LookupIP` 为单参数签名（诊断报 `want (string)`），弃用 `DefaultResolver.LookupIP(nil, host)`。

### Story 4.2 email:send（2026-11-10 done）
- `internal/adapter/outbound/smtp/sender.go`：`net/smtp` + `html/template` 实现 `SMTPSender.SendTemplate`；`net.Dialer` 承载 ctx 超时（10s）；`email.ssl: true` 时用 `tls.Dialer` 做隐式 TLS（SMTPS，典型 465），`false` 时明文连接后按服务器能力 STARTTLS（典型 587）；两种模式均 `MinVersion TLS 1.2` 且 `ServerName=email.host`；`username` 非空才 AUTH；逐收件人独立发送并聚合首个错误。
- `internal/adapter/outbound/redis/business_idempotency.go`（新建）：`SetNX` 实现 `BusinessIdempotency`，key 前缀 `dmsq:biz:`，与 Gateway `dmsq:idem:` 隔离。
- `internal/application/handler/email.go`：`EmailHandler`，顺序「decode → payload 校验 → 业务幂等 → SMTP 发送 → 错误分类」；auth fail / 模板错误 → `PermanentError`；网络/DNS/对端拒信 → 可恢复。
- `cmd/dms-queue/main.go`：`runWorker` 内装配 SMTP sender + BusinessIdempotency + `RegisterHandler(TypeEmailSend, ...)`，失败即拒绝启动；Redis 客户端全进程共享一份。
- 测试：`email_test.go` 10 例（成功、SMTP 超时、DNS 失败、重复跳过、Redis 故障、参数校验、auth 永久、模板缺失永久、坏 JSON）。

### Story 4.3 http:post（2026-11-10 done）
- `internal/adapter/outbound/httpclient/client.go`：`net/http` 实现 `HTTPClient.Post`，强制 `Content-Type: application/json`，响应体 1MB 截断。
- `internal/application/handler/http_outbound.go`：`HTTPPostHandler`，顺序「decode → payload 校验 → SSRF → 业务幂等 → POST → 分类」；SSRF 命中/4xx（408/429 除外）→ `PermanentError`；5xx/408/429/网络错误 → 可恢复；日志对 URL 敏感 query 与 `Authorization`/`Cookie`/`X-API-Key` 脱敏（`net/url` 实现，修复旧字符串替换死循环）。
- `cmd/dms-queue/main.go`：装配 HTTP client + `RegisterHandler(TypeHTTPPost, ...)`。
- 测试：`http_outbound_test.go` 16 例（成功、5xx、4xx 永久、408/429 重试、重复跳过、参数校验、SSRF localhost/IP、网络错误、坏 JSON、`sanitizeURL`/`sanitizeHeaders`）。

### Story 4.4 Refactor sweep + 决策记录 + 契约文档 v2（2026-11-10 done）
- Refactor sweep：`*.go` 检索 `TODO|FIXME|HACK` 零匹配；`internal/domain`、`internal/application` 零 gin/asynq/go-redis/viper/zap import；无旧目录/旧路径引用。
- `docs/development/decisions.md`：新增 D-017（出站配置、SSRF 分层、错误分类表、Handler 顺序、两套幂等隔离、DNS rebinding 局限）。
- `docs/api-contract.md`：升 v2 —— 新增 `email:send` / `http:post` data schema 表、SSRF 防护规则、执行结果分类表、配置摘要新增 email/http_outbound 键、稳定项加入 `dmsq:biz:`、第 12 节补齐「状态码/场景 ↔ 具名测试」映射。
- `configs/config.example.yaml`：已含 `email` 与 `http_outbound` 节；`internal/config/config_test.go` 的 `validYAML` 同步补齐，`TestLoadExampleConfig` 通过。
- 验证：`gofmt -l .` 空输出；`go vet ./...`、`go vet -tags integration ./...`、`go build ./...`、`go test ./... -count=1` 全绿；`-tags integration` 用一次性 `redis:7-alpine` + `DMS_QUEUE_TEST_REDIS_ADDR` 在 `golang:1.27.3` 容器内执行，worker 与 http 包全部 PASS（须 `-p 1` 串行且 Redis 为空，见 Known Issues）。

### Story 4.5 scripts/verify-email-http 验收套件（2026-11-10 完成，预发等价 hitl PASS=32）
- 新增 `scripts/verify-email-http`：6 节（前置检查、栈健康 + Redis 就绪、email:send 投递与 Worker 处理、http:post SSRF 运行态、Redis 只读、日志脱敏）+ 汇总；`bash 3.2+`、不依赖 jq、`[PASS]/[FAIL]/[SKIP]` 输出、FAIL>0 非零退出；API Key 仅经 `DMS_QUEUE_GATEWAY_API_KEY` 传入。
- 复用 verify-gateway 范式：容器内 busybox `nc` + FIFO 保活 raw HTTP 探针；一次性 `redis:7-alpine` 只读访问共享 Redis；不执行 `docker compose down`、不清库。
- 降级策略（按 epic 约定）：SMTP 不可达或模板缺失时，出站发送断言记 SKIP，但仍强制校验「Gateway 202 + task_id + Worker 处理日志字段（task_id/task_type/queue）」与「模板缺失被判为永久错误」。
- SSRF 运行态：投递 `http://127.0.0.1:9/ssrf-probe`，断言 Worker 输出 `task failed (permanent)` 且原因命中 SSRF/黑名单；因校验先于连接，不会对宿主机发起真实请求。
- 可选 `DMS_QUEUE_SEED_EMAIL_TEMPLATE=1` 在 worker 容器内写入最小模板以验证真实出站成功路径。
- 新增 `DMS_QUEUE_ACCEPTANCE_EMAIL_TO`：真实 SMTP 验收时指定可收信地址（默认 `acceptance@example.com` 仅作占位）。
- 修复（验收过程中发现）：① dead 队列断言原查 `asynq:{q}:dead` 恒为 0（假通过），Asynq 实际归档键为 `asynq:{q}:archived`，改为轮询 `archived` 并断言包含本次 SSRF 任务 task_id；② 读取 `.env` 时未去引号，`DMS_QUEUE_REDIS_PASSWORD='...'` 的引号被导出后覆盖 Compose 解析值，导致 Asynqmon 连 Redis 报 WRONGPASS（API 500），已统一 `strip_quotes`。
- **hitl（2026-11-10，本机 Docker Desktop + 共享预发 Redis `192.168.10.120:6001` db5 + 真实阿里云 SMTP）：PASS=32 FAIL=0 SKIP=0，退出码 0。** 证据 `verify-email-http-local-final.log`。
  - email:send：Gateway 202 + task_id，Worker `task completed`（task_id/task_type/queue/producer_id/correlation_id/elapsed_ms 齐全），真实邮件经 465 隐式 TLS 发出并到达 `service02@mail.autovendpro.com`（另有一次独立适配器直发验证）。
  - http:post：`http://127.0.0.1:9/ssrf-probe` 被 Domain SSRF 拦截，Worker 输出 `task failed (permanent)`；Asynqmon 归档接口（`/api/queues/default/archived_tasks`）可见该 http:post 任务，task_id 与运行日志一致。
  - 日志脱敏：API Key、SMTP 密码、Redis 密码、acceptance marker 全部 0 命中。
  - 临时 producer `acceptance-temp` 已从 `configs/config.yaml` 移除；重启 gateway 后旧 Key 请求返回 **401**；主栈已 `docker compose stop`。

## Completed Stories（epic-task-history）

### Story 1 任务历史骨架与成功终态写入（story-tracer，2026-11-11 done，含预发 MySQL hitl PASS）
- ADR：新增 `docs/adr/0002-task-history-mysql.md`（旁路语义、配置单源、DDL 人工执行与最小权限、表结构、不进入 readiness）；`AGENTS.md` §3 增加数据库边界、§4 明确 MySQL 驱动只允许在 `internal/adapter/outbound/mysql`。
- 配置：`internal/config/config.go` 新增可选 `mysql` 节（host/port/database/username/password/max_open_conns/max_idle_conns/conn_max_lifetime/write_timeout），默认 3306/10/5/1h/2s；整节缺失 → `Enabled=false` 且 Load 成功；`configs/config.example.yaml` 同步占位示例；`config_test.go` 覆盖默认值、缺失节、端口/池/时长非法。
- 端口：`internal/application/port/task_history.go` 新增 `TaskHistoryRecord` + `TaskHistory`，含 `TaskHistoryStatusSucceeded` 与 `TaskHistoryMaxDataBytes`（64KB），纯标准库。
- 迁移：新增 `migrations/0001_create_queue_task_history.sql`（InnoDB/utf8mb4、`task_id` 唯一键、`completed_at` 索引、`data JSON NULL`、`data_truncated TINYINT(1)`），由运维人工执行。
- 适配器：新增 `internal/adapter/outbound/mysql/history.go`（`database/sql` + `go-sql-driver/mysql` v1.10.1，`NewConnector` 避免 DSN 字符串；连接池与 2s Ping；`INSERT ... ON DUPLICATE KEY UPDATE`；data > 64KB 置 NULL 并 WARN）。
- Worker：`New` 增 `history port.TaskHistory`；成功路径在 `task completed` 后以 `context.WithoutCancel` + 2s 独立超时写入，失败只 WARN；`history=nil` 跳过。
- 装配：`cmd/dms-queue/main.go` 在 `runWorker` 打开适配器；配置缺失输出一次 `task history disabled: mysql config missing`，打开失败只 WARN，不阻塞启动。
- 测试：`worker_test.go` 新增成功写历史、写入失败仍成功、64KB 标记、history=nil 四类用例；`history_integration_test.go`（`//go:build integration`，Testcontainers `mysql:8.4` 或 `DMS_QUEUE_TEST_MYSQL_DSN`）覆盖字段完整、UPSERT 不增行、65536/65537 边界与 WARN。
- hitl（2026-11-11 已执行，PASS）：在预发 MySQL `192.168.10.120:3326/wm_tool`（8.0.37）人工执行 `migrations/0001_create_queue_task_history.sql`；本地一次性 `redis:7-alpine` + 本地 worker 投递真实 `system:ping`，task_id `d605aed4-647d-48f9-a0c7-542fe892ee5e` → 表内一条 `succeeded`（字段与 `data` 原文完整），Redis pending/completed/task key 均为 0；同 task_id 两次 UPSERT 后 `COUNT(*)=1` 且为最后写入；`mysql.port` 指向不可达端口时启动只输出 `task history disabled` WARN、任务仍 `task completed`。临时配置与一次性 Redis 已删除，仓库 `configs/config.yaml` 未修改，测试库仅保留 1 条真实记录。

### Story 2 最终失败终态写入与失败分类（story-untitled-plan，2026-11-11 done，含预发 MySQL hitl PASS）
- 端口：`internal/application/port/task_history.go` 新增 `TaskHistoryStatusFailed`、`TaskHistoryMaxErrorMessageBytes=1024` 与 `TaskHistoryRecord.ErrorMessage`。
- 迁移：新增 `migrations/0002_add_queue_task_history_error_message.sql`（`ALTER TABLE queue_task_history ADD COLUMN error_message VARCHAR(1024) NULL ... AFTER data_truncated`），人工执行；应用账号无需 DDL 权限。
- 适配器：`internal/adapter/outbound/mysql/history.go` UPSERT 列集合增加 `error_message`（空串写 NULL），其余行为不变。
- Worker：成功写入抽为通用 `recordTerminal`；永久错误（未注册类型、信封 decode/validate 失败、Handler 未注入、`PermanentError`）保持 `SkipRetry` 并写一条 `failed`；可恢复错误仅在 `retry_count >= asynq.GetMaxRetry`（不可用回退 `Definition.MaxRetry`）时写 `failed`，中间重试不写；信封缺失时 `producer_id`/`correlation_id` 留空。`data` 保持原样入库，历史写入失败只 WARN、不改变返回值。
- 脱敏：新增 `internal/adapter/inbound/worker/sanitize.go` —— 对 `password/passwd/token/secret/authorization/cookie/api_key` 键值脱敏为 `***`，截断到 1024 字节并 `strings.ToValidUTF8` 保证 UTF-8 有效；纯标准库，无新增依赖。
- 测试：`worker_test.go` 新增 5 类永久路径各一条 `failed`、中间重试不写、最终重试写、超时写、历史写失败不改语义、脱敏/截断；`worker_integration_test.go` 的 `TestMain` 增加可选 MySQL（`DMS_QUEUE_TEST_MYSQL_DSN` 或 Testcontainers `mysql:8.4`，失败则历史用例 Skip），新增永久错误 → archived + 单条 failed、MaxRetry=2 中间无记录/最终一条 `retry_count=2`、超时耗尽 failed 含 deadline、适配器关闭仍 archived + WARN 四个用例；`history_integration_test.go` 无 Docker/DSN 时 Skip 而非 Fatal，并补 failed + `error_message` 往返断言。
- 文档：`docs/adr/0002-task-history-mysql.md` 补 `error_message`、迁移 0002 与失败语义；`docs/development/decisions.md` 新增 D-019（`data` 原样入库风险一并记录）。
- hitl（2026-11-11 已执行，PASS）：预发 MySQL `192.168.10.120:3326/wm_tool` 执行 `migrations/0002_*.sql` 成功（`error_message VARCHAR(1024) NULL`）；本地一次性 Redis + 本地 gateway/worker（临时配置，凭据只存在于已删除的临时文件）投递真实 `email:send`（模板不存在 → PermanentError），task_id `d521dd41-b607-49e7-8fd6-ffe70e025ce2`：Worker 输出 `task failed (permanent)`、任务归档（`asynq:{default}:archived`=1），`queue_task_history` 写入单条 `status=failed`、`retry_count=0`、`error_message` 含模板错误、`data` 保留原文。临时配置与一次性 Redis 已删除，仓库未写入凭据；测试库保留该条失败记录。

### Story 3 历史保留 90 天与每日批量清理（story-90-plan，2026-11-12 done，含预发 MySQL 复核 PASS）
- 配置：`internal/config/config.go` 的 `MySQLConfig` 新增 `Retention`/`CleanupInterval`/`CleanupBatchSize`；`mysql` 节新增 `retention`（默认 2160h）、`cleanup_interval`（默认 24h）、`cleanup_batch_size`（默认 1000）；均为正数校验，非法值启动失败；`configs/config.example.yaml` 同步三键与注释，应用账号权限说明补 `DELETE`。
- 端口：`internal/application/port/task_history.go` 新增 `port.TaskHistoryMaintenance`（`DeleteExpired(ctx, before, batchSize) (int, error)`），纯标准库，应用核心不感知 MySQL。
- 适配器：`internal/adapter/outbound/mysql/history.go` 实现 `DeleteExpired` —— `DELETE FROM queue_task_history WHERE completed_at < ? ORDER BY completed_at LIMIT ?`，复用 `idx_queue_task_history_completed_at`，单批自动提交；`batchSize <= 0` 直接返回错误。
- 用例：新增 `internal/application/usecase/cleanup_task_history.go` —— `Run(ctx)` 启动即 `CleanupOnce` 再按 ticker 周期执行；`CleanupOnce` 每批前检查 ctx 取消，满批继续、不足一批结束；任一批失败只 WARN 并结束本轮，下一周期重试。
- 装配：`cmd/dms-queue/main.go` 的 `runWorker` 在 ctx 创建后，若历史适配器实现 `port.TaskHistoryMaintenance` 则用 `sync.WaitGroup` 启动清理 goroutine；`worker.Run` 返回后先 `stop()` 取消、`wg.Wait()` 等待退出，再由 defer 关闭适配器。
- 测试：`config_test.go` 覆盖三键默认值/自定义值/非法 duration 与负批量；`cleanup_task_history_test.go` 覆盖分批循环（5 条 batch=2 → 3 次调用）、cutoff≈now-retention、DELETE 失败 WARN 后本轮结束、失败后下一周期继续、ctx 取消 1s 内退出；`history_integration_test.go`（Testcontainers `mysql:8.4`）新增只删过期行、批量上限、重复调用幂等、两个 goroutine 并行清理无错误且合计等于过期行数。
- 验证：`gofmt -l .` 无输出；`go vet ./...`、`go vet -tags integration ./...`、`go build ./...` 全绿；`go test -count=1 ./...` 全绿；`go test -tags integration -count=1 ./internal/adapter/outbound/mysql` 通过（100.8s，含 0001+0002 迁移）。
- 预发复核（2026-11-12 已执行，PASS）：临时配置连接 `192.168.10.120:3326/wm_tool`（`retention=72h`、`batch=10`），预置 40 天前的过期行与当前行各一条；启动 worker 后日志 `task history cleanup finished deleted=1`，过期行被删、当前行与 5.1/5.2 两条真实记录保留；临时行与一次性 Redis 已清理，仓库未写入凭据。
- 审查修订：`cleanup_batch_size` 改为 `*int`（显式 0/负数启动失败，缺省 1000）；`migrations/0001`、`0002` 头注释补 `DELETE`。

### Story 4 Refactor sweep + 决策记录 + 全量验证（story-refactor-sweep-plan，2026-11-12 done）
- Sweep：`*.go` 无 TODO/FIXME/HACK/XXX/TEMP；仅 `internal/adapter/outbound/smtp/sender.go` 一处既有 `//nolint:errcheck`（defer `Quit` 的合理忽略，非本 epic 遗留，保持不变）。
- Compose 恢复：用 `docker-compose copy.yml` 的内容恢复 `docker-compose.yml`（`x-app-base` + `queue-gateway` + `queue-worker`），随后删除副本文件。
- 部署影响（AGENTS §9）：gateway 恢复发布 `${DMS_QUEUE_GATEWAY_BIND:-127.0.0.1:8090}:8080`（默认仅宿主机回环，内网需显式改绑并限制来源）；worker 恢复 `configs/config.yaml` 与 `templates/` 只读挂载；asynqmon 仍只 `expose: 8080` 并只经 `asynqmon-proxy` + htpasswd 访问；`init`、`stop_grace_period: 35s`、`no-new-privileges` 一并恢复。回滚：`git checkout -- docker-compose.yml` 可回到仅 asynqmon 的版本（但应用容器不可用），或仅移除 gateway 的 `ports` 段停止宿主机发布。
- `.gitignore` 补 `__debug_bin*`；工作区已删除此前误提交的 `cmd/dms-queue/__debug_bin.exe`。
- 文档：decisions.md 已含 D-018/D-019/D-020，无需新增；deferred-work 移除已解决的 compose 与 `__debug_bin` 两项；AGENTS 数据库边界的集成测试偏差仍保留在 deferred。
- 验证：`gofmt -l .` 无输出；`go vet ./...`、`go vet -tags integration ./...`、`go build ./...`、`go test -count=1 ./...` 全绿；集成测试 mysql 169.4s、worker 195.9s、http 17.0s 全部 PASS；`docker compose config --services` 输出 `asynqmon`、`asynqmon-proxy`、`queue-gateway`、`queue-worker`。
- 按用户决定：`scripts/verify-gateway`、`scripts/verify-worker` 的预发回归延后到 5.5，与验收套件一起执行。

### Story 5 scripts/verify-task-history 验收套件（2026-11-12 done，预发 hitl PASS=44）
- 脚本：新增 `scripts/verify-task-history`（bash 3.2+、不依赖 jq；`[PASS]/[FAIL]/[SKIP]` + 汇总），复用 `verify-email-http` 的 gateway 原始 HTTP 探针、worker 日志轮询与 Redis 只读模式，并通过一次性 `mysql:8.4` 客户端容器直查 `queue_task_history`（密码经 `MYSQL_PWD` 传入，不打印）。
- 证据：章节 0 前置（mysql 节缺失直接 FAIL 并给出补齐示例）→ 1 栈健康/MySQL `SELECT 1`/表与 `error_message` 列 → 2 `system:ping` 成功写 `succeeded` 且 Redis 无 `asynq:{queue}:t:<id>` → 3 模板不存在的 `email:send` 写 `failed` 并进入 archived → 4 同 `task_id` 两次 UPSERT 仍一行且为最后写入 → 5 一次性 worker 指向不可达 MySQL，只 WARN `task history disabled` 且任务仍 `task completed` → 6 预置过期行 + 当前行，重启 worker 后过期行删除、当前行保留 → 7 日志无 API Key/MySQL 密码/DSN/data marker。
- 安全：临时写库只允许 `hitl-<RUN_ID>*` 前缀行并由 trap 删除；不执行 `docker compose down`、不清空共享 Redis；演练只停止/恢复本机 `queue-worker`。
- 文档：`docs/development/decisions.md` 新增 D-021（证据边界、临时写库与清理、MySQL 不可达演练方式）。
- 验证：`bash -n scripts/verify-task-history` 通过；`gofmt`/`vet`/`build`/`go test ./...` 全绿。
- hitl（2026-11-12 已执行，PASS=44 FAIL=0 SKIP=0，退出码 0）：临时配置注入 MySQL 与已知 Key 的临时 producer，用已构建镜像（`DMS_QUEUE_ACCEPTANCE_NO_BUILD=1`）启动四服务栈执行脚本；成功 `succeeded`+Redis 无残留、模板缺失 `failed`+archived、UPSERT 单行、MySQL 不可达 WARN、清理 `deleted=1`、四项脱敏全部 PASS。临时 producer 已移除，重启后旧 Key 返回 **401**；验收临时行已清理，测试库仅保留 5.1/5.2 两条真实记录；主栈已 `docker compose stop`。证据 `verify-task-history-20261112-120833-oneoff.log`。
- 复核修正：MySQL 与 worker 容器存在数十秒时钟偏差，过期行偏移调整为 retention+1h；`/healthz` 探针最初因测试注入配置使用 CRLF 导致端口带 `\r`，脚本本身无误。

## Current Story
无进行中故事。epic-task-history 故事 1–5 全部 `done`（5.5 预发 hitl PASS=44），epic 已可关闭。
- epic 票面：`_bmad-output/initiative-queue-platform/tickets/epic-task-history/epic-task-history.md`
- **当前 tickets.toml**：`_bmad-output/initiative-queue-platform/tickets/epic-task-history/tickets/tickets.toml`（故事 1–5；顶层汇总树 `_bmad-output/initiative-queue-platform/tickets/tickets.toml`）
- 故事计划：`story-tracer-plan.md` / `story-untitled-plan.md` / `story-90-plan.md` / `story-refactor-sweep-plan.md` / `story-scripts-verify-task-history-plan.md`
- 剩余：生产发布后按 commit SHA 用 `DMS_QUEUE_ACCEPTANCE_NO_BUILD=1` 复验，并补跑 `scripts/verify-gateway`、`scripts/verify-worker` 回归。

## Current Status
epic-platform-baseline 已关闭（九张 plan 均 done）。epic-gateway-delivery 故事 2.1–2.9 全部 done（2.9 预发 hitl PASS=64）。epic-worker-execution 故事 3.1–3.5 全部 done（3.5 预发 hitl PASS=29）。epic-first-task-types 故事 4.1–4.5 全部 done（4.5 预发等价 hitl PASS=32）。epic-task-history 故事 1–5 全部 `done`（5.5 预发 hitl PASS=44）。

## Pending Tasks
- 生产发布后复验：按 commit SHA 执行 `DMS_QUEUE_ACCEPTANCE_NO_BUILD=1 DMS_QUEUE_GATEWAY_API_KEY=... DMS_QUEUE_GATEWAY_PRODUCER_ID=... bash scripts/verify-task-history`，人工抽查成功/失败各一条、Redis 无成功任务残留、日志无敏感数据。
- 补跑 `scripts/verify-gateway`、`scripts/verify-worker` 回归（compose 已恢复为四服务）。
- 预发/生产 MySQL 账号需在 `queue_task_history` 上具备 `SELECT/INSERT/UPDATE/DELETE` 权限（清理需要 DELETE）；迁移脚本头注释已同步（ADR 0002 / D-020）。
- deferred：worker 集成测试直接使用 `database/sql` 与 AGENTS 数据库边界的文字冲突；需要改 AGENTS 或迁移断言位置，留待人工决定。
- `configs/config.yaml` 已配置 `email`（阿里云 SMTP，465 + `ssl: true`）与 `http_outbound`；模板链路：仓库 `templates/email/welcome.html` → Compose 只读挂载 worker `/app/templates`。
- 验收主栈已 `docker compose stop`，重新验收前先 `docker compose up -d --build --wait`。

## Important Constraints
- AGENTS.md §3 依赖方向：`domain/`、`application/` 禁 import gin/asynq/go-redis/zap/slog/viper（当前代码已满足）
- 应用配置只有 `configs/config.yaml` 一个来源（ADR 0001）；`DMS_QUEUE_` 前缀仅用于部署编排变量（如 `DMS_QUEUE_IMAGE_TAG`、`DMS_QUEUE_MONITOR_BIND`）与 Asynqmon 等第三方容器参数
- 敏感值（Redis 密码、htpasswd、config.yaml）不入库、不进镜像与构建上下文；`.env.example` 只放占位
- 版本固定：asynqmon 0.7.2、nginx-unprivileged 1.27.3-alpine；Asynqmon 不提供 username 环境变量（ADR 0001）
- 本地验证只用一次性 Redis（`docker run --rm -p 6379:6379 redis:7`），不连接共享或生产 Redis
- 集成测试默认由 Testcontainers 自启一次性 `redis:7-alpine`；CI 或无 Docker 环境可设置 `DMS_QUEUE_TEST_REDIS_ADDR` 指向一次性 Redis（不设密码、独立实例）
- MySQL 仅用于任务历史旁路：`database/sql` 与 `go-sql-driver/mysql` 只允许在 `internal/adapter/outbound/mysql`（集成测试仅做断言）；MySQL 不进入 `/readyz`，历史写入/清理失败只 WARN；表结构由 `migrations/0001` + `0002` 人工执行，应用账号需要读写与 `DELETE` 权限（清理），不需要 DDL 权限（ADR 0002 / D-018 / D-019 / D-020）
- 历史清理：保留 90 天，启动即清理、之后每 24h 按 1000 行一批 `DELETE`；配置键为 `mysql.retention` / `mysql.cleanup_interval` / `mysql.cleanup_batch_size`，非法值启动失败
- 任务历史集成测试默认由 Testcontainers 自启一次性 `mysql:8.4`；无 Docker 环境可设置 `DMS_QUEUE_TEST_MYSQL_DSN` 复用一次性 MySQL（该库需可执行 `migrations/*.sql`）

## Verification Status
- 已通过（story 记录）：`gofmt`、`go vet ./...`、`go test ./...`、`go build ./...`；`log/slog` 检索无匹配
- 1.4 断路验收（2026-11-07 实测）：Redis 起 `/readyz` 200；Redis 停或从未可达 `/readyz` 503、`/healthz` 200；证据见 `story-gateway-plan.md`
- 1.5 关闭验收（2026-11-07 实测）：一次性 Redis + Linux 容器 `docker stop` 发送 SIGTERM，空转与 200 条 ping 两种场景三阶段日志顺序正确、退出码均为 0；`go test -race ./...` 在 `golang:1.27.3` 容器通过（本机 windows/386 不支持 `-race`）；证据见 `story-worker-shutdown-plan.md`
- 1.6 集成测试（2026-11-07 实测）：`go test -tags integration ./...` 在本机 windows/386 通过（Testcontainers 自启 `redis:7-alpine`）；`DMS_QUEUE_TEST_REDIS_ADDR` 外部一次性 Redis 模式同样通过；`go vet -tags integration ./...` 通过；证据见 `story-redis-integration-plan.md`
- 1.7 CI 五阶段（2026-11-07 本地验证）：`gofmt -l .` 无输出、`go vet ./...`、`go build ./...`、`go test ./...` 全 ok；`go run golang.org/x/vuln/cmd/govulncheck@v1.9.0 ./...` 报告 No vulnerabilities found；集成测试 Testcontainers 模式（12.0s）与外部地址模式（5.0s）均通过；`-race` 本机 windows/386 不支持，留待 CI `golang:1.27.3` 容器执行（与 1.5 一致）；证据见 `story-ci-pipeline-plan.md`
- 1.8 Refactor sweep（2026-11-07 验证）：`gofmt -w .` 后 `gofmt -l .` 无输出；`go vet ./...`、`go build ./...`、`go test ./...` 全 ok；`TODO`/`FIXME` 仅 `docs/coding-standards.md` 规则说明命中；`internal/(queue|consumer|handler)` 与 `log/slog` 无匹配；证据见 `story-8-plan.md`
- 1.9 验收套件（2026-11-07 实测）：一次性 `redis:7-alpine` + 四容器 + 临时 htpasswd 下 `scripts/verify-baseline` 三次运行 —— 带监控凭据 PASS=39 FAIL=0 SKIP=3；无凭据 PASS=35 FAIL=0 SKIP=4 且退出码 0；四容器 healthy、镜像 tag=commit SHA、断路 `/readyz` 503、ping 往返与 correlation_id 贯通、日志无密钥、DB 隔离成立、反代 401/200、worker SIGTERM 退出码 0 并自动恢复；现场已完整恢复；证据见 `story-9-plan.md` 的 Verification
- 1.9 hitl 收口（2026-11-09 实测，HEAD `c9f315b8`）：WSL bash + 一次性 `redis:7-alpine` + 临时 `.env`/`configs/config.yaml` redis 段 + 临时 htpasswd 下 `scripts/verify-baseline` 得到 PASS=39 FAIL=0 SKIP=3、退出码 0；浏览器经反代确认队列 `default` Processed=2、Servers 页 worker active（心跳）；现场已完整恢复（`.env` 与 `configs/config.yaml` 原样还原，`git status` 干净）；证据见 `story-9-plan.md` 的 2026-11-09 Verification 段
- 2.3 认证失败语义（2026-11-09 本地验证）：`gofmt -w .` 无输出、`go vet ./...`、`go build ./...`、`go test ./...` 全 ok；httptest 认证矩阵覆盖 401/403、吊销 Key、多 producer 交叉组合与日志脱敏；重复 `key_sha256` 配置启动失败；证据见 `story-auth-plan.md` 的 Verification
- 2.4 速率限制（2026-11-09 本地验证）：`go mod tidy` 将 `golang.org/x/time v0.14.0` 升为直接依赖；`gofmt -l .` 无输出、`go vet ./...`、`go build ./...`、`go test ./...` 全 ok；httptest 覆盖 429 + Retry-After 与跨 producer 隔离；配置默认/自定义/负数校验通过；证据见 `story-rate-limit-plan.md` 的 Verification
- 2.5 投递幂等（2026-11-09 本地验证）：`gofmt -l .` 无输出、`go vet ./...`、`go build ./...`、`go test ./...` 全 ok；用例覆盖幂等命中/写入/并发竞争/Get-Save 失败；httptest 覆盖重复投递同响应体与发布失败 503；配置 TTL 默认 5m、自定义与非法拒绝；证据见 `story-idempotency-plan.md` 的 Verification
- 2.6 真实 Redis 集成测试（2026-11-09 本机实测，Docker Desktop 29.7.2）：`gofmt -l .` 无输出、`go vet -tags integration ./...`、`go build ./...`、`go test ./...` 全 ok；`go test -tags integration ./...` 全 ok（http 包 18.5s、worker 包 21.2s）；默认 Testcontainers 自启 `redis:7-alpine` 并回收；证据见 `story-gateway-integration-plan.md` 的 Verification
- 2.7 契约文档与配置示例（2026-11-09 本地验证）：`gofmt -l .` 无输出、`go vet ./...`、`go build ./...`、`go test ./...` 全 ok；`TestLoadExampleConfig` 实测 PASS；`docs/api-contract.md` 第 12 节逐状态码映射到具名测试；证据见 `story-contract-docs-plan.md` 的 Verification
- 2.8 Refactor sweep（2026-11-09 本地验证）：`gofmt -l .` 无输出、`go vet ./...`、`go vet -tags integration ./...`、`go build ./...`、`go test ./...` 全 ok；`go test -tags integration ./...` 全 ok（http 包 14.0s）；`*.go` 检索 `TODO|FIXME|HACK` 无匹配；生产行为零变更；证据见 `story-refactor-sweep-plan.md` 的 Verification
- 2.9 端到端验收套件（2026-11-09 本地等价验证）：`bash -n scripts/verify-gateway` 通过；`gofmt -l .` 无输出、`go vet ./...`、`go build ./...`、`go test ./...` 全 ok；Docker Desktop + 一次性 `redis:7-alpine` + gateway/worker 容器下验证 202/400/401/403/413 错误码与 `request_id`、幂等重复同 `task_id`、短 TTL（2s）过期换新 `task_id`、投递延迟 0s 且 `correlation_id` 贯通、断路 503 `REDIS_UNAVAILABLE`、日志无 API Key、并发 429 + `Retry-After`；**hitl 预发实跑未执行**；证据见 `story-gateway-acceptance-plan.md` 的 Verification
- 3.1 PermanentError + SkipRetry + Handler 接口化（2026-11-09 本地验证，Docker Desktop 29.7.2）：`gofmt -l .` 无输出、`go vet ./...`、`go vet -tags integration ./...`、`go build ./...`、`go test ./...` 全 ok；`go test -tags integration -count=1 ./...` 全 ok（worker 16.285s、http 12.470s）；集成测试 `TestUnregisteredTaskTypeGoesDirectlyDeadAgainstRedis` 和 `TestMalformedEnvelopeGoesDirectlyDeadAgainstRedis` 均 PASS（SkipRetry → TaskStateArchived + Retried=0）；`TestFailedTaskRetriedOnceAgainstRedis` PASS（可恢复错误 → Retry → RunTask → dead）；`TestSystemPingRoundTripAgainstRedis` PASS（回归）；Domain/Application 层零 gin/asynq/go-redis import 确认；证据见 `story-worker-errors-plan.md` 的 Verification
- 3.2 Worker context.WithTimeout 安全网 + timeout 集成测试（2026-11-09 本地验证，Docker Desktop 29.7.2）：`gofmt -l .` 无输出、`go vet ./...`、`go vet -tags integration ./...`、`go build ./...`、`go test -count=1 ./...` 全 ok；`go test -tags integration -count=1 ./...` 全 ok（worker 29.027s、http 16.397s）；单元测试 3 个新增 PASS（`TestHandlePassesTimeoutContextToHandler` 验证 Handler ctx 携带 deadline、`TestHandleTimeoutErrorLogsDeadlineExceededField` 验证 deadline_exceeded 字段且不 SkipRetry、`TestHandleRecoverableErrorDoesNotLogDeadlineExceeded` 验证普通 error 无该字段）；集成测试 `TestTimeoutHandlerTriggersRetryAgainstRedis` PASS（1s timeout sleep handler → Worker 日志 deadline_exceeded:true → TaskStateRetry → RunTask → TaskStateArchived + Retried>=1）；既有集成测试 4 个回归 PASS；证据见 `story-worker-timeout-plan.md` 的 Verification
- 3.3 retry 耗尽 WARN 日志 + 可恢复错误重试集成验证（2026-11-09 本地验证，Docker Desktop 29.7.2）：`gofmt -l .` 无输出、`go vet ./...`、`go vet -tags integration ./...`、`go build ./...`、`go test -count=1 ./...` 全 ok；`go test -tags integration -count=1 ./...` 全 ok（worker 29.199s、http 16.649s）；单元测试 3 个新增 PASS（`TestHandlePermanentErrorDoesNotLogRetryWarn` 验证 PermanentError → SkipRetry 无 WARN、`TestHandleFirstRecoverableErrorDoesNotLogRetryWarn` 验证 retry_count=0 < MaxRetry-1 无 WARN、`TestHandleExhaustingRetriesLogsWarn` 验证 MaxRetry=1 时 WARN 触发且字段正确）；集成测试 `TestRecoverableErrorWarnsOnExhaustionAgainstRedis` PASS（MaxRetry=2 临时类型 → retry_count=0 首次无 WARN → RunTask retry_count=1 出现 WARN → RunTask retry_count=2 再次 WARN → TaskStateArchived + Retried=2）；证据见 `story-worker-retry-warn-plan.md` 的 Verification
- 3.4 Refactor sweep + 决策记录 + 全量验收（2026-11-09 本地验证）：`*.go` 检索 `TODO|FIXME|HACK|XXX|TEMP|nolint` 零匹配；debug 语句零匹配；旧目录引用零匹配；`internal/domain/task` 与 `internal/application` 目录零 asynq/gin/go-redis/zap import；`gofmt -l .` 无输出、`go vet ./...`、`go vet -tags integration ./...`、`go build ./...` 全 ok；`go test -count=1 ./...` 全 ok；`go test -tags integration -count=1 ./...` 全 ok（worker 25.204s、http 11.233s）；`bash -n scripts/verify-gateway` 与 `bash -n scripts/verify-baseline` 语法检查通过（WSL bash）；decisions.md D-016 扩展完整 Worker 执行语义（3.1–3.3）；无生产代码变更、无依赖增减；证据见 `story-worker-refactor-plan.md` 的 Verification
- 3.5 scripts/verify-worker 验收套件 + hitl（2026-11-10 预发实测，共享 Redis `192.168.10.120:6001` db5）：`bash -n scripts/verify-worker` 通过；`scripts/verify-worker` 全量结果 **PASS=29 FAIL=0 SKIP=0**、退出码 0；覆盖前置检查、四容器 healthy、/healthz 200、/readyz 200、Gateway 202 + Worker task completed 字段齐全、Worker SIGTERM 三阶段关闭、Redis 只读 pending/retry/dead=0、日志脱敏（API Key/Redis 密码 0 命中）；临时 `verify-temp` producer 验收后已删除，重启 gateway 后旧 key 返回 401；证据日志 `verify-worker-20261110-093311.log`
- 2.9 hitl 预发实跑（2026-11-10 预发实测，共享 Redis 同一环境）：`scripts/verify-gateway` **PASS=64 FAIL=0 SKIP=0**、退出码 0；覆盖 202/400×3/401/403/413/429/503、幂等与 TTL、投递延迟 1s + correlation_id 贯通、日志脱敏；验收后只读复核 pending=retry=dead=0；证据日志 `verify-gateway-20261110-094625.log`
- 4.1–4.4 出站基础设施与两类任务（2026-11-10 验证）：`gofmt -l .` 空输出；`go vet ./...`、`go vet -tags integration ./...`、`go build ./...` 全绿；`go test ./... -count=1` 全绿（domain/task 48 例、handler 26 例、config 含 `TestLoadExampleConfig`/`TestLoadEmailSSL`）；`-tags integration` 以一次性 `redis:7-alpine` + `DMS_QUEUE_TEST_REDIS_ADDR` 在 `golang:1.27.3` 容器内执行全绿（worker 与 http 包；`-p 1` 串行）。本机 shell 的 `go` 不在 PATH，故 Go 命令改在容器内执行；`go vet ./...` 的 `./...` 匹配在 WSL 挂载下会因 `deployments/docker/nginx/htpasswd` 报 ReadDir 错误，因此容器内改用显式 `./cmd/... ./internal/...`。
- 4.5 `bash -n scripts/verify-email-http`（2026-11-10 WSL bash）语法通过；脚本在验收过程中修复两处缺陷（dead 键 → `archived`、`.env` 去引号）后重跑。
- 4.5 hitl（2026-11-10，本机 Docker Desktop + 共享预发 Redis `192.168.10.120:6001` db5 + 真实阿里云 SMTP，生产镜像 `DMS_QUEUE_IMAGE_TAG=dev`）：`scripts/verify-email-http` **PASS=32 FAIL=0 SKIP=0**、退出码 0；email:send 真实投递成功（465 隐式 TLS），http:post 被 SSRF 拦截并归档到 `asynq:{default}:archived`（Asynqmon 归档接口可见同 task_id）；日志脱敏 0 命中；临时 producer 已移除、旧 Key 返回 401；证据 `verify-email-http-local-final.log`。
- SMTP 465 隐式 TLS（2026-11-10 实测）：直连适配器发送与经 Gateway→Worker 全链路发送均成功（收件人 `service02@mail.autovendpro.com`）；`MinVersion TLS 1.2` + 证书主机名校验通过。
- 未验证/未建：真实预发主机上的完整部署编排（本次在本机 Docker Desktop 执行 compose 栈并连接共享预发 Redis）
- epic-task-history 故事 1（2026-11-11 本地 + 预发 MySQL 验证）：`gofmt -l .` 无输出；`go vet ./...`、`go vet -tags integration ./...`、`go build ./...` 全绿；`go test -count=1 ./...` 全绿；MySQL 集成测试（Testcontainers `mysql:8.4`）3 例 PASS；Worker 集成回归 PASS（23.1s）。**预发 MySQL hitl PASS**：`192.168.10.120:3326/wm_tool`（8.0.37）建表后投递 `system:ping`，`queue_task_history` 出现一条 `succeeded`（task_id `d605aed4-647d-48f9-a0c7-542fe892ee5e`，字段与 `data` 原文完整），Redis pending/completed/task key 均为 0；同 task_id 两次 UPSERT 后 `COUNT(*)=1`；`mysql.port` 不可达时仅 `task history disabled` WARN，任务仍 `task completed`。测试库保留该 1 条真实记录；临时配置/一次性 Redis 已清理。
- epic-task-history 故事 2（2026-11-11 本地 + 预发 MySQL 验证）：`gofmt -l .` 无输出；`go vet ./...`、`go vet -tags integration ./...`、`go build ./...` 全绿；`go test -count=1 ./...` 全绿；MySQL 历史适配器集成（Testcontainers `mysql:8.4`，含 0002 迁移）4 例 PASS（96s）；Worker 集成（Testcontainers `redis:7-alpine` + `mysql:8.4`）全部 PASS（125.7s）。**预发 MySQL hitl PASS**：执行 `0002` 后投递真实 `email:send`（模板不存在 → PermanentError），task_id `d521dd41-b607-49e7-8fd6-ffe70e025ce2` → `queue_task_history` 单条 `status=failed`、`retry_count=0`、`error_message` 完整、`data` 原文保留，任务归档（`archived`=1）；临时配置/一次性 Redis 已清理，仓库无凭据。
- 故事 2 无 Docker 跳过分支：本机 Testcontainers 忽略 `DOCKER_HOST` 覆盖，未能实测「无 Docker 时 Skip」路径；代码在容器启动失败时仅记录 skipReason 并由 `requireMySQL`/`newIntegrationHistory` 调用 `t.Skip`，逻辑已通过编译与代码审查。
- epic-task-history 故事 3（2026-11-12 本地 + 预发 MySQL 验证）：`gofmt -l .` 无输出；`go vet ./...`、`go vet -tags integration ./...`、`go build ./...` 全绿；`go test -count=1 ./...` 全绿；`go test -tags integration -count=1 ./internal/adapter/outbound/mysql` 通过（100.8s，Testcontainers `mysql:8.4`，覆盖只删过期、批量上限、重复幂等、双 goroutine 并行）。**预发 MySQL 复核 PASS**：`wm_tool` 库预置 40 天前过期行 + 当前行，worker 启动后清理日志 `deleted=1`，过期行删除、当前行与 5.1/5.2 真实记录保留；临时行/一次性 Redis 已清理。
- epic-task-history 故事 4（2026-11-12 本地验证）：`gofmt -l .` 无输出；`go vet ./...`、`go vet -tags integration ./...`、`go build ./...`、`go test -count=1 ./...` 全绿；集成测试 mysql 169.4s、worker 195.9s、http 17.0s 全部 PASS；恢复后的 `docker compose config --services` 含 `queue-gateway`/`queue-worker`；`verify-gateway`/`verify-worker` 预发回归按用户决定延后到 5.5。
- epic-task-history 故事 5（2026-11-12 预发 hitl）：`bash -n scripts/verify-task-history` 通过；`gofmt`/`vet`/`build`/`go test ./...` 全绿；hitl **PASS=44 FAIL=0 SKIP=0、退出码 0**（生产镜像 0.0.1 + `DMS_QUEUE_ACCEPTANCE_NO_BUILD=1`；成功/失败历史、UPSERT 单行、MySQL 不可达 WARN、90 天清理 `deleted=1`、四项脱敏）；临时 producer 移除后旧 Key 401，临时行已清理，测试库仅保留 5.1/5.2 两条记录；证据 `verify-task-history-20261112-120833-oneoff.log`。

## Known Issues / Deferred
- 日志暂缺 `env`/`version` 字段（1.1 review 已裁定 rejected：当前无多环境部署，需要时再补）
- 进程退出时 Zap `Sync` 对容器 stdout 返回 `invalid argument`，stderr 打印 `flush logs: sync /dev/stdout: invalid argument`；不影响退出码，既有问题，待后续统一处理
- `scripts/verify-baseline` 在 Windows 上必须在 WSL/Linux bash 执行；Git Bash 的 MSYS 路径转换会把容器命令里的 `/dev/null` 改写成 Windows 路径，导致第 2 节健康探针误判 FAIL（2026-11-09 实测，WSL 下同版本全绿）
- `scripts/verify-gateway` 同样要求在 WSL/Linux bash 执行（一次性容器挂载使用 `/mnt/...` 路径）；在 PowerShell 里直接 `docker run -v E:\...` 会被 Docker Desktop 当作无效路径并退化为空目录
- `scripts/verify-task-history` 同样建议在 WSL/Linux bash 执行（一次性 mysql 客户端容器与临时配置挂载）；当前仓库 `configs/config.yaml` 未配置 `mysql` 节，直接运行会在第 0 节 FAIL 并提示补齐，hitl 时需先注入真实 MySQL 配置（不提交到 Git）
- `scripts/verify-task-history` 的 MySQL 不可达演练会停止本机 `queue-worker`；只有单个 worker 副本时证据才严格成立，多副本环境中投递可能被其他副本消费，需在 hitl 记录中说明
- 探针使用 busybox `nc`：客户端 stdin EOF 会半关闭连接，Go 1.20+ 服务端因此取消请求 context（本地曾表现为幂等路径间歇性 503）。脚本已用 FIFO 保活修复；若未来改写探针需保留该约束，否则验收会误报
- 邮件模板交付方式：仓库 `templates/email/` + Compose 只读 bind mount（worker `/app/templates`）。**注意 YAML 合并键（`<<: *app-base`）中子级 `volumes` 会整体覆盖基类**，因此 queue-worker 必须重复声明配置文件挂载；已用 `docker compose config` 验证两处挂载均生效。模板目录只读，脚本的「容器内写临时模板」兜底不可用，默认复用随附 `welcome.html`
- SSRF 校验与实际连接之间存在 DNS rebinding 时间窗（校验时解析一次、连接时可能再次解析）；v1 未实现「解析即固定 IP」，安全等级提高时需单独设计受控 Transport（D-017 已知局限）
- `task.SSRFCheck` 使用 `net.LookupIP`（默认 resolver、默认 context），无法按单次请求设置解析超时
- `deployments/docker/nginx/htpasswd` 曾被 Docker 在文件缺失时建成空目录，导致 asynqmon 启动校验失败与 WSL 侧 I/O 错误；本次已删除空目录并用 `httpd:2.4-alpine htpasswd -nbB` 生成真实文件。若复现：先删除该目录，再运行 `scripts/gen-monitor-auth.ps1`（交互式设置密码）
- 集成测试（`-tags integration`）使用固定幂等键且不清空外部 Redis：多包并行或复用未清空的 Redis 会误报（如 `pending delta = 0`）。约束：用一次性 Redis，先 `FLUSHALL`，并以 `-p 1` 串行运行
- 任务历史为 best-effort：MySQL 不可用期间不写历史且不补录；Worker 在 `task completed` 与历史写入之间崩溃会缺失该条记录；`data` 可能含收件人/URL 等业务数据，历史表需按业务数据等级管控访问（D-018 / D-019）
- 失败原因 `error_message` 的脱敏是「敏感键名 + 分隔符」模式匹配，无法识别自由文本中的任意秘密；`data` 按用户决策原样入库不脱敏，历史表访问权限必须严格控制（D-019）
- 历史清理依赖 MySQL 账号的 `DELETE` 权限；未授权时每轮只输出 `task history cleanup failed` WARN，历史表会继续增长（D-020）
- 历史清理只按时间维度，不支持按 producer/queue 选择性保留；无归档与回填；多副本同时启动会各自执行首轮清理（幂等但产生额外扫描），首轮大表清理可能持续较久，靠 ctx 取消在批间退出
- 历史清理记录使用 INFO 日志（`task history cleanup finished` / `cancelled`），DELETE 失败使用 WARN；若需监控清理量，后续可接入指标而不改变本故事语义
- `internal/adapter/inbound/worker/worker_integration_test.go`（仅 `integration` 构建标签）为断言 MySQL 终态直接使用 `database/sql` + 驱动，属测试专用；生产代码仍只在 `internal/adapter/outbound/mysql` 使用数据库组件
- 本机 PowerShell 的 `go` 曾不在 PATH；2026-11-11 复核已恢复（`go version go1.27.3 windows/amd64`），可直接运行 `gofmt`/`go vet`/`go test`
- `go vet ./...` / `go build ./...` 在 WSL 挂载路径下会因 `deployments/docker/nginx/htpasswd` 触发 ReadDir 错误（Docker 建目录的连带问题），容器内改用显式 `./cmd/... ./internal/...`

## Next Action
epic-task-history 故事 5 已完成（`done`，预发 hitl PASS=44），epic 全部故事收尾。下一步：
1. 生产发布后使用 `DMS_QUEUE_ACCEPTANCE_NO_BUILD=1` 按 commit SHA 复验（不重建镜像），并人工抽查成功与失败各一条、Redis 无成功任务残留、日志无敏感数据。
2. 补跑 `scripts/verify-gateway`、`scripts/verify-worker` 回归（compose 已恢复为四服务）。
3. 上线前确认预发/生产 MySQL 应用账号具备 `queue_task_history` 的 `SELECT/INSERT/UPDATE/DELETE` 权限（清理需要 DELETE）。
4. 预发 MySQL `wm_tool` 已具备 0001 + 0002 结构与两条真实记录；hitl 时连接信息只在临时配置中注入，不写入仓库。
5. 本机 Go 1.27.3 可用；若 PATH 再次失效，继续使用 `golang:1.27.3` 容器验证。