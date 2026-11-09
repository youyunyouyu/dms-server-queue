# Development Handoff

> 最后更新：2026-11-09。依据仓库实际代码与 BMAD 票务状态更新：epic-platform-baseline 九张 plan 票均 built；epic-gateway-delivery 已细化为 9 个故事（planned，尚未开工）。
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
- 直接依赖：asynq、go-redis v9.14.1（/readyz 探测）、zap、yaml.v3、testcontainers-go v0.45.0（仅集成测试）

## Current Epic
epic-platform-baseline（平台基线：六边形骨架与端到端贯通）
- 票务目录：`_bmad-output/initiative-queue-platform/tickets/epic-platform-baseline/`
- 当前 tickets.toml：`_bmad-output/initiative-queue-platform/tickets/epic-platform-baseline/tickets/tickets.toml`（故事 1–9 票面；另有 initiative 级 `_bmad-output/initiative-queue-platform/tickets/tickets.toml`）
- 排序决策（2026-11-07）：tracer（1.1）→ 1.2/1.3（部署与 Asynqmon 反代）→ 1.4/1.5（应用层，可并行）→ 1.6/1.7（集成测试与 CI 串行收口）

## Planned Epic
epic-gateway-delivery（Gateway 投递契约：`POST /v1/tasks`、API Key 认证、限流、幂等、错误码）
- epic 票面：`_bmad-output/initiative-queue-platform/tickets/epic-gateway-delivery/epic-gateway-delivery.md`（refined，covers R1–R5）
- 当前 tickets.toml：`_bmad-output/initiative-queue-platform/tickets/epic-gateway-delivery/tickets/tickets.toml`（故事 2.1–2.9，全部 planned）
- 前置：initiative 声明整 epic 依赖 epic-platform-baseline（待其预发 hitl 后关闭）
- 排序决策（2026-11-09）：2.1 tracer（Gin 接管路由 + 认证 + 用例/端口 + `system:ping` 202）→ 2.2 校验与错误契约 → 2.3 认证失败语义 → 2.4 限流 → 2.5 幂等（2.2–2.5 共用路由/中间件与用例，按序一个 lane）→ 2.6 真实 Redis 集成测试 → 2.7 契约文档与配置示例 → 2.8 Refactor sweep → 2.9 端到端验收套件（hitl，预发）
- 规划期决策：认证配置落 `configs/config.yaml` 的 `gateway.auth.producers[]`（`id`/`key_sha256`/`active`，不热更新）；请求体冻结 `schedule_in_seconds`/`max_retry`（优先级 请求 > 注册表 > 全局 5）；幂等重复投递返回 202 + 首次完全相同的响应体；Gin 接管 gateway 并迁移 `/healthz` `/readyz`；限流默认 rps=100/burst=rps，幂等 TTL 5m、key 前缀 `dmsq:idem:`
- 契约文档将版本化到 `docs/api-contract.md`（故事 2.7）；`_bmad-output/` 被 gitignore，不可作为跨服务契约的唯一载体

## Completed Stories（均为 2026-11-07，BMAD 状态 built）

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

## Current Story
无 —— epic-platform-baseline 全部九个故事（1.1–1.9）已完成验收（2026-11-09 在本地一次性 Redis 上重跑 `scripts/verify-baseline` 全绿并完成 Asynqmon 页面 hitl 确认）。epic-gateway-delivery 的 2.1–2.9 已登记为 planned，尚未开工。

## Current Status
Epic 待用户确认关闭 —— 1.1–1.9 全部 built；1.9 的预发 hitl 待办已用本地等价环境收口（39 PASS / 0 FAIL / 3 SKIP + 浏览器确认队列与 worker 心跳）。按照 BMAD 流程，关闭 epic 需用户确认后执行。epic-gateway-delivery 已完成票务细化（covers R1–R5，9 个故事），等待前置 epic 关闭后从 2.1 tracer 开工。

## Pending Tasks
- 用户确认后关闭 epic-platform-baseline（结论：Done when 各条均有 2026-11-09 证据，见 story-9-plan.md 的 Verification 段）
- 关闭后从故事 2.1（Gateway 投递薄路径 tracer）开始 epic-gateway-delivery 实现
- 票务状态已校正：1.4、1.8 的 plan 由 `in-progress` 改为 `built`；1.9 于 2026-11-09 改为 `done`

## Important Constraints
- AGENTS.md §3 依赖方向：`domain/`、`application/` 禁 import gin/asynq/go-redis/zap/slog/viper（当前代码已满足）
- 应用配置只有 `configs/config.yaml` 一个来源（ADR 0001）；`DMS_QUEUE_` 前缀仅用于部署编排变量（如 `DMS_QUEUE_IMAGE_TAG`、`DMS_QUEUE_MONITOR_BIND`）与 Asynqmon 等第三方容器参数
- 敏感值（Redis 密码、htpasswd、config.yaml）不入库、不进镜像与构建上下文；`.env.example` 只放占位
- 版本固定：asynqmon 0.7.2、nginx-unprivileged 1.27.3-alpine；Asynqmon 不提供 username 环境变量（ADR 0001）
- 本地验证只用一次性 Redis（`docker run --rm -p 6379:6379 redis:7`），不连接共享或生产 Redis
- 集成测试默认由 Testcontainers 自启一次性 `redis:7-alpine`；CI 或无 Docker 环境可设置 `DMS_QUEUE_TEST_REDIS_ADDR` 指向一次性 Redis（不设密码、独立实例）

## Verification Status
- 已通过（story 记录）：`gofmt`、`go vet ./...`、`go test ./...`、`go build ./...`；`log/slog` 检索无匹配
- 1.4 断路验收（2026-11-07 实测）：Redis 起 `/readyz` 200；Redis 停或从未可达 `/readyz` 503、`/healthz` 200；证据见 `story-gateway-plan.md`
- 1.5 关闭验收（2026-11-07 实测）：一次性 Redis + Linux 容器 `docker stop` 发送 SIGTERM，空转与 200 条 ping 两种场景三阶段日志顺序正确、退出码均为 0；`go test -race ./...` 在 `golang:1.27.3` 容器通过（本机 windows/386 不支持 `-race`）；证据见 `story-worker-shutdown-plan.md`
- 1.6 集成测试（2026-11-07 实测）：`go test -tags integration ./...` 在本机 windows/386 通过（Testcontainers 自启 `redis:7-alpine`）；`DMS_QUEUE_TEST_REDIS_ADDR` 外部一次性 Redis 模式同样通过；`go vet -tags integration ./...` 通过；证据见 `story-redis-integration-plan.md`
- 1.7 CI 五阶段（2026-11-07 本地验证）：`gofmt -l .` 无输出、`go vet ./...`、`go build ./...`、`go test ./...` 全 ok；`go run golang.org/x/vuln/cmd/govulncheck@v1.9.0 ./...` 报告 No vulnerabilities found；集成测试 Testcontainers 模式（12.0s）与外部地址模式（5.0s）均通过；`-race` 本机 windows/386 不支持，留待 CI `golang:1.27.3` 容器执行（与 1.5 一致）；证据见 `story-ci-pipeline-plan.md`
- 1.8 Refactor sweep（2026-11-07 验证）：`gofmt -w .` 后 `gofmt -l .` 无输出；`go vet ./...`、`go build ./...`、`go test ./...` 全 ok；`TODO`/`FIXME` 仅 `docs/coding-standards.md` 规则说明命中；`internal/(queue|consumer|handler)` 与 `log/slog` 无匹配；证据见 `story-8-plan.md`
- 1.9 验收套件（2026-11-07 实测）：一次性 `redis:7-alpine` + 四容器 + 临时 htpasswd 下 `scripts/verify-baseline` 三次运行 —— 带监控凭据 PASS=39 FAIL=0 SKIP=3；无凭据 PASS=35 FAIL=0 SKIP=4 且退出码 0；四容器 healthy、镜像 tag=commit SHA、断路 `/readyz` 503、ping 往返与 correlation_id 贯通、日志无密钥、DB 隔离成立、反代 401/200、worker SIGTERM 退出码 0 并自动恢复；现场已完整恢复；证据见 `story-9-plan.md` 的 Verification
- 1.9 hitl 收口（2026-11-09 实测，HEAD `c9f315b8`）：WSL bash + 一次性 `redis:7-alpine` + 临时 `.env`/`configs/config.yaml` redis 段 + 临时 htpasswd 下 `scripts/verify-baseline` 得到 PASS=39 FAIL=0 SKIP=3、退出码 0；浏览器经反代确认队列 `default` Processed=2、Servers 页 worker active（心跳）；现场已完整恢复（`.env` 与 `configs/config.yaml` 原样还原，`git status` 干净）；证据见 `story-9-plan.md` 的 2026-11-09 Verification 段
- 未验证/未建：真实预发主机上的部署实跑（本次为本地等价环境，Redis 为一次性实例，未连接 192.168.10.120:6001）

## Known Issues / Deferred
- 日志暂缺 `env`/`version` 字段（1.1 review 已裁定 rejected：当前无多环境部署，需要时再补）
- 进程退出时 Zap `Sync` 对容器 stdout 返回 `invalid argument`，stderr 打印 `flush logs: sync /dev/stdout: invalid argument`；不影响退出码，既有问题，待后续统一处理
- `scripts/verify-baseline` 在 Windows 上必须在 WSL/Linux bash 执行；Git Bash 的 MSYS 路径转换会把容器命令里的 `/dev/null` 改写成 Windows 路径，导致第 2 节健康探针误判 FAIL（2026-11-09 实测，WSL 下同版本全绿）

## Next Action
1. 用户确认后关闭 epic-platform-baseline（Done when 已有 2026-11-09 本地等价环境证据）
2. 关闭后开工 epic-gateway-delivery 故事 2.1（Gateway 投递薄路径 tracer），票面见 `_bmad-output/initiative-queue-platform/tickets/epic-gateway-delivery/tickets/tickets.toml`
3. epic-gateway-delivery 收口后，initiative 的 epic 3（epic-worker-execution）才会解锁
4. 真实预发主机部署后仍建议实跑一次 `scripts/verify-baseline`，作为环境差异的补充证据