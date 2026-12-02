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

## 2026-11-09

### D-009：epic-gateway-delivery 采用「端口 + 用例 + Gin handler」分层

- 摘要：故事 2.1 tracer 确立了 Gateway 投递的分层结构 —— `internal/application/port/task_publisher.go` 定义 `TaskPublisher` 端口（`EnqueueTask`），`internal/application/usecase/enqueue_task.go` 编排用例（查注册表、补 correlation_id、调用端口），`internal/adapter/outbound/asynq` 实现端口，`internal/adapter/inbound/http` 的 Gin handler 把 HTTP 请求翻译为用例输入。
- 理由：符合六边形架构（Domain/Application 不感知 Gin/Asynq）；2.2–2.5（校验、认证失败、限流、幂等）均在同一用例与 handler 上扩展，无需重构。
- 认证：`configs/config.yaml` 的 `gateway.auth.producers[]`（id/key_sha256/active）为唯一认证来源，启动校验唯一性与格式；中间件用 SHA-256 + `crypto/subtle.ConstantTimeCompare` 比对，Key 明文不入日志；401/403 基础语义随 2.1 落地，完整矩阵与日志脱敏由 2.3 补齐。
- Gin 接管 gateway 全部路由，`/healthz` `/readyz` 从 stdlib `http.ServeMux` 迁移，不保留双路由。

### D-010：认证失败语义与 Key 安全边界

- 摘要：故事 2.3 确定 —— 401 统一使用 `AUTH_FAILED`，403 使用 `PRODUCER_MISMATCH`，响应体复用 `{code,message,request_id}`；认证中间件遍历全部 producer（含 inactive）做常量时间比较后，未知 Key 与已吊销 Key 统一返回 401，避免响应差异泄露 Key 状态；`key_sha256` 在启动时要求格式合法且唯一，重复哈希直接拒绝启动。
- 理由：日志脱敏与吊销语义是跨服务可依赖的安全契约；统一 401 可防止攻击者探测某 Key 是否存在或是否被吊销；重复哈希会使 Key→producer 绑定不确定，必须在启动阶段暴露配置错误。
- 日志边界：认证失败只记录 `reason`、`remote_addr` 与调用方声明的 `producer_id`，任何级别都不得记录 Key 明文、哈希或完整 Authorization 头。

### D-011：投递限流采用进程内 per-producer 令牌桶

- 摘要：故事 2.4 采用 `golang.org/x/time/rate` 为每个 active producer 建立独立令牌桶，配额由 `gateway.rate_limit.rps`/`burst` 配置（默认 rps=100、burst=rps）；超限返回 429 `RATE_LIMITED` 并带 `Retry-After`。
- 理由：实现简单、无额外基础设施依赖，且能满足单实例下的 producer 隔离；使用 `Reserve()` 的等待时长生成准确的 `Retry-After`，拒绝时取消预留避免占用后续令牌。
- 已知局限：多副本部署时每个副本各自限流，总配额随副本数放大；epic AD-6 已接受该 v1 局限，不引入 Redis 分布式限流。若后续需要全局配额，必须先提出 ADR。

### D-012：投递幂等采用「先查 + 先入队后 SETNX」与 producer/task_type 作用域

- 摘要：故事 2.5 新增 `IdempotencyStore` 端口与 go-redis 适配器；Redis key 为 `dmsq:idem:{producer_id}:{task_type}:{key}`，TTL 由 `gateway.idempotency.ttl` 配置（默认 5m）。编排严格遵循 AD-7：先 `Get` 缓存，命中直接返回首次结果且不重复入队；未命中先 `EnqueueTask`，成功后再用 `SET NX` 写入映射。
- 理由：先入队确保幂等记录只对应真实存在的任务；SETNX 提供原子占位；写失败方（并发竞争输家）转而读取胜者结果，保证同一幂等键最终返回同一 `task_id`。Enqueue 或存储失败一律返回 503 `REDIS_UNAVAILABLE` 且不写记录，使失败重试仍可正常投递。
- 作用域：按 producer + task_type 拼接进 key，避免跨 producer 或跨任务类型使用相同幂等键时错误命中。
- 明确不做：不使用 Asynq `Unique` 机制替代业务幂等（Asynq 的 Unique 作用域与 TTL 语义无法表达「返回首次响应体」）；也不在幂等记录中保存请求 Payload 或敏感信息。
- 资源边界：Redis 客户端由 Composition Root 创建一次，`/readyz` 探测与幂等存储共享，适配器不再自行建连。

### D-013：Gateway 集成测试复用基线 Testcontainers 模式并用机器证据断言幂等

- 摘要：故事 2.6 在 `internal/adapter/inbound/http` 新增 `//go:build integration` 测试，`TestMain` 默认由 Testcontainers 启动一次性 `redis:7-alpine`，设置 `DMS_QUEUE_TEST_REDIS_ADDR` 时复用外部一次性 Redis；默认 `go test ./...` 不启动容器。
- 装配方式：按 Composition Root 真实装配（共享 go-redis 客户端、Asynq 发布端口、幂等存储、`EnqueueTask` 用例与 Gin 路由），并启动真实 Worker 验证任务执行；不修改生产代码。
- 幂等证据：重复投递用例不启动 Worker，通过 Asynq Inspector 的队列 pending 增量证明「只入队一条」；TTL 用例把窗口设为 1s，轮询 `dmsq:idem:{producer}:{task_type}:{key}` 消失后再投递，避免固定 sleep 造成脆弱测试。
- 503 证据：发布路径指向本机关闭端口并设置 1s 超时，pinger 固定成功以隔离故障来源，确保验证的是 Enqueue 失败映射而非就绪探测。
- 代价：`go test -tags integration ./...` 下每个含 `TestMain` 的包各启动一个 Redis 容器（http 与 worker）；CI 通过外部地址模式只使用 GitLab 服务容器一个实例，因此该代价仅存在于本地全量运行。

### D-014：跨服务契约以实现与测试为唯一事实来源，版本化到 docs/api-contract.md

- 摘要：故事 2.7 新增 `docs/api-contract.md`（v1），覆盖请求头、请求体、成功响应、错误码表、限流、幂等、`system:ping` 任务契约、健康端点、配置摘要、兼容规则，并附「状态码 ↔ 具名测试」映射表。
- 事实来源：文档只记录已实现且已有测试断言的行为；请求字段为 `data`，成功响应字段为 `task_id/queue/task_type/producer_id`，不记录 PRD 早期草案中的 `payload` 与 `enqueued_at`。`Content-Type` 未被强制校验，因此不能写成必填。
- 稳定项：路径、请求头名称、字段名、错误码、`dmsq:idem:` 前缀、`X-Request-ID`、`Retry-After`。破坏性变更必须升版并提供迁移期；新增任务类型必须登记并补齐成功/失败/重试/幂等/参数校验测试。
- 载体：`_bmad-output/` 被 gitignore，仅作规划材料；跨服务契约以 `docs/api-contract.md` 与仓库测试为准，防止规划文档漂移成为「唯一真相」。
- 示例配置：`configs/config.example.yaml` 由 `TestLoadExampleConfig` 实际加载，确保 auth/rate_limit/idempotency/max_payload 配置段始终可解析。

### D-015：Gateway 验收使用容器内 nc 原始 HTTP 探针与一次性 gateway 副本

- 摘要：故事 2.9 新增 `scripts/verify-gateway`。预发 gateway 只监听容器内 `127.0.0.1:8080`、不发布宿主机端口，且 busybox `wget -S` 在 4xx/5xx 时既不写响应体也不打印完整响应头；因此探针在目标容器内用 `nc` 发送原始 HTTP/1.1，自行解析状态行、头与响应体，从而可以断言错误码、`request_id` 与 `Retry-After`。
- FIFO 保活：busybox `nc` 在 stdin EOF 时会关闭套接字写方向，Go 1.20+ 服务端检测到客户端断开后取消请求 context（实测表现为幂等路径间歇性 503，`context canceled`）。脚本改为用 FIFO 写入请求并保持写端打开，轮询到响应体以 `}` 结尾后关闭写端。生产语义不变：客户端主动断开导致请求 context 取消是预期行为。
- 一次性副本：短 TTL 与 Redis 断路 503 不停共享 Redis、也不等待真实 5m 窗口，而是复制真实配置分别只改 `idempotency.ttl: 2s` 与 `redis.addr: 127.0.0.1:63979`，启动一次性 gateway 容器验收后删除；配置文件 `chmod 644` 以适配容器内非 root 用户。
- 安全边界：API Key 只经 `DMS_QUEUE_GATEWAY_API_KEY` 传入且不打印；共享 Redis 只读（PING/EXISTS/TTL/LLEN）；429 用未注册任务类型消耗令牌但不入队；不执行 `docker compose down`。
- hitl：自动化证据完成后仍需在预发环境人工执行并确认日志无 API Key，验收未通过前不标记故事完成。

### D-016：Worker 执行语义（PermanentError + Handler 接口化 + SkipRetry 翻译 + timeout 安全网 + retry 耗尽 WARN）

- 摘要：epic-worker-execution 故事 3.1–3.3 确定完整 Worker 执行语义 —
  **3.1 PermanentError 分类**：Domain 层建立 `PermanentError` struct（纯 `errors` 标准库），Registry.Definition 增加 `Handler TaskHandler` func（`func(ctx context.Context, env Envelope) error`）。Worker 适配器按 Handle 内错误分类：信封 decode/validate 失败、未注册 task_type、Handler 为 nil、Handler 返回 PermanentError → 翻译为 `asynq.SkipRetry`（直达 dead、不重试）；Handler 返回普通 error → Asynq 默认指数退避。ServeMux 用 middleware 接管未匹配类型，让其也走 Lookup → PermanentError → SkipRetry 路径。
  **3.2 context.WithTimeout 安全网**：Gateway 出站已在 EnqueueTask 时带 `asynq.Timeout(definition.Timeout)`（Asynq Server 层面自动生效）；Worker handle 内在分发 Handler 前再加一层 `context.WithTimeout(ctx, definition.Timeout)` 安全网，值与 Gateway 侧完全相同。Handler 总能拿到带 deadline 的 ctx（即使 Asynq Server 层面的 timeout 因任何原因不生效）。Handler 返回 `context.DeadlineExceeded` 时，Worker 日志加 `deadline_exceeded: true` 字段；DeadlineExceeded 归类为可恢复错误（下游慢不是永久不可用），走 Asynq 重试路径。
  **3.3 retry 耗尽 WARN 日志**：Worker handle 内读取 `asynq.GetRetryCount(ctx)` 对比 `definition.MaxRetry`，当 `retry_count >= max_retry - 1`（最后一次重试前或之后）时输出 WARN（字段：task_id、task_type、queue、retry_count、max_retry、producer_id、elapsed_ms）。WARN 只在可恢复错误路径输出；PermanentError/SkipRetry 路径直达 dead 不重试，不输出 WARN。Worker 不干预 Asynq 耗尽后进 dead 的逻辑（完全由 Asynq 负责）。
- 理由：AD-3 要求 Permanent 错误不重试、超过 max_retry 进 dead 并记录 WARN；Adapter 层翻译 Asynq 特定语义（SkipRetry）是合理边界（Domain 不知道 Asynq）；Handler 接口化避免每加新任务类型都改 Worker switch case，符合 AD-2 "注册表驱动"；context.WithTimeout 安全网让 context 取消行为独立于 Asynq 版本，Handler 总能拿到带 deadline 的 ctx。
- 已知局限：当前 Worker 的 retry 依赖 Gateway 正确设置 MaxRetry（请求显式 > 注册表默认 > 全局 5）；若有人绕过 Gateway 直接 Enqueue，默认用 Registry MaxRetry（5）；Handler=nil 也分类为 PermanentError → SkipRetry，若未来动态注册表/插件化需重新考虑；Registry.RegisterType 是公开方法，生产代码不应调用。

## 2026-11-10

### D-017：出站任务（email:send / http:post）的配置、SSRF 与错误分类

- 摘要：epic-first-task-types 故事 4.1–4.3 建立两条出站任务类型的完整语义。
  **配置**：`config.email`（`host`/`port` 默认 587/`username`/`password`/`from_addr`/`template_dir`/`idempotency_ttl` 默认 24h/`ssl` 默认 false）与 `config.http_outbound`（`timeout` 默认 30s/`allowed_schemes` 默认 `http,https`/`ssrf_blacklist` 为空时代码固化默认/`idempotency_ttl` 默认 24h）。SMTP 密码只经 `configs/config.yaml` 或部署 Secret 注入，示例文件只留占位。
  **SMTP 加密方式**：`email.ssl: true` 使用隐式 TLS（SMTPS，典型端口 465），由 `tls.Dialer` 在建立连接时完成握手，之后不再执行 STARTTLS；`email.ssl: false` 建立明文连接，仅当服务器声明 `STARTTLS` 扩展时升级（典型端口 587）。两种模式均要求 `MinVersion: TLS 1.2` 且 `ServerName` 取 `email.host` 以完成证书主机名校验。不提供「明文且不升级」的降级开关，避免凭据裸传。
  **SSRF 防护**：Domain 层 `task.SSRFCheck(rawURL, schemes, blacklist)` 依次执行 scheme 白名单 → `localhost` 别名显式拒绝 → DNS 解析全部 IP → 默认黑名单 `127/8`、`10/8`、`172.16/12`、`192.168/16`、`169.254/16`、`0.0.0.0/8`、`::1/128`、`fc00::/7`、`fe80::/10`、`::/128` 逐一 `net.IPNet.Contains`。命中黑名单或非法 scheme 返回 `PermanentError`（SkipRetry 直达 dead）；DNS 解析失败返回普通 error（Handler 转可恢复，指数退避）。
  **错误分类**：`email:send` — SMTP dial timeout / DNS 失败 / 对端拒信 → 可恢复；SMTP auth fail → `PermanentError`（凭据错重试无法自愈，当前实现已按 PermanentError 处理，若运维反馈个别服务器存在瞬时认证抖动再改为可恢复）；模板不存在/渲染失败 → `PermanentError`。`http:post` — 对端 5xx / 408 / 429 → 可恢复；对端 4xx（408/429 除外）→ `PermanentError`；SSRF 命中 → `PermanentError`。408/429 例外的理由：二者是标准重试信号（请求超时、限流），与其它 4xx「请求本身错误」语义不同。
  **Handler 执行顺序**：decode → payload 校验 → SSRF（仅 http:post）→ 业务幂等 `Mark` → 出站调用 → 状态码/错误分类。校验先于幂等，避免无效 payload 占用幂等键。
  **两套幂等隔离**：Gateway 投递幂等 key 为 `dmsq:idem:{producer}:{task_type}:{key}`（保存首次 `TaskResult`，TTL `gateway.idempotency.ttl` 默认 5m）；业务执行幂等 key 为 `dmsq:biz:{business_id}`（仅布尔标记，TTL 由出站配置默认 24h）。前缀不同、语义不同，互不替代。
- 理由：出站目标由调用方决定，SSRF 属于安全业务规则而非传输细节，放在 Domain 便于复用与单测；错误分类遵循 AD-3「永久错误不重试」；校验先于幂等保证 dead 任务不污染幂等记录。
- 已知局限：SSRF 校验后到实际连接之间仍存在 DNS rebinding 时间窗（DNS 二次解析可能返回不同 IP），v1 未实现「解析即固定 IP 连接」；如安全等级提高需单独设计受控 Transport。`net.LookupIP` 使用默认 resolver 与默认 context，无法按单次请求设置解析超时。

## 2026-11-11

### D-018：任务历史 MySQL 旁路（tracer）

- 相关 ADR：`docs/adr/0002-task-history-mysql.md`
- 摘要：epic-task-history 故事 1 建立成功终态历史的完整最小闭环 —
  **端口形状**：Application 层只新增 `port.TaskHistoryRecord`（`task_id`/`task_type`/`queue`/`producer_id`/`correlation_id`/`retry_count`/起止时间/`duration_ms`/`data`/`data_truncated`/`status`）与 `TaskHistory.Record(ctx, record) error`，不暴露 MySQL 或 `database/sql` 类型。
  **写入口位置**：成功钩子放在 Worker 适配器（`handle` 输出 `task completed` 之后），因为 `task_id`/`queue`/`retry_count`/起止时间只有该处可得；后续最终失败写入（故事 2）复用同一位置。
  **独立超时**：使用 `context.WithoutCancel(ctx)` 派生 2s 超时，任务因超时被取消后历史仍可落库；`history == nil`（未配置或打开失败）直接跳过。
  **失败语义**：任何历史写入错误只输出 WARN（含 `task_id`/`task_type`/`queue`），任务仍返回 nil；MySQL 启动时不可达只 WARN 并禁用历史，不阻塞 Worker 启动与消费，也不进入 `/readyz`。
  **64KB 策略**：`data` 原样存 JSON；恰好 65536 字节保留，超过则 `data = NULL`、`data_truncated = 1` 并输出 WARN；Worker 与适配器共用 `port.TaskHistoryMaxDataBytes` 常量。
  **配置缺失**：`mysql` 整节缺失时 `MySQL.Enabled = false`，Composition Root 输出一次 `task history disabled: mysql config missing`，进程正常启动。
  **DDL 归属**：表结构只由 `migrations/0001_create_queue_task_history.sql` 提供并人工执行，应用账号只需该表的读写权限，不需要 DDL 权限；不引入 ORM 与自动迁移。
  **驱动连接方式**：使用 `mysql.NewConnector` + `sql.OpenDB`，不拼接 DSN 字符串；避免密码含 `@`/`/`/`?` 时解析失败，也避免连接串（含密码）出现在错误信息或日志中。
- 理由：历史写入是旁路能力，必须与任务结果解耦；成功/失败终态只有 Worker 知道，放在适配器比包一层 Handler 更直接；独立超时避免「任务已超时取消 → 历史也写不进去」；DDL 与应用权限分离降低生产账号权限。
- 已知局限：best-effort 不重试、不补录；Worker 在「`task completed`」与「历史写入」之间崩溃会缺失该条记录；`data` 可能含收件人/URL 等业务数据，历史表需按业务数据等级管控访问；`data` 截断只告警不改变任务结果。

### D-019：最终失败终态写入、失败判定与 error_message 脱敏

- 相关 ADR：`docs/adr/0002-task-history-mysql.md`
- 摘要：epic-task-history 故事 2 在同一 Worker 终态钩子补齐 `failed` 记录 —
  **写入位置**：`worker.handle` 内的通用 `recordTerminal`（成功与失败共用），只有该处同时拿到 `task_id`、`queue`、`retry_count`、实际 max retry 与 envelope；不记录每次重试尝试。
  **失败判定**：永久错误（未注册类型、信封 decode/validate 失败、Handler 未注入、Handler 返回 `PermanentError`）保持 `asynq.SkipRetry` 并立即写一条 `failed`；可恢复错误仅在 `retry_count >= max_retry` 时写 `failed`，其中 `max_retry` 取 `asynq.GetMaxRetry(ctx)`（Gateway 可显式传入 `max_retry`），不可用时回退 `Definition.MaxRetry`。超时（`context.DeadlineExceeded`）按可恢复错误处理，耗尽时同样写 `failed`。
  **信封缺失**：未注册类型与 decode 失败拿不到信封时仍写记录（`producer_id`/`correlation_id` 留空、`data` 为 NULL），保证 dead 任务可按 `task_id` 追溯。
  **error_message**：新增 `port.TaskHistoryMaxErrorMessageBytes = 1024`；`sanitize.go` 先对 `password/passwd/token/secret/authorization/cookie/api_key` 形式的键值脱敏为 `***`（支持查询串、JSON、`Authorization: Bearer`），再按字节截断并用 `strings.ToValidUTF8` 保证 UTF-8 有效。成功记录不写 `error_message`（适配器写 NULL）。
  **迁移**：`migrations/0002_add_queue_task_history_error_message.sql` 以 `ALTER TABLE` 追加 `VARCHAR(1024) NULL` 列，人工执行；UPSERT 列集合同步增加 `error_message`。
  **旁路语义不变**：任何历史写入错误只 WARN，`SkipRetry`/原始 error 返回值与 Asynq 归档语义不变；写入仍使用 `context.WithoutCancel` + `mysql.write_timeout`。
  **data 原样风险**：按 2026-11-11 用户决策，`data` 继续原样入库、不脱敏（延续 5.1），epic「不保存认证头」的偏差作为已知风险；历史表按业务敏感数据等级管控访问权限。
- 理由：失败终态只有 Worker 知道，放在同一终态钩子避免重复实现；以 Asynq 实际 max retry 判定可避免把中间重试误判为最终失败；脱敏与截断统一放在入库前，保证端口调用方不需要重复处理。
- 已知局限：脱敏是模式匹配，无法识别自由文本中的任意秘密；`error_message` 截断可能丢失尾部上下文；MySQL 不可用期间失败历史不补录；`data` 未脱敏意味着历史表访问权限必须严格控制。

## 2026-11-12

### D-020：历史保留 90 天与每日批量清理

- 相关 ADR：`docs/adr/0002-task-history-mysql.md`
- 摘要：epic-task-history 故事 3 建立历史保留与清理闭环 —
  **归属**：调度与批量策略属于业务编排，放在 Application 用例 `CleanupTaskHistory`；端口只新增 `port.TaskHistoryMaintenance.DeleteExpired(ctx, before, batchSize)`，MySQL 适配器只实现「删除早于 cutoff 的一批」；goroutine 生命周期与等待退出放在 Composition Root（`cmd/dms-queue`）。
  **删除条件与索引**：固定 `completed_at < now - retention`，使用 `idx_queue_task_history_completed_at`；SQL 为 `DELETE ... WHERE completed_at < ? ORDER BY completed_at LIMIT ?`，每批一条短语句自动提交，不开跨批长事务、不做全表锁。
  **默认值与校验**：`mysql.retention=2160h`（90 天）、`cleanup_interval=24h`、`cleanup_batch_size=1000`；三者必须为正数，非法值启动失败；沿用 `mysql_fileConfig` + `parseMySQLDuration` 的配置模式。
  **调度**：Worker 启动即清理一次，之后按 ticker 周期执行；每批前检查 ctx 取消，`worker.Run` 返回后 `runWorker` 先 `stop()` 取消清理、`wg.Wait()` 等待 goroutine 退出，再关闭历史适配器。
  **失败语义**：任一 DELETE 失败只输出 WARN（含 batch_size、已删除数、retention 与错误摘要），结束本轮并在下一周期重试；不退出 Worker、不影响任务执行与历史写入。
  **多副本安全**：删除是幂等操作，两个 Worker 并行清理不报错；已删除行对另一方表现为 0 行，合计删除数等于过期行数，无重复副作用。
  **权限变化**：应用账号在既有 `SELECT/INSERT/UPDATE` 之外需要 `DELETE` 权限（仅限 `queue_task_history`），仍不需要 DDL 权限。
- 理由：批量删除避免一次性长事务锁表与主从延迟；端口最小化让应用核心不感知 MySQL；清理只作为旁路维护，失败不能影响任务主链路。
- 已知局限：清理粒度只有「按时间」，无法按 producer/queue 选择性保留；无归档与回填；多副本同时启动会重复执行首轮清理（幂等但产生额外扫描）。

### D-021：任务历史验收脚本的证据边界、临时写库与故障演练

- 相关计划：`_bmad-output/initiative-queue-platform/tickets/epic-task-history/tickets/story-scripts-verify-task-history-plan.md`
- 摘要：epic-task-history 故事 5 新增 `scripts/verify-task-history`，用发布后镜像在预发栈上产出可复核的运行态证据 —
  **证据边界**：脚本只覆盖「运行态可机器判定」的部分（成功/永久失败终态行、同 `task_id` UPSERT 不增行、MySQL 不可达仅告警、启动清理可见、日志脱敏）；字段级边界、错误分类与清理批量循环仍以单元/集成测试为事实来源，脚本不重复实现业务断言。
  **MySQL 访问**：复用 `verify-email-http` 的一次性容器模式，使用 `mysql:8.4` 客户端镜像执行 `SELECT` 与必要的临时 `INSERT/DELETE`；不要求验收机安装 MySQL 客户端。密码只从 `configs/config.yaml` 读取，经 `MYSQL_PWD` 环境变量传入容器，不进入 argv、日志或脚本输出。
  **临时写库**：只允许 `hitl-<RUN_ID>*` 前缀的临时行，用于同 `task_id` 两次 UPSERT 与过期清理验证；脚本用 `trap`（EXIT/INT/TERM）删除全部临时行，异常中断后仍应保持共享表干净。脚本不修改 5.1–5.4 的业务写入语义。
  **MySQL 不可达演练**：不停止共享 MySQL、不修改仓库配置；复制一份只改 `mysql.host/port` 到不可达端口的临时配置，通过 `docker compose -f docker-compose.yml -f <临时 override> run` 启动一次性 worker，投递 `system:ping` 后断言 WARN `task history disabled` 与任务 `task completed`（真实库是否无记录只作 info，不作为证据）；演练先停止本机 `queue-worker`，结束后无论成败都恢复并等待 healthy。
  **Redis 边界**：脚本自身不写、不清空共享 Redis，只读 `pending/retry/archived` 与 `asynq:{queue}:t:<task_id>`；验收任务执行过程产生的业务幂等键属于正常任务副作用，不视为脚本写操作。
  **脱敏检查**：对 gateway/worker/asynqmon/asynqmon-proxy 与一次性 worker 日志全量检查 API Key、MySQL 密码、DSN 形式（`mysql://`/`@tcp(`/`?parseTime`）及任务 `data` marker；任一命中即 FAIL。
- 理由：MySQL 不可达与清理可见性无法用纯 Go 集成测试在真实发布镜像上取证；一次性容器与临时配置能提供同等证据强度，同时避免要求验收机安装客户端、避免停共享依赖。
- 已知局限：脚本要求 Docker 与 Compose v2，且在 Windows 上需在 WSL/Linux bash 执行（临时配置挂载与路径转换约束与既有验收脚本一致）；MySQL 不可达演练会短暂停止本机 worker，若环境存在多个 worker 副本，投递可能被其他副本消费；临时配置只改写 host/port，不会验证其他 MySQL 配置项。

## 2026-12-01

### D-022：Centrifugo Consumer 改为连接令牌自动订阅 + 多 Handler 分发

- 相关文档：`docs/centrifugo.md`、`.trae/specs/centrifugo-consumer/`（原主动订阅方案，已由本决策修订）
- 摘要：
  **订阅模型**：Consumer 不再主动调用 `client.NewSubscription`/`Subscribe`，也不再为每个频道单独签发订阅令牌（`subscription_token`）。Centrifugo 在连接认证成功后，依据连接令牌（Connection Token）中的 `channels` claim 自动完成订阅；Consumer 只携带一个连接令牌建立 WebSocket 连接。
  **多 Handler 分发**：`Consumer` 维护 `map[channel]Handler`，通过 `RegisterHandler(channel, h)` 注册；收到自动订阅频道的 Publication（`client.OnPublication`）后按 `event.Channel` 分发到对应 Handler。当前仅迁移并注册 `$device:events`→`device:message` 的 `deviceMessageHandler`；`$device:raw`/`$device:status`/`$device:command` 等新频道须先定义其任务契约（Domain 任务类型 + Payload + 校验 + Worker Handler）再注册，不编造业务规则。
  **连接三态**：维护 Connecting / Connected / Ready（配置 `centrifugo.channels` 列出的期望频道全部收到 `OnSubscribed` 事件即 Ready）；每次 `OnConnecting`/`OnConnected`/`OnDisconnected` 重置订阅追踪集合，重连后重新计算 Ready。连接令牌的 `channels` 与配置不一致时只 WARN，不阻塞连接。
  **配置破坏性变更**：`centrifugo.channel`（字符串）改为 `centrifugo.channels`（列表，空则默认 `["$device:events"]`）；移除 `centrifugo.subscription_token`。因配置加载使用 `yaml.KnownFields(true)` 严格模式，仍含旧键的配置会加载失败，部署前必须迁移配置。
- 理由：连接令牌自动订阅是 Centrifugo 原生能力，单一令牌承载多频道授权，避免为每个频道维护订阅令牌与主动订阅生命周期；多 Handler 分发让单连接可处理多频道且各频道业务解耦，符合六边形架构（Consumer 只做连接与分发，业务投递由 Handler 经 UseCase 完成）；三态 Ready 区分「连接成功」与「全部频道就绪」，避免业务在自动订阅完成前误判可用。
- 已知局限：`consumer` 子命令当前无 HTTP 服务，`Ready()` 仅用于日志与可观测性，暂不暴露 `/readyz`；PUB/SUB 无确认语义，Handler 错误只记录日志不重试（与原行为一致）；端到端联调需真实 Centrifugo 环境，CI 只覆盖分发与状态机单测。
