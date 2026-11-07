# dms-server-queue 技术栈清单

- 文档状态：初始技术选型基线
- 适用范围：`dms-server-queue`
- 原则：默认选型 + 按需引入，不为统一而堆砌依赖。

## 1. 核心技术决策

| 领域 | 选型 | 用途 | 状态 |
|---|---|---|---|
| 语言 | Go 1.27 | 主开发语言 | 已确定 |
| HTTP | Gin | 任务投递 API | 已确定 |
| Queue | Asynq | Redis 异步任务、重试、延迟任务 | 已确定 |
| Admin UI | Asynqmon | 队列运维管理 | 已确定 |
| Admin Proxy | Nginx (`nginxinc/nginx-unprivileged`) | Asynqmon 的 Basic Auth 反向代理 | 已确定（AD-13 允许） |
| Storage/Broker | 现有 Redis | Asynq 后端 | 已确定 |
| Deployment | Docker Compose | 部署与进程编排 | 已确定 |
| CI/CD | GitLab CI | 检查、测试、构建 | 已确定 |
| Architecture | Hexagonal | 业务与技术解耦 | 已确定 |

Go 版本必须以仓库 `go.mod`、Docker 构建镜像和 CI 镜像三者一致为准。若 Go 1.27 在目标构建环境不可用，应先确认可用版本并统一调整，不得让本地、CI 和生产构建版本漂移。

Asynqmon 反代固定使用 `nginxinc/nginx-unprivileged:1.27.3-alpine`，以非 root（uid 101）运行，监听容器内 8080。Asynqmon 不发布宿主机端口，只通过该反代访问；所有路径启用 Basic Auth，凭据为宿主机生成并以只读方式挂载的 htpasswd，镜像与仓库中不保存账号。反代默认仅绑定宿主机 `127.0.0.1:8091`，内网/VPN 场景通过 `DMS_QUEUE_MONITOR_BIND=IP:PORT` 调整；裸端口会绑定所有网卡，Compose 无法阻止。

## 2. 默认依赖建议

| 领域 | 推荐库/工具 | 模块路径 | 采用原则 |
|---|---|---|---|
| HTTP Router | Gin | `github.com/gin-gonic/gin` | Gateway 使用 |
| Queue | Asynq | `github.com/hibiken/asynq` | 核心队列引擎 |
| Admin UI | Asynqmon | `github.com/hibiken/asynqmon` | 按选定版本和集成方式部署 |
| Config | yaml.v3 | `gopkg.in/yaml.v3` | 单文件 YAML 配置，启动时严格解析和校验 |
| Logging | Zap | `go.uber.org/zap` | 结构化日志 |
| Validation | validator | `github.com/go-playground/validator/v10` | 对复杂请求结构做字段校验 |
| Assertions | Testify | `github.com/stretchr/testify` | 测试断言和 mock 辅助 |
| Concurrency | x/sync | `golang.org/x/sync` | 仅在需要 errgroup/semaphore 等能力时引入 |
| HTTP Client | Resty | `github.com/go-resty/resty/v2` | 需要调用外部 HTTP API 时引入 |
| Redis Client | go-redis | `github.com/redis/go-redis/v9` | 仅在应用需直接操作 Redis 时引入 |
| Metrics | Prometheus client | `github.com/prometheus/client_golang` | 监控阶段引入 |
| Tracing | OpenTelemetry | `go.opentelemetry.io/otel` | 需要跨服务追踪时引入 |
| Lint | golangci-lint | CI 工具 | 固定版本运行 |
| Vulnerability Scan | govulncheck | `golang.org/x/vuln/cmd/govulncheck` | CI 安全扫描 |

注意：表格列出的是候选默认项，不表示初始化时必须全部安装。实际版本应在实施时检查官方发布、Go 版本兼容性和维护状态，并通过 `go.mod` / `go.sum` 锁定。

## 3. Asynq 使用约定

Asynq 是任务队列的核心，不额外自研以下功能：

- 任务投递和消费。
- 重试与退避。
- 延迟任务。
- 任务超时。
- 队列优先级与并发配置。
- 任务唯一性/去重（按 Asynq 支持能力和业务需求评估）。
- 任务状态管理。

业务层只依赖项目定义的 `TaskPublisher` 等端口，不直接依赖 Asynq 类型。Asynq Adapter 负责把业务命令转换成 Asynq Task。

Asynq 的具体选项必须按当前锁定版本的 API 和官方文档确认，不得让 AI 凭印象猜测函数或选项。

## 4. Redis 使用约定

- Redis 是 Asynq 的后端，不在本项目中默认另起 Redis。
- 生产连接参数写在 `configs/config.yaml`，该文件不入库。
- 需明确隔离策略：独立 DB、独立 key prefix 或独立 Redis 实例，按现有 Redis 运维条件决定。
- 如果业务需要直接访问 Redis，使用 go-redis；不要通过非公开方式获取 Asynq 内部 Redis 连接。
- 不在业务代码中到处创建 Redis Client；通过 Composition Root 创建并管理生命周期。

## 5. 日志与配置

### Zap

- 使用结构化日志。
- 生产环境输出 JSON。
- 开发环境可使用易读编码。
- 统一注入 logger，不使用散落的全局 logger。
- 统一添加 service、environment、version 等字段。
- 禁止记录密钥和完整认证信息。

### YAML 配置

- 配置结构应强类型化，并在启动时校验。
- 应用只读取 `configs/config.yaml`，不再从环境变量覆盖配置。
- 未知配置字段视为错误，避免拼写错误被静默忽略。
- `configs/config.yaml` 不入库，`configs/config.example.yaml` 只包含占位值。
- 环境变量仅用于 Compose 部署编排与 Asynqmon 监控容器的 CLI 参数，与应用配置无关。
- 该决策已通过 ADR 正式修订 AD-8，见 `docs/adr/0001-config-source-yaml.md`。

## 6. 测试技术栈

| 类型 | 工具 | 说明 |
|---|---|---|
| 单元测试 | `testing` | Go 标准测试框架 |
| 断言 | Testify | 按需使用 |
| Mock | 手写小型 fake 优先；复杂场景可用 mock 工具 | 不为简单接口生成大量 mock |
| 集成测试 | Testcontainers 或 CI Redis 服务 | 测试真实 Redis/Asynq 行为 |
| 覆盖率 | `go test -cover` | 关注关键业务路径 |

## 7. 暂不默认引入的库

以下工具可能有价值，但第一阶段不默认引入：

- GORM / Ent：当前队列平台没有已确认的关系型数据库需求。
- Casbin：只有出现多角色、多资源权限模型时再引入；初期投递 API 使用明确的服务间认证和授权策略。
- Cron：周期性任务优先评估 Asynq Scheduler，避免双重调度系统。
- ants / pond：不要默认引入 Goroutine Pool；先使用 Go 原生并发和 Asynq 并发控制。
- retry-go：队列任务重试优先使用 Asynq 原生机制。
- gobreaker：只有外部依赖故障确实需要熔断时再引入。
- Sonic / jsoniter：先使用 `encoding/json`，有基准测试证明瓶颈后再替换。
- Swagger：API 契约稳定且确有文档生成需求时再引入。

## 8. 版本管理与升级

- 所有 Go 模块版本由 `go.mod` / `go.sum` 管理。
- 不使用浮动版本或未审查的 pseudo-version 作为长期生产依赖。
- 升级核心依赖前检查 changelog、breaking changes、安全公告和 Go 版本要求。
- 核心依赖升级必须运行单元测试、集成测试和构建。
- 不在一次无关业务提交中批量升级大量依赖。
- `go mod tidy` 后检查 `go.mod` 和 `go.sum` 差异。
- CI 工具（Go、golangci-lint、govulncheck、Docker 基础镜像）也应固定版本或受控升级。

## 9. 技术选型变更流程

需要替换 Gin、Asynq、Redis 或其他已确认技术时，提交 ADR，至少说明：

1. 当前方案及遇到的问题。
2. 候选替代方案。
3. 维护状态、许可证、安全性和兼容性。
4. 性能、可靠性和运维成本。
5. 迁移方案及回滚方案。
6. 对 PHP Producer、任务协议和现有任务的影响。
