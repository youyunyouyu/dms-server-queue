# dms-server-queue 架构设计

- 文档状态：初始架构基线
- 项目：`dms-server-queue`
- 架构风格：六边形架构（Ports & Adapters）
- 核心组件：Go、Gin、Asynq、Redis、Asynqmon、Nginx 反代

## 1. 项目定位

`dms-server-queue` 是独立异步任务平台，为现有 PHP EasySwoole 服务 `dms-server` 提供统一的任务投递入口。

目标：

1. 将耗时、可重试或不适合在 HTTP 请求内同步完成的工作移出主业务请求链路。
2. 让 PHP 业务系统只需调用稳定的 HTTP API，无需直接管理 Worker。
3. 由 Go Worker 消费任务，并按任务类型分发到对应处理器。
4. 利用 Asynq 提供队列、重试、延迟执行、任务超时和任务管理能力。
5. 让任务业务逻辑与 Gin、Redis、Asynq 等技术实现解耦。

非目标（初期不做，除非后续明确提出）：

- 自研消息队列或调度引擎。
- 自研重试、延迟队列和死信队列底层机制。
- 一开始就拆分为多个微服务。
- 引入数据库作为任务队列的第二套持久化系统。
- 将 Asynqmon 当作面向外部客户的业务管理后台。

## 2. 系统上下文

```mermaid
flowchart LR
    PHP["dms-server<br/>PHP EasySwoole"] -->|"HTTP + JSON / Auth"| GW["dms-server-queue Gateway<br/>Gin"]
    GW --> APP["Application Use Case"]
    APP --> PORT["Task Publisher Port"]
    PORT --> ASYNQ["Asynq Adapter"]
    ASYNQ --> REDIS[("Existing Redis")]
    REDIS --> WORKER["Asynq Worker"]
    WORKER --> HANDLER["Task Handler Adapter"]
    HANDLER --> USECASE["Application / Domain Logic"]
    MON["Asynqmon"] -. "monitor" .-> REDIS
    PROXY["asynqmon-proxy<br/>Nginx + Basic Auth"] -->|"HTTP 8080"| MON
    OPS["运维人员<br/>内网 / VPN"] -->|"HTTP Basic Auth"| PROXY
```

说明：

- `dms-server` 是任务生产者（Producer）。
- Gateway 负责认证、参数校验、幂等键/任务唯一性策略和任务投递。
- Asynq 负责任务存储、调度和分发。
- Worker 负责消费任务并调用应用用例。
- Asynqmon 用于运维人员观察队列和任务状态；其访问必须受网络和认证保护。
- Asynqmon 不发布宿主机端口，只通过 `asynqmon-proxy`（固定版本的非 root Nginx，全部路径 Basic Auth）访问；反代默认绑定宿主机 `127.0.0.1:8091`，内网/VPN 场景用 `DMS_QUEUE_MONITOR_BIND=IP:PORT` 调整，凭据为宿主机 htpasswd 只读挂载。
- Redis 复用现有实例，但应使用独立 Redis DB（若部署环境允许）或独立 key prefix/namespace，并确认 Asynq 的隔离配置，避免与其他业务键冲突。

## 3. 六边形架构与依赖方向

核心规则：外层依赖内层，内层不依赖外层。

```mermaid
flowchart TB
    subgraph OUT["Adapters / 外部适配器"]
      HTTP["Gin HTTP Adapter"]
      ASQ["Asynq Producer Adapter"]
      CON["Asynq Consumer Adapter"]
      CFG["Config / Logger Adapter"]
    end
    subgraph CORE["Application Core"]
      UC["Use Cases"]
      PORTS["Ports / Interfaces"]
      DOM["Domain Types & Rules"]
    end
    HTTP --> UC
    UC --> PORTS
    ASQ -. "implements" .-> PORTS
    CON --> UC
    UC --> DOM
```

### 3.1 Domain

职责：

- 定义任务类型、业务实体、值对象和领域规则。
- 定义稳定的领域错误。
- 不依赖 Gin、Asynq、Redis、Viper、Zap 等基础设施。

### 3.2 Application

职责：

- 实现用例，例如 `EnqueueTask`。
- 编排校验、权限判断、任务发布和结果映射。
- 定义应用层需要的端口接口。
- 不直接调用 Redis 或 Asynq。

### 3.3 Ports

由核心定义所需能力，例如：

- `TaskPublisher`：发布任务。
- 如确有需要，再增加 `TaskInspector`、`Clock` 或业务服务接口。

接口应由使用方定义，保持小而清晰。不要为了每个结构体都创建接口。

### 3.4 Adapters

- HTTP Adapter：Gin 路由、中间件、请求/响应 DTO。
- Queue Adapter：把应用任务映射为 Asynq Task，并实现 `TaskPublisher`。
- Worker Adapter：注册 Asynq Handler，将队列 Payload 转换为应用输入并调用用例。
- Observability Adapter：Zap 日志、Prometheus 指标、OpenTelemetry（后续阶段）。
- Config Adapter：读取配置并转换为强类型配置结构。

### 3.5 Composition Root

`cmd/` 下的程序入口负责：

- 读取并校验配置。
- 创建日志实例。
- 创建 Asynq Client、Server、Mux。
- 创建适配器和应用用例。
- 注册 HTTP 路由与 Worker Handler。
- 启动服务、监听信号、优雅关闭。

不得把依赖装配逻辑散落在 Handler 或业务包中。

## 4. 建议目录结构

目录按实际实现逐步创建，不需要提前建立空目录。

```text
dms-server-queue/
├── cmd/
│   └── dms-server-queue/
│       └── main.go
├── internal/
│   ├── domain/
│   │   └── task/
│   ├── application/
│   │   ├── port/
│   │   └── usecase/
│   ├── adapter/
│   │   ├── inbound/
│   │   │   ├── http/
│   │   │   └── worker/
│   │   └── outbound/
│   │       └── asynq/
│   ├── config/
│   └── observability/
├── configs/
│   └── config.example.yaml
├── deployments/
│   └── docker/
│       ├── asynqmon/
│       └── nginx/
├── docs/
├── scripts/
├── test/
├── .gitlab-ci.yml
├── .dockerignore
├── .gitignore
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── go.mod
└── README.md
```

目录说明：

- `internal/domain`：领域类型和规则。
- `internal/application`：用例和端口。
- `internal/adapter/inbound/http`：外部 HTTP 请求入口。
- `internal/adapter/inbound/worker`：队列消费入口。
- `internal/adapter/outbound/asynq`：Asynq 发布端口实现。
- `internal/config`：配置结构和加载。
- `internal/observability`：日志、指标和追踪装配。
- `cmd`：可执行程序入口。
- `test`：跨包集成测试和测试辅助代码。
- `deployments/docker/nginx`：Asynqmon 反代配置；htpasswd 由宿主机生成，不入库。

若后续将 Gateway 和 Worker 拆成独立进程，可以增加 `cmd/gateway`、`cmd/worker`，但应先确认确有独立发布、扩缩容或故障隔离需求。

## 5. 任务协议设计

任务协议是 PHP Producer 与 Go Consumer 之间的长期契约。

建议每种任务有：

- 稳定的 task type，例如 `email:send`、`image:process`。
- 明确的 JSON Payload 结构。
- 必要时包含 `schema_version`。
- 业务引用 ID、幂等键或 correlation ID。
- 不包含密码、支付凭据、访问令牌等秘密。

示例（仅作协议格式参考，具体字段由业务需求确认）：

```json
{
  "schema_version": 1,
  "business_id": "example-id",
  "correlation_id": "request-id"
}
```

### 统一任务信封（schema_version 1）

所有任务使用 Asynq task payload 承载统一信封，任务类型由 Asynq 的 task type 表示，不重复放入信封：

```json
{
  "schema_version": 1,
  "producer_id": "system",
  "correlation_id": "request-id",
  "idempotency_key": "",
  "data": {
    "message": "hello"
  }
}
```

字段说明：

- `schema_version`：必填，整数，当前仅支持 `1`。
- `producer_id`：必填，非空字符串；系统内部任务的默认值为 `system`。
- `correlation_id`：建议填写，用于串联投递与消费日志，可为空。
- `idempotency_key`：可选，空字符串表示不提供；业务幂等策略落地后使用。
- `data`：必填，任务业务载荷对象，必须是合法 JSON，不能为 `null`。

### system:ping

`system:ping` 是运维冒烟与端到端验证任务，Payload 为：

```json
{
  "schema_version": 1,
  "producer_id": "system",
  "correlation_id": "request-id",
  "idempotency_key": "",
  "data": {
    "message": "hello from dms-queue"
  }
}
```

`data` 字段：

- `message`：字符串，冒烟消息内容。

队列与执行参数由任务注册表定义：默认队列 `default`，超时 30s，最大重试 5 次，允许队列 `critical`、`default`、`low`。

协议变更规则：

1. 新增可选字段通常比删除/改名字段更兼容。
2. 不得在未协调 PHP Producer 的情况下改变字段类型或含义。
3. 对不兼容变化使用新版本或新任务类型。
4. 保留旧版本处理能力，直到旧任务被消费或明确迁移。
5. 对 Payload 设置最大字节数，避免将大文件或大对象直接放入 Redis。

## 6. 任务执行语义

必须按“至少一次执行”设计业务处理逻辑。不能假设任务只执行一次。

每个 Handler 应明确：

- 成功条件。
- 可重试错误与不可重试错误。
- 超时时间。
- 最大重试次数。
- 幂等策略。
- 并发限制（如需要）。
- 失败日志和可观测字段。

Asynq 负责任务调度与重试机制；业务代码负责正确分类错误和保证幂等。不能把所有错误都当成可重试错误。

## 7. HTTP API 边界

Gateway 负责：

- 调用方身份认证。
- 请求体大小限制、JSON 解析和字段校验。
- 允许的任务类型检查。
- 调用 Application Use Case。
- 将内部结果转换成稳定 API 响应。

Gateway 不负责：

- 直接操作 Redis。
- 直接调用业务 Handler。
- 在 HTTP 请求中同步执行耗时任务。
- 向客户端暴露 Asynq 内部对象或内部错误详情。

API 的路径、认证方式、错误码、限流阈值、幂等语义与兼容规则以 `docs/api-contract.md` 为准；实现与测试必须与该契约同步，不在本架构文档中重复维护。

## 8. Redis 与部署边界

- 使用现有 Redis；Compose 默认不启动新的 Redis 容器。
- Redis 地址、密码、DB、TLS 和连接参数通过配置注入。
- 使用独立 key prefix/namespace 或经确认的隔离策略。
- 生产环境应评估 Redis 持久化、内存淘汰策略、可用性和备份。
- Gateway、Worker 和 Asynqmon 的网络暴露范围应分别控制。
- Asynqmon 不应默认公开暴露在公网。
- Asynqmon 容器不发布宿主机端口，只 `expose: 8080`；唯一入口是 `asynqmon-proxy`（`nginxinc/nginx-unprivileged:1.27.3-alpine`，uid 101，非 root），全部路径启用 Basic Auth。
- 反代默认绑定 `127.0.0.1:8091`，通过 `DMS_QUEUE_MONITOR_BIND=IP:PORT` 调整；裸端口会绑定所有网卡，Compose 无法校验该格式。
- htpasswd 由宿主机脚本生成并以只读方式挂载到 `/etc/nginx/htpasswd`，文件需对 uid 101 可读（建议 `0644`），不得入库或进入镜像；凭据缺失、为空或不可读时反代 entrypoint 退出 1。
- 反代通过 Docker 内嵌 DNS `127.0.0.11` 在请求时解析 `asynqmon:8080`（`valid=10s`），Asynqmon 重建换 IP 后可自动恢复；持续 502 时先确认上游运行，再重启反代。
- Gateway 与 Worker 可以先运行在同一部署环境；若后续负载不同，再独立扩缩容。

## 9. 可观测性

第一阶段至少具备：

- 结构化日志。
- task ID、task type、queue、correlation ID 等关联字段。
- Gateway 请求耗时和状态码日志。
- Worker 执行耗时、成功/失败和重试相关日志。
- 健康检查端点（不得泄露敏感配置）。

后续阶段再增加：

- Prometheus 指标：队列任务数量、执行成功/失败数、处理耗时、重试量。
- OpenTelemetry：HTTP 请求到任务投递的 trace/correlation 关联。
- 告警：队列积压、失败率、Worker 不可用、Redis 连接异常。

## 10. 架构验收标准

- Domain/Application 不导入 Gin、Asynq、Redis 客户端等基础设施包。
- HTTP Handler 不包含任务业务规则。
- Worker Handler 只负责解析/转换和调用用例。
- 任务协议有明确结构和兼容策略。
- 关键用例有单元测试。
- 队列 Adapter 有序列化、投递错误和配置测试。
- 至少有一项 Redis/Asynq 集成测试方案。
- 服务收到终止信号时能停止接收新请求/任务并优雅关闭。
