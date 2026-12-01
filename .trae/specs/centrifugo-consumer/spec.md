# Centrifugo Consumer 与 device:message 任务类型规格

> 基于 `docs/centrifugo.md` V1.0 技术设计文档  
> 范围：dms-server-queue 仓库内的实现  
> Centrifugo 项目改造（双发布 + 汇总频道）不在本仓库范围内

---

## 1. 问题与目标

### 1.1 问题

当前系统中，设备通过 Centrifugo WebSocket 接入并上报业务消息，由 PHP EasySwoole `dms-server` 同步处理。随着设备数量增长，需要将设备消息接入与业务处理解耦。

### 1.2 目标（dms-server-queue 端）

1. **新增 Centrifugo Consumer**：独立监听 `$device:events` 汇总频道，接收设备业务消息
2. **新增 `device:message` 任务类型**：注册到 Asynq，复用现有任务投递机制
3. **新增 DeviceMessageHandler**：Worker 消费 `device:message` 后调用 PHP 内部 HTTP API 完成业务处理
4. **全链路幂等**：以 `event_id` 为幂等键，覆盖 Gateway 入队层和 PHP 业务层
5. **可观测性**：连接状态、重连次数、消息收发日志，带 `event_id`/`device_id` 追踪

### 1.3 非目标

- 不改造 Centrifugo 项目（双发布、汇总频道、event_id 生成由 Centrifugo 端负责）
- 不改造 PHP `dms-server` 现有设备消息业务处理逻辑
- 不接管设备 WebSocket 连接或认证
- 不开发独立 Go 设备网关
- 第一阶段不实现持久化消息桥接（Redis Streams / Outbox）
- 不支持多 Consumer 实例负载均衡（第一阶段单实例约束）

---

## 2. 架构设计

### 2.1 模块位置

遵循六边形架构（Ports & Adapters）：

| 层 | 模块 | 职责 |
|---|---|---|
| Domain | `internal/domain/task/device_message.go` | `device:message` 任务类型常量、Payload 结构、校验器 |
| Application | `internal/application/handler/device_message.go` | DeviceMessageHandler — Worker 端业务处理器 |
| Application Port | `internal/application/port/php_client.go` | PHP 内部 API 客户端端口（如不存在，需新增） |
| Inbound Adapter | `internal/adapter/inbound/centrifugo/` | Centrifugo WebSocket 客户端、Consumer、Envelope 解析 |
| Outbound Adapter | `internal/adapter/outbound/httpclient/` | 复用现有 HTTP 客户端（或新增专用 PHP 调用适配器） |
| Config | `internal/config/config.go` | 新增 `centrifugo` 与 `device_message` 配置节 |

### 2.2 核心数据流

```mermaid
flowchart LR
    C[Centrifugo<br/>$device:events] --> W[Consumer WebSocket]
    W --> P[Envelope 解析校验]
    P --> E[EnqueueTask UseCase]
    E --> R[(Redis)]
    R --> Q[Asynq device:message 队列]
    Q --> D[DeviceMessageHandler]
    D --> PHP[PHP 内部 API]
```

### 2.3 Consumer 生命周期

Consumer 作为独立 goroutine 运行，与 Gateway、Worker 并行：

```text
启动 → 连接 Centrifugo → 订阅 $device:events → 循环收消息
                                              ↓
         收到消息 → 解析 Envelope → 校验 → EnqueueTask → 记录结果
                                              ↓
         连接断开 → 指数退避重连（1s → 30s 最大）→ 重连成功 → 重新订阅
                                              ↓
         Context 取消 → 优雅关闭
```

### 2.4 依赖方向

```
Centrifugo Adapter → Application Handler → Application Port → Outbound Adapter → net/http
         ↓
    Domain (device_message.go) — 纯结构，零框架依赖
```

禁止：
- Centrifugo Adapter 直接操作 Redis / Asynq Client
- Domain / Application 层 import Centrifugo WebSocket 库
- DeviceMessageHandler 直接 import net/http（通过端口）

---

## 3. 功能需求

### 3.1 Centrifugo Consumer（入站适配器）

| 编号 | 需求 | 类型 |
|---|---|---|
| FC-1 | 建立 WebSocket 连接到配置的 Centrifugo endpoint | rule |
| FC-2 | 使用配置的 token 完成服务端认证 | rule |
| FC-3 | 订阅固定频道 `$device:events` | rule |
| FC-4 | 连接断开后指数退避重连（initial=1s, max=30s） | rule |
| FC-5 | 重连成功后自动重新订阅 | rule |
| FC-6 | 收到消息后解析 JSON，提取 event_id/device_id/connection_id/message_type/payload | rule |
| FC-7 | 校验必要字段非空，缺失或非法拒绝投递 | rule |
| FC-8 | 调用 EnqueueTask UseCase 投递 `device:message` 任务 | rule |
| FC-9 | ProducerID = `centrifugo-raw-device`，CorrelationID = event_id，IdempotencyKey = event_id | rule |
| FC-10 | 支持 Context 取消优雅关闭 | rule |
| FC-11 | Consumer 可通过配置独立启用/禁用 | rule |
| FC-12 | 日志带 event_id/device_id/message_type/stage/status/producer_id/task_type 字段 | rubric |

### 3.2 `device:message` 任务类型（Domain）

| 编号 | 需求 | 类型 |
|---|---|---|
| FD-1 | 注册 `device:message` 任务类型到 Registry | rule |
| FD-2 | Payload 结构：{device_id, connection_id, event_id, message_type, payload} | rule |
| FD-3 | 校验 device_id/event_id/connection_id 非空、message_type >= 1 | rule |
| FD-4 | 默认队列 = `device`（需加入 queues 配置） | rule |
| FD-5 | 默认 Timeout = 30s，MaxRetry = 3 | rule |
| FD-6 | AllowedQueues 包含 device/default | rule |

### 3.3 DeviceMessageHandler（Application Handler）

| 编号 | 需求 | 类型 |
|---|---|---|
| FH-1 | 解码 Envelope.Data 为 DeviceMessage payload | rule |
| FH-2 | 校验 payload 字段完整性 | rule |
| FH-3 | 业务幂等检查（event_id 去重），已处理则跳过 | rule |
| FH-4 | 调用 PHP 内部 HTTP API（固定 endpoint + path，不从 payload 读取） | rule |
| FH-5 | PHP 返回业务永久错误 → PermanentError（跳过重试） | rule |
| FH-6 | PHP 返回临时错误（5xx/超时/网络错误）→ 可恢复 error（触发 Asynq 重试） | rule |
| FH-7 | 日志带 event_id/device_id/message_type/producer_id/correlation_id 字段 | rubric |
| FH-8 | 不允许 payload 中的 URL 覆盖配置的 PHP endpoint（SSRF 防护） | rule |

### 3.4 配置管理

| 编号 | 需求 | 类型 |
|---|---|---|
| FCfg-1 | 新增 `centrifugo` 节：enabled、endpoint、channel、token、reconnect | rule |
| FCfg-2 | `centrifugo.token` 敏感值，不入日志 | rule |
| FCfg-3 | 新增 `device_message` 节：php_endpoint、php_path、php_timeout、biz_idempotency_ttl | rule |
| FCfg-4 | `centrifugo.enabled: false` 时 Consumer 不启动，Gateway/Worker 不受影响 | rule |
| FCfg-5 | 配置缺失或非法 → 启动校验失败（Worker 装配 DeviceMessageHandler 时） | rule |
| FCfg-6 | `configs/config.example.yaml` 同步新增配置示例 | rule |

### 3.5 组装与启动

| 编号 | 需求 | 类型 |
|---|---|---|
| FA-1 | 新增 `dms-queue` 子命令 `consumer`（或在现有进程内运行 Consumer goroutine） | rule |
| FA-2 | Worker 进程同时装配 DeviceMessageHandler | rule |
| FA-3 | Consumer 运行时复用 Redis 客户端（用于业务幂等 store） | rule |
| FA-4 | 支持 Compose 中独立部署 Consumer 容器（可选） | rubric |

---

## 4. 验收标准

### 4.1 功能验收

| AC | 类型 | 描述 |
|---|---|---|
| AC-1 | rule | Consumer 连接 Centrifugo、订阅 `$device:events`、接收消息并成功入队 Asynq `device:message` 队列 |
| AC-2 | rule | Consumer 断开后自动重连、重新订阅、恢复正常收消息 |
| AC-3 | rule | `device:message` 任务被 Worker 消费、DeviceMessageHandler 调用 PHP 内部 API |
| AC-4 | rule | 同一 event_id 重复投递不产生重复业务副作用（幂等验证） |
| AC-5 | rule | Consumer 收到非法/缺失字段的消息时拒绝投递并记录错误 |
| AC-6 | rule | PHP 永久业务错误导致任务不重试、进入 dead 队列 |
| AC-7 | rule | PHP 临时错误触发 Asynq 重试 |
| AC-8 | rule | `centrifugo.enabled: false` 时 Gateway/Worker 正常运行、Consumer 不启动 |
| AC-9 | rubric | 全链路日志字段完整（event_id/device_id/connection_id/message_type/producer_id/correlation_id/task_type/stage/status） |

### 4.2 质量验收

| AC | 类型 | 描述 |
|---|---|---|
| AC-10 | rule | Domain / Application 层零 Centrifugo WebSocket 库 import |
| AC-11 | rule | Centrifugo Adapter 零 Redis / Asynq Client 直接操作（通过 UseCase） |
| AC-12 | rule | 新增单元测试覆盖 Consumer 解析、Payload 校验、Handler 错误分类 |
| AC-13 | rule | `gofmt -l .` 空输出、`go vet ./...` 全绿、`go build ./...` 成功 |
| AC-14 | rubric | 新增集成测试覆盖 Consumer→Asynq 入队链路与 Worker 消费链路 |

---

## 5. 约束与假设

### 5.1 依赖

| 依赖 | 用途 | 版本建议 |
|---|---|---|
| Centrifugo WebSocket 客户端库 | 连接 Centrifugo（具体库待确认 Centrifugo 项目协议版本） | 待定，需调研 |
| 复用现有 `net/http` | PHP API 调用（复用 httpclient adapter 或新增） | — |
| 复用现有 Asynq | 任务投递与消费 | v0.26.0（已用） |
| 复用现有 Redis Go Client | 业务幂等存储 | v9.14.1（已用） |

### 5.2 假设

1. Centrifugo 项目端已完成 `$device:events` 汇总频道的双发布改造（不在本仓库实现）
2. Centrifugo Consumer 身份认证使用配置的固定 token（服务端凭证）
3. PHP `dms-server` 内部接口 `POST /internal/device/messages` 已准备好或可以同步部署
4. 第一阶段单 Consumer 实例运行，不考虑多副本负载均衡
5. 消息可靠性：接受 PUB/SUB 可能丢消息（Consumer 不在线时）
6. `device` 队列需加入 `queues` 配置节，否则 Worker 无法消费

### 5.3 开放问题（需在实施前确认）

| 编号 | 问题 | 影响 |
|---|---|---|
| OQ-1 | Centrifugo Consumer 使用哪个 Go WebSocket 客户端库？Centrifugo 协议版本？ | 决定入站适配器实现方式 |
| OQ-2 | PHP 内部 API 是否已存在？还是需要同步开发？ | 影响端到端测试可执行性 |
| OQ-3 | `device` 队列是否需要新增到 queues 配置？权重多少？ | 影响 Worker 消费优先级 |
| OQ-4 | Consumer 是独立进程（新子命令）还是嵌入 Worker 进程？ | 影响部署架构 |
| OQ-5 | PHP API 的认证方式（内部密钥 / IP 白名单 / 其他）？ | 影响 handler 调用安全性 |

---

## 6. 不影响范围

- 现有 Gateway HTTP API（`POST /v1/tasks`）不受影响
- 现有 Worker 任务类型（`system:ping` / `email:send` / `http:post`）不受影响
- 现有配置文件格式兼容（新增节为可选）
- Asynqmon 监控与 MySQL 历史旁路不受影响
- Docker Compose 部署不受影响（Consumer 可作为独立容器或嵌入 Worker）
