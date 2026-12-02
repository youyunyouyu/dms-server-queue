# Centrifugo Raw Device 与 DMS Queue 消息桥接技术设计规范

**文档类型：** 跨项目技术设计文档  
**涉及项目：**
- `centrifugo`：设备 WebSocket 接入与消息发布,path:E:\code\github\centrifugo\misc
- `dms-server-queue`：设备消息消费与异步任务处理
- `dms-server`：PHP EasySwoole 业务服务

**版本：** V1.0  
**状态：** 待实施  
**设计原则：** 职责分离、松耦合、兼容现有业务、可观测、可扩展

---

# 1. 项目背景

当前系统使用 Centrifugo 作为设备 WebSocket 接入服务。

设备通过 WebSocket 与 Centrifugo 建立连接，完成设备身份认证后，向服务端上报设备业务消息。

现有业务系统使用 PHP EasySwoole（`dms-server`）处理设备消息。随着设备数量和消息量增长，需要将设备消息接收与业务处理解耦，避免 Centrifugo 直接承担复杂业务处理，也避免 PHP 业务服务同步处理大量设备消息。

目前已经建设独立的异步任务平台：

`dms-server-queue`

其技术栈为：

- Go
- Redis
- Asynq
- Asynqmon

本次设计希望在不改变设备连接方式、不增加独立 Go 设备网关的前提下，将 Centrifugo 接收到的设备消息转发到 `dms-server-queue`，由异步任务平台完成后续业务分发。

# 2. 建设目标

## 2.1 核心目标

1. 保留 Centrifugo 现有 Raw Device WebSocket 接入能力。
2. 设备继续通过 Centrifugo 建立 WebSocket 连接。
3. Centrifugo 接收到设备消息后，同时发布到原有设备专属频道和新增的汇总频道。
4. `dms-server-queue` 新增独立的 Centrifugo Consumer，订阅汇总频道。
5. Consumer 将设备消息转换为标准异步任务，投递到 Asynq。
6. Worker 消费任务，并通过固定的内部 HTTP API 调用 PHP `dms-server`。
7. 保留 PHP 现有业务处理能力，尽量不改变原有业务逻辑。
8. 建立统一消息 Envelope、事件 ID、幂等键、日志追踪和错误处理规范。

## 2.2 非目标

本次不包含以下工作：

- 不开发独立 Go 设备网关。
- 不改变设备现有 WebSocket 通信协议。
- 不将设备认证逻辑迁移到 `dms-server-queue`。
- 不让 Queue Gateway 直接接收设备 WebSocket 连接。
- 不将复杂业务逻辑迁移到 Centrifugo。
- 不要求本次重构 PHP `dms-server` 的全部设备消息处理逻辑。
- 不在设备消息中允许携带任意 HTTP 回调地址。

# 3. 总体架构

## 3.1 系统架构

```mermaid
flowchart TB
    D[设备 Device]
    C[Centrifugo Raw Device]
    P[设备专属频道<br/>$device:{id}:event]
    A[设备汇总频道<br/>$device:events]
    G[DMS Queue<br/>Centrifugo Consumer]
    U[EnqueueTask UseCase]
    R[(Redis)]
    Q[Asynq Queue]
    W[Asynq Worker]
    H[DeviceMessageHandler]
    PHP[PHP dms-server API]
    DB[(MySQL)]

    D -->|WebSocket| C
    C -->|发布| P
    C -->|发布| A
    P -->|现有订阅机制| PHP
    A -->|订阅| G
    G --> U
    U --> R
    R --> Q
    Q --> W
    W --> H
    H -->|内部 HTTP| PHP
    PHP --> DB
```

## 3.2 系统职责

| 项目 | 职责 | 不负责的事情 |
|---|---|---|
| Centrifugo | 设备连接、认证、消息接收、频道发布 | 异步任务调度、业务处理 |
| DMS Queue Gateway | 订阅消息、解析消息、投递任务 | 设备连接、设备认证 |
| Redis / Asynq | 任务存储、调度、重试 | 设备消息协议处理 |
| DMS Queue Worker | 消费任务、调用业务接口 | 直接维护设备 WebSocket |
| PHP dms-server | 设备业务处理、数据持久化 | 设备消息接入与队列调度 |

**核心原则：Centrifugo 负责接入，Queue 负责异步调度，PHP 负责业务处理。**

# 4. Centrifugo 项目设计

## 4.1 现有 Raw Device 接入机制

设备通过 Centrifugo 的 Raw Device WebSocket Handler 建立连接。

连接认证完成后，设备上行消息通过 Raw Device 机制发布到设备专属频道。

现有频道约定：

```text
$device:auth
$device:{device_id}:event
$device:{device_id}:cmd
```

其中：

| 频道 | 用途 |
|---|---|
| `$device:auth` | 设备身份认证 |
| `$device:{device_id}:event` | 设备上行消息 |
| `$device:{device_id}:cmd` | 服务端下发设备命令 |

本次改造不改变以上已有频道的语义。

## 4.2 新增设备消息汇总频道

新增一个固定频道：

```text
$device:events
```

该频道用于向消息处理系统统一分发所有已认证设备的上行消息。

设备发送一条业务消息后，Centrifugo 执行双发布：

1. 发布到原有设备专属频道 `$device:{device_id}:event`。
2. 发布到新增汇总频道 `$device:events`。

示意：

```text
设备 A
  |
  +--> $device:device-A:event
  |
  +--> $device:events

设备 B
  |
  +--> $device:device-B:event
  |
  +--> $device:events
```

这样可以同时满足：

- 原有 PHP 业务订阅方式继续工作。
- 新增 Queue Consumer 只需订阅一个固定频道。
- 不需要依赖频道通配符订阅。
- 未来新增其他消息消费者时，不需要修改设备连接协议。

## 4.3 双发布要求

双发布应当基于同一条已经完成认证和解析的设备消息构造。

两条消息必须包含相同的：

- `event_id`
- `device_id`
- `connection_id`
- `message_type`
- `payload`

不能为两个频道分别生成不同的事件 ID。

建议在 Raw Device 消息处理流程中统一生成 Envelope，然后复用该 Envelope 完成两个频道的发布。

**重要：** 双发布不等于事务性发布。两个频道的发布可能出现部分成功，因此不能假设两条消息一定同时到达。

如果原频道发布成功而汇总频道发布失败，Queue 将无法收到该事件。若未来要求不丢消息，需要引入持久化消息桥接机制，详见第 10 章。

## 4.4 Envelope 消息格式

建议新增统一的 Raw Device 事件 Envelope。

```json
{
  "event_id": "01936f25-9b50-7b62-9e9c-2d1234567890",
  "connection_id": "connection-uuid",
  "device_id": "394",
  "message_type": 1,
  "payload": {
    "temperature": 25,
    "status": 1
  }
}
```

字段定义：

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| event_id | string | 是 | 全局唯一事件 ID |
| connection_id | string | 是 | 当前 WebSocket 连接 ID |
| device_id | string | 是 | 设备唯一标识 |
| message_type | integer | 是 | 设备业务消息类型 |
| payload | object | 是 | 设备原始 JSON 消息 |

约束：

1. `event_id` 必须由服务端生成，不能信任设备自行提供的 ID。
2. 推荐使用 UUIDv7 或其他全局唯一 ID 生成方式。
3. 同一条消息发布到两个频道时，必须使用相同的 `event_id`。
4. `payload` 保持设备原始业务 JSON 结构，不在 Centrifugo 内做业务转换。
5. 不允许设备通过 `payload` 指定任务执行 URL、队列名称或内部服务地址。
6. `device_id` 必须来自已经认证的连接上下文，不能仅信任消息体中的设备 ID。

## 4.5 发布时机

汇总频道只允许接收经过设备身份认证的业务消息。

流程：

```mermaid
sequenceDiagram
    participant D as Device
    participant C as Centrifugo
    participant A as Raw Device Auth
    participant B as Broker

    D->>C: WebSocket Connect
    D->>A: 设备认证消息
    A-->>D: 认证成功
    D->>C: 设备业务 JSON
    C->>B: 构造统一 Envelope
    B->>B: 生成 event_id
    B->>B: 发布设备专属频道
    B->>B: 发布设备汇总频道
```

未认证设备、认证失败设备以及不符合协议的消息，不允许进入汇总频道。

## 4.6 汇总频道订阅权限

新增汇总频道必须配置明确的订阅权限。

要求：

- 仅允许授权的 Queue Consumer 身份订阅。
- 普通设备不能订阅 `$device:events`。
- 不应通过公开频道或匿名访问实现消息汇总。
- 订阅授权通过连接令牌（Connection Token）的 `channels` claim 实现，使用独立的服务端身份；不再为每个频道单独签发订阅令牌。
- 设备身份认证与 Queue Consumer 身份认证必须分离。

具体使用哪种 Centrifugo namespace、订阅授权方式及服务端凭证配置，应根据当前项目 `dev` 分支的配置体系实现。

# 5. DMS Server Queue 项目设计

## 5.1 当前架构复用原则

`dms-server-queue` 已采用六边形架构，现有核心结构包括：

```text
cmd/
  dms-queue/
    main.go

internal/
  adapter/
    inbound/
      http/
    outbound/
      asynq/

  application/
    usecase/
    port/

  domain/
    task/

  consumer/
  handler/
```

本次应遵循现有项目架构，避免建立第二套任务投递机制。

核心原则：

**新增 Centrifugo 入站适配器，复用现有任务投递 UseCase 和 Asynq Publisher。**

不要在 Centrifugo Consumer 中直接操作 Redis 或 Asynq Client。

## 5.2 新增模块

建议新增：

```text
internal/
  adapter/
    inbound/
      centrifugo/
        client.go
        consumer.go
        subscriber.go
        envelope.go
        consumer_test.go

  application/
    handler/
      device_message.go

  domain/
    task/
      device_message.go
```

具体目录命名可以与仓库现有约定保持一致，但职责边界必须遵守。

模块职责：

| 文件/模块 | 职责 |
|---|---|
| client.go | Centrifugo 客户端连接管理 |
| consumer.go | 消费消息、处理生命周期 |
| handler_device_message.go | 按频道注册的消息 Handler（当前处理 `$device:events`） |
| envelope.go | Centrifugo 消息 Envelope 解析和校验 |
| consumer_test.go | 消费逻辑测试 |
| device_message.go | 设备消息任务定义 |
| DeviceMessageHandler | Worker 端设备消息处理器 |

## 5.3 Consumer 工作机制

新增一个独立的 Centrifugo Consumer。

该 Consumer 与现有 Gin HTTP Gateway 并行运行，不应依赖 HTTP 请求生命周期。

订阅频道（自动订阅）：

```text
$device:events
```

Consumer 不主动调用订阅。订阅由 Centrifugo 在连接认证成功后，依据连接令牌（Connection Token）中的 `channels` claim 自动完成；Consumer 只需为每个期望频道注册一个 Handler，收到 Publication 后按 channel 分发到对应 Handler。

工作流程：

```mermaid
sequenceDiagram
    participant C as Centrifugo
    participant G as Queue Consumer
    participant U as EnqueueTask
    participant A as Asynq Publisher
    participant R as Redis

    C->>G: 发布设备消息
    G->>G: 解析 Envelope
    G->>G: 校验消息
    G->>U: Execute(DeviceMessage)
    U->>A: Publish Task
    A->>R: 写入 Redis
    R-->>A: 入队成功
    A-->>U: Publish Success
    U-->>G: Enqueue Success
```

Consumer 不负责执行设备业务逻辑。

它只负责：

1. 接收 Centrifugo 消息。
2. 解析 Envelope。
3. 校验必要字段。
4. 构造标准任务。
5. 调用现有 `EnqueueTask`。
6. 记录投递结果。

## 5.4 任务类型

新增任务类型：

```text
device:message
```

该任务应加入现有 Task Registry，遵循项目已有的任务注册机制。

建议任务结构：

```json
{
  "device_id": "394",
  "connection_id": "connection-uuid",
  "event_id": "01936f25-9b50-7b62-9e9c-2d1234567890",
  "message_type": 1,
  "payload": {
    "temperature": 25,
    "status": 1
  }
}
```

字段与 Centrifugo Envelope 保持一致。

任务定义要求：

- 明确任务类型。
- 明确目标队列。
- 明确任务超时时间。
- 明确最大重试次数。
- 明确 Payload 校验规则。
- 明确任务唯一性与幂等策略。

具体队列名称、超时和重试次数应使用项目现有配置机制管理，不在多个位置重复硬编码。

## 5.5 投递逻辑

Consumer 收到事件后，调用现有任务投递用例：

```go
EnqueueTask.Execute(...)
```

不得直接调用 Asynq Client。

建议设置：

```text
TaskType:       device:message
ProducerID:     centrifugo-raw-device
CorrelationID: event_id
IdempotencyKey:event_id
```

如果现有任务信封字段名称不同，应映射到已有字段，不要为了本功能重复定义一套任务信封。

幂等键必须来自 Centrifugo 生成的 `event_id`。

## 5.6 Consumer 生命周期

Consumer 必须具备独立、可管理的生命周期。

要求：

1. 服务启动时建立 Centrifugo 连接（携带连接令牌）。
2. 连接成功后由 Centrifugo 依据连接令牌自动订阅，Consumer 不再主动订阅。
3. 连接断开后自动重连。
4. 重连成功后 Centrifugo 自动重新订阅，Consumer 重置订阅状态并重新追踪 Ready。
5. 连接和订阅状态应可观测，维护 Connecting / Connected / Ready 三态：
   - Connecting：正在连接。
   - Connected：WebSocket 连接成功。
   - Ready：配置期望的所有频道均已订阅成功。
6. 支持 Context 取消。
7. 收到 SIGTERM 或 SIGINT 时优雅退出。
8. 退出过程中停止接收新消息，并按客户端协议完成必要的清理。
9. 重连使用指数退避和最大退避时间，避免服务异常时频繁请求。
10. 连接凭证过期时应支持重新获取或按配置更新。

建议在配置中提供：

```yaml
centrifugo:
  enabled: true
  endpoint: "ws://centrifugo:8000/connection/websocket"
  channels:
    - "$device:events"
  token: "${CENTRIFUGO_CONSUMER_TOKEN}"
  reconnect:
    enabled: true
    initial_delay: "1s"
    max_delay: "30s"
```

以上仅为配置结构示例，实际 WebSocket endpoint、协议版本、认证参数必须与当前 Centrifugo 部署配置一致。

## 5.7 Consumer 错误处理

错误至少区分：

| 错误类型 | 处理方式 |
|---|---|
| JSON 格式错误 | 记录错误并进入异常消息处理流程 |
| Envelope 字段缺失 | 记录错误并进入异常消息处理流程 |
| 设备 ID 无效 | 拒绝投递，记录告警 |
| Asynq 入队失败 | 记录失败，按消息传输能力决定重试或补偿 |
| Centrifugo 断开 | 自动重连 |
| 自动订阅缺失/漂移 | 记录告警（连接令牌 channels 与配置不一致），不阻塞连接 |
| Consumer 配置错误 | 启动失败或明确禁用，不能静默运行 |

特别注意：

普通 Centrifugo PUB/SUB 消息不是持久化消息队列。

如果 Consumer 收到消息后 Asynq 入队失败，不能假设 Centrifugo 会自动重新投递。因此，需要明确该阶段的补偿策略。

# 6. Worker 与 PHP 业务服务设计

## 6.1 Worker 职责

新增：

```text
DeviceMessageHandler
```

负责消费：

```text
device:message
```

任务处理逻辑：

1. 读取任务 Payload。
2. 校验任务字段。
3. 根据 `device_id`、`event_id` 等字段构造内部业务请求。
4. 调用 PHP `dms-server` 固定内部 API。
5. 根据 PHP 返回结果判断成功或失败。
6. 成功后结束任务。
7. 失败时按错误类型决定是否重试。

## 6.2 PHP API 调用方式

Worker 只能调用固定配置的 PHP 内部服务地址。

建议配置：

```yaml
device_message:
  endpoint: "${DMS_SERVER_INTERNAL_URL}"
  path: "/internal/device/messages"
  timeout: "10s"
```

不允许：

- 使用设备 Payload 中提供的 URL。
- 使用设备消息指定目标主机。
- 允许设备决定 HTTP 请求路径。
- 直接向公网任意地址发起请求。

这样可以防止 SSRF 和未经授权的内部服务访问。

## 6.3 PHP 接口契约

建议新增内部接口：

```http
POST /internal/device/messages
Content-Type: application/json
```

请求示例：

```json
{
  "event_id": "01936f25-9b50-7b62-9e9c-2d1234567890",
  "device_id": "394",
  "connection_id": "connection-uuid",
  "message_type": 1,
  "payload": {
    "temperature": 25,
    "status": 1
  }
}
```

成功响应：

```json
{
  "code": 0,
  "message": "success",
  "data": {
    "event_id": "01936f25-9b50-7b62-9e9c-2d1234567890",
    "processed": true
  }
}
```

失败响应：

```json
{
  "code": 10001,
  "message": "device not found",
  "data": null
}
```

具体业务错误码应沿用 `dms-server` 现有 API 规范。

## 6.4 PHP 接口要求

PHP 接口必须：

1. 校验内部服务身份。
2. 校验 `event_id`、`device_id`、`message_type`。
3. 校验设备是否存在及是否允许处理消息。
4. 保留现有设备消息业务处理逻辑。
5. 对同一个 `event_id` 提供幂等保护。
6. 正确区分业务失败和系统异常。
7. 对重复事件返回可识别的成功结果，避免重复执行业务操作。

建议通过内部网络访问，并使用独立服务凭证或签名机制保护接口。

# 7. 幂等与重复消息处理

## 7.1 为什么需要幂等

消息链路中可能出现：

- Centrifugo 双发布。
- Consumer 重连。
- Consumer 重复收到消息。
- Asynq 重试。
- Worker 执行成功但响应丢失。
- PHP 已完成业务操作，但 Worker 未能确认成功。

因此不能依赖消息只被处理一次。

## 7.2 幂等键

统一使用：

```text
event_id
```

作为一次设备业务事件的唯一标识。

同一设备消息在 Centrifugo 两个频道中的 `event_id` 必须相同。

同一事件进入 Queue 时也必须保持相同的幂等键。

## 7.3 幂等保护位置

建议在三个层次建立保护：

**第一层：Queue Gateway**

使用 `event_id` 作为任务幂等键，尽可能避免重复创建任务。

需要审查现有 Idempotency 实现是否具备并发原子性，不能仅通过普通的先查后写实现幂等。

**第二层：Asynq**

可以使用 Asynq 的任务唯一性能力作为辅助防重复机制。

但需要明确其唯一性有效期、Redis 状态和任务完成后的行为，不能把它等同于永久业务幂等。

**第三层：PHP 业务层**

以 `event_id` 建立业务处理记录，并通过 MySQL 唯一约束保证同一事件不会重复产生业务副作用。

建议业务处理记录至少包含：

| 字段 | 说明 |
|---|---|
| event_id | 唯一事件 ID |
| device_id | 设备 ID |
| message_type | 消息类型 |
| status | 处理状态 |
| created_at | 创建时间 |
| processed_at | 完成时间 |

PHP 业务操作和事件幂等记录应尽量放在同一数据库事务中。

**最终业务幂等必须由 PHP 业务层兜底。**

# 8. 消息可靠性与投递语义

## 8.1 当前方案的可靠性边界

当前方案：

```text
Centrifugo PUB/SUB
    ↓
Queue Consumer
    ↓
Asynq
    ↓
Worker
    ↓
PHP
```

其中：

- Centrifugo 到 Consumer：普通 PUB/SUB 不提供持久化消费确认。
- Consumer 到 Asynq：入队成功后，任务由 Asynq 管理。
- Asynq 到 Worker：由 Asynq 管理任务执行与重试。
- Worker 到 PHP：依赖 HTTP 请求结果和 PHP 业务幂等。

因此，当前方案不能宣称端到端 Exactly Once。

## 8.2 第一阶段交付目标

第一阶段采用：

**Centrifugo 汇总频道 + Queue Consumer + Asynq**

该方案实现简单、改造成本较低，适合先完成架构解耦和功能验证。

但必须接受：

Consumer 不在线或 Centrifugo 发布失败时，可能出现消息丢失。

## 8.3 可靠性增强方向

如果设备消息不能丢失，应升级为持久化消息桥接。

可选方案：

### 方案 A：Redis Streams

Centrifugo 在完成设备消息处理后，将事件写入 Redis Stream。

Queue Consumer 使用 Consumer Group 消费：

- 支持消息持久化。
- 支持 ACK。
- 支持 Pending 消息恢复。
- 支持 Consumer Group。
- 支持多个 Consumer 分担处理。

需要注意：Redis Streams 写入本身仍需考虑与 Centrifugo 原有频道发布之间的原子性，以及 Redis 持久化和故障恢复配置。

### 方案 B：数据库 Outbox

将设备消息持久化到数据库 Outbox，再由独立 Worker 投递到 Asynq。

适合要求较高的数据可靠性场景，但需要增加持久化存储和投递调度机制。

## 8.4 方案选择

第一阶段：

```text
采用方案 A（汇总频道 PUB/SUB）
```

第二阶段：

```text
根据消息丢失容忍度评估 Redis Streams 或 Outbox
```

在没有完成持久化桥接之前，不应对外承诺设备消息零丢失。

# 9. 多实例部署设计

## 9.1 当前风险

如果 Queue Gateway 部署多个副本，并且每个副本都订阅同一个 `$device:events` 频道，则可能出现每个副本都收到同一条消息的情况。

这会导致重复投递。

不能默认 Centrifugo 普通订阅就具有 Consumer Group 的负载均衡语义。

## 9.2 第一阶段约束

第一阶段建议：

- 只运行一个有效的 Centrifugo Consumer 实例。
- HTTP Gateway 和 Worker 可以独立扩容。
- Consumer 单独控制启用状态。
- 部署时避免多个副本同时订阅汇总频道。

配置建议：

```yaml
centrifugo:
  enabled: true
```

可以将 Consumer 单独拆分为部署角色，避免扩容 HTTP Gateway 时意外增加消息订阅者。

## 9.3 后续扩展

当需要多个 Consumer 实例时，必须采用明确的消息分发机制，例如：

- Redis Streams Consumer Group。
- 具备消费分配语义的消息队列。
- 经过验证的分布式消费协调机制。

仅依赖 PHP 业务层幂等不能替代合理的消费分发设计。

# 10. 日志、监控与可观测性

整个链路必须使用统一的 `event_id` 进行追踪。

## 10.1 日志字段

建议关键日志统一包含：

```json
{
  "event_id": "01936f25-9b50-7b62-9e9c-2d1234567890",
  "device_id": "394",
  "connection_id": "connection-uuid",
  "message_type": 1,
  "producer": "centrifugo-raw-device",
  "task_type": "device:message",
  "stage": "enqueue",
  "status": "success"
}
```

各阶段至少记录：

- Centrifugo 事件发布。
- Consumer 收到事件。
- Envelope 校验结果。
- Asynq 入队结果。
- Worker 开始执行。
- PHP API 调用结果。
- 任务重试。
- 任务最终失败。

## 10.2 监控指标

建议增加以下指标：

| 指标 | 说明 |
|---|---|
| centrifugo_consumer_connected | Consumer 连接状态 |
| centrifugo_consumer_reconnect_total | 重连次数 |
| centrifugo_consumer_messages_total | 接收消息数量 |
| centrifugo_consumer_invalid_messages_total | 无效消息数量 |
| device_message_enqueue_total | 成功入队数量 |
| device_message_enqueue_failed_total | 入队失败数量 |
| device_message_processing_total | Worker 处理数量 |
| device_message_processing_failed_total | 业务处理失败数量 |
| device_message_processing_duration | 业务处理耗时 |

同时监控 Asynq 队列积压、重试任务数量和死信/最终失败任务数量。

# 11. 配置管理

所有新增配置必须通过项目配置体系管理。

建议配置项：

```yaml
centrifugo:
  enabled: true
  endpoint: "${CENTRIFUGO_ENDPOINT}"
  channels:
    - "$device:events"
  token: "${CENTRIFUGO_CONSUMER_TOKEN}"

device_message:
  queue: "device"
  timeout: "30s"
  max_retry: 5
  php_endpoint: "${DMS_SERVER_INTERNAL_URL}"
  php_path: "/internal/device/messages"
  php_timeout: "10s"
```

以上仅展示配置职责，实际字段和格式应与现有配置体系统一。

安全要求：

- Token、内部服务凭证不得写入代码仓库。
- 示例配置只能使用占位符。
- 生产环境使用环境变量或安全配置中心注入。
- 设备 Payload 不得覆盖系统配置。
- HTTP 请求地址必须来自可信配置。

# 12. 测试设计

## 12.1 Centrifugo 测试

| 测试项 | 预期结果 |
|---|---|
| 设备正常认证 | 认证成功 |
| 设备发送业务消息 | 发布到设备专属频道 |
| 设备发送业务消息 | 同时发布到汇总频道 |
| 双频道消息 | event_id 完全一致 |
| 未认证设备发消息 | 不发布到汇总频道 |
| 设备身份与消息体 ID 不一致 | 以认证上下文为准 |
| 非法 JSON | 按现有协议错误处理 |
| 汇总频道未配置权限 | 未授权 Consumer 无法订阅 |

## 12.2 Queue Consumer 测试

| 测试项 | 预期结果 |
|---|---|
| 正常收到消息 | 成功入队 |
| 非法 Envelope | 拒绝投递并记录错误 |
| 缺少 event_id | 拒绝投递 |
| 缺少 device_id | 拒绝投递 |
| Asynq 不可用 | 入队失败并执行既定补偿策略 |
| Centrifugo 断开 | 自动重连 |
| 重连成功 | 自动重新订阅 |
| Context 取消 | Consumer 正常退出 |
| 重复 event_id | 不产生重复业务副作用 |

## 12.3 Worker 测试

| 测试项 | 预期结果 |
|---|---|
| 正常设备消息 | 成功调用 PHP |
| PHP 返回成功 | 任务完成 |
| PHP 临时异常 | 触发重试 |
| PHP 永久业务错误 | 按错误分类处理 |
| PHP 超时 | 按可重试策略处理 |
| 同一 event_id 重复执行 | PHP 业务幂等生效 |
| Payload 含恶意 URL | 不影响 PHP 请求目标 |

## 12.4 端到端测试

必须完成以下测试：

1. 模拟设备连接 Centrifugo。
2. 完成设备身份认证。
3. 设备发送一条业务消息。
4. 确认 Centrifugo 双频道发布。
5. 确认 Queue Consumer 收到汇总频道消息。
6. 确认 Asynq 中生成 `device:message` 任务。
7. 确认 Worker 正常消费任务。
8. 确认 PHP 收到消息并完成业务处理。
9. 确认整个链路 `event_id` 一致。
10. 重复投递同一事件，确认不会重复产生业务副作用。

# 13. 部署与升级

## 13.1 推荐部署顺序

1. 部署升级后的 Centrifugo。
2. 验证设备专属频道仍然正常工作。
3. 验证 `$device:events` 汇总频道正常发布。
4. 部署升级后的 `dms-server-queue`。
5. 启用 Centrifugo Consumer。
6. 验证 Asynq 任务入队。
7. 部署 Worker 的 `DeviceMessageHandler`。
8. 部署 PHP 内部设备消息接口。
9. 执行端到端测试。
10. 逐步开放设备消息流量。

实际切换顺序应确保 PHP 接口和 Worker 在启用正式流量前已经准备好。

## 13.2 回滚策略

如果新功能出现异常：

- 关闭 Queue Consumer。
- 保留 Centrifugo 原有设备专属频道。
- 保持 PHP 原有消息处理方式。
- 回滚时不应影响设备 WebSocket 连接。
- 清理或暂停新产生的异常队列任务时，必须避免误删已有业务任务。

新功能必须通过独立配置开关控制，便于快速关闭。

# 14. 项目实施任务拆分

## 14.1 Centrifugo 项目

实施内容：

1. 检查 `internal/rawdevice` 现有代码。
2. 确认设备业务消息统一发布入口。
3. 在 Envelope 中增加 `event_id`。
4. 增加 `$device:events` 汇总频道。
5. 实现双发布。
6. 配置汇总频道订阅权限。
7. 补充单元测试和集成测试。
8. 验证原设备专属频道兼容性。
9. 补充配置文档和部署文档。

验收标准：

- 设备认证流程不变。
- 设备 WebSocket 协议不变。
- 原设备专属频道行为不变。
- 每条已认证设备消息都生成唯一 event_id。
- 汇总频道能够收到相同 Envelope。
- 未授权 Consumer 无法订阅汇总频道。

## 14.2 DMS Server Queue 项目

实施内容：

1. 检查现有六边形架构和配置体系。
2. 新增 Centrifugo Inbound Adapter。
3. 实现连接、订阅和重连。
4. 实现 Envelope 解析与校验。
5. 新增 `device:message` Task。
6. 注册任务类型及队列策略。
7. 复用现有 EnqueueTask。
8. 新增 DeviceMessageHandler。
9. 实现固定 PHP 内部 API 调用。
10. 增加 event_id 幂等处理。
11. 增加日志、指标和错误处理。
12. 补充单元测试、集成测试和端到端测试。

验收标准：

- Consumer 能稳定连接 Centrifugo。
- Consumer 能订阅 `$device:events`。
- 收到消息后能成功投递 Asynq。
- Worker 能消费 `device:message`。
- Worker 能调用 PHP 内部接口。
- 重复事件不会重复产生业务副作用。
- 服务停止时能够优雅关闭。
- HTTP Gateway、原有任务类型和 Worker 功能不受影响。

# 15. 关键设计决策汇总

| 编号 | 设计事项 | 决策 |
|---|---|---|
| D001 | 设备 WebSocket 接入 | 继续使用 Centrifugo |
| D002 | 新增设备网关 | 不新增独立 Go 设备网关 |
| D003 | 设备消息汇总 | 新增 `$device:events` |
| D004 | 原有业务频道 | 保持 `$device:{device_id}:event` |
| D005 | 消息格式 | 统一 Raw Device Envelope |
| D006 | 事件唯一标识 | 服务端生成 event_id |
| D007 | Queue 接入方式 | 新增 Centrifugo Consumer |
| D008 | 任务投递 | 复用现有 EnqueueTask |
| D009 | 新增任务类型 | `device:message` |
| D010 | 业务处理 | Worker 调用 PHP 内部 HTTP API |
| D011 | 幂等 | event_id 全链路传递，PHP 数据库兜底 |
| D012 | 第一阶段消费实例 | 单 Consumer 实例 |
| D013 | 第一阶段消息可靠性 | 接受 PUB/SUB 可能丢消息 |
| D014 | 后续可靠性升级 | 评估 Redis Streams / Outbox |

# 16. 待实施前确认事项

以下事项属于具体实现前需要核实的技术细节，不应由开发人员自行假设：

1. Centrifugo `dev` 分支 Raw Device 实际发布接口及 Broker 调用方式。
2. `$device:events` 在当前 Centrifugo 配置体系中的合法频道和权限配置方式。
3. Queue Consumer 使用的 Centrifugo Client Protocol 版本及 WebSocket 地址。
4. 当前 `dms-server-queue` 的任务 Envelope、Idempotency 实现和 Task Registry 具体字段。
5. Asynq 当前任务完成后的 Redis 清理及 MySQL 记录机制如何适配新任务。
6. PHP `dms-server` 现有设备消息接口是否可以直接复用，还是需要新增内部 API。
7. 设备消息 Payload 的最大允许大小和消息频率限制。
8. 双发布失败时的日志、告警和补偿策略。
9. 生产环境是否允许第一阶段接受短暂断连期间的消息丢失。

这些事项应通过阅读两个项目当前代码和配置确认，并在实施前更新本设计文档。

---

# 17. 最终架构原则

本方案最重要的架构边界是：

**Centrifugo 不直接调用 PHP 业务接口，也不直接操作 Asynq。**

**DMS Queue 不接管设备 WebSocket，也不重复实现设备认证。**

**Queue Consumer 只负责将 Centrifugo 的设备事件转换为异步任务。**

**Worker 负责调用 PHP，PHP 负责最终业务处理和业务幂等。**

两个项目通过统一的频道契约、Envelope 契约、event_id 和任务契约进行协作。

任何一方调整消息字段、频道名称或任务语义，都必须同步更新本设计文档，并保证另一方兼容。

这份文档是两个项目共同的架构约束和联调验收依据。