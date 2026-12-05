# Centrifugo Consumer 启动与消费链路

> 预览方式：右键本文件 → **Open with Preview Enhanced**（需安装 Markdown Preview Enhanced 扩展）

本文档追踪 `dms-queue consumer` 子命令的完整执行链路：从进程入口到 Centrifugo 连接、消息接收、两种处理模式（queue / direct）的下游投递，以及优雅关闭。

---

## 主链路

- [main](../cmd/dms-queue/main.go#L46) — 进程入口，解析命令行并调用 `run`
  - [run](../cmd/dms-queue/main.go#L57) — 校验子命令、加载配置、初始化日志与 Task Registry
    - [config.Load](../internal/config/config.go#L325) — YAML → 强类型 Config，含 Centrifugo / DeviceMessage 节校验
    - [task.NewRegistry](../internal/domain/task/registry.go#L63) — 创建空任务注册表
    - [runConsumer](../cmd/dms-queue/main.go#L314) — Consumer 子命令装配与启动 [详情](#run-consumer-phase)
      - [Consumer.Run](../internal/adapter/inbound/centrifugo/consumer.go#L65) — 连接 Centrifugo，阻塞等待 ctx.Done() [详情](#consumer-run-phase)
        - 接收 Publication → [Consumer.dispatch](../internal/adapter/inbound/centrifugo/consumer.go#L240) — 按 channel 分发到已注册 Handler
          - [deviceMessageHandler.Handle](../internal/adapter/inbound/centrifugo/handler_device_message.go#L127) — 解析 Envelope → 校验 → 按 mode 分支 [详情](#handle-phase)
            - **queue 模式**：[handleQueue](../internal/adapter/inbound/centrifugo/handler_device_message.go#L202) → EnqueueTask.Execute → Asynq [详情](#queue-mode-phase)
            - **direct 模式**：[directProcess](../internal/adapter/inbound/centrifugo/handler_device_message.go#L262) → PHP API → Centrifugo Publish [详情](#direct-mode-phase)

---

## runConsumer 装配阶段 {#run-consumer-phase}

Composition Root，唯一持有 Consumer 相关适配器的装配权。

- [runConsumer](../cmd/dms-queue/main.go#L314) — 主装配函数
  - `cfg.Centrifugo.Enabled` 为 false → 记录 INFO 后直接返回（进程退出码 0）
  - [redisadapter.NewClient](../internal/adapter/outbound/redis/client.go#L8) — 创建 Redis 客户端（queue/direct 模式共用）
  - **按 `cfg.DeviceMessage.Mode` 分支**：

#### queue 模式装配（默认）

| 步骤 | 构造函数 | 文件 |
|---|---|---|
| Asynq 发布适配器 | [asynqadapter.NewClient](../internal/adapter/outbound/asynq/client.go#L22) | outbound/asynq |
| 幂等存储 | [redisadapter.NewIdempotencyStore](../internal/adapter/outbound/redis/idempotency_store.go#L25) | outbound/redis |
| 投递用例 | [usecase.NewEnqueueTask](../internal/application/usecase/enqueue_task.go#L33) | application/usecase |
| queue Handler | [centrifugoadapter.NewDeviceMessageHandler](../internal/adapter/inbound/centrifugo/handler_device_message.go#L79) | inbound/centrifugo |

#### direct 模式装配

| 步骤 | 构造函数 | 文件 |
|---|---|---|
| HTTP 出站客户端 | `httpclientadapter.NewClient` | outbound/httpclient |
| 业务幂等存储 | [redisadapter.NewBusinessIdempotencyStore](../internal/adapter/outbound/redis/business_idempotency.go#L28) | outbound/redis |
| Centrifugo HTTP 发布 | [centrifugooutbound.NewPublisher](../internal/adapter/outbound/centrifugo/publisher.go#L35) | outbound/centrifugo |
| direct Handler | [centrifugoadapter.NewDeviceMessageHandlerDirect](../internal/adapter/inbound/centrifugo/handler_device_message.go#L92) | inbound/centrifugo |

- [Consumer.Run](../internal/adapter/inbound/centrifugo/consumer.go#L65) — 最终启动 Consumer（通过 `signal.NotifyContext` 绑定 SIGINT/SIGTERM）

---

## Consumer.Run 连接与生命周期 {#consumer-run-phase}

Consumer 是 **单 WebSocket 连接 + centrifuge-go 内置重连 + 自动订阅** 模型。

```
centrifuge.Client (WebSocket)
    │
    ├── OnConnecting ──→ [onConnecting](../internal/adapter/inbound/centrifugo/consumer.go#L135)  — 重置 connected/ready/subscribed
    ├── OnConnected ────→ [onConnected](../internal/adapter/inbound/centrifugo/consumer.go#L150)    — connected=true, ready=false
    ├── OnDisconnected ──→ [onDisconnected](../internal/adapter/inbound/centrifugo/consumer.go#L165) — 重置状态，warn 日志
    │
    ├── OnSubscribed ───→ [onSubscribed](../internal/adapter/inbound/centrifugo/consumer.go#L184)  — subscribed 集合更新 + Ready 判定
    ├── OnUnsubscribed ─→ [onUnsubscribed](../internal/adapter/inbound/centrifugo/consumer.go#L223) — subscribed 移除 + ready=false
    │
    └── OnPublication ──→ [dispatch](../internal/adapter/inbound/centrifugo/consumer.go#L240)        — 按 channel → Handler

Consumer.Run() 的阻塞点：
    <-ctx.Done()   ← 收到 SIGINT/SIGTERM 后信号传播
        │
        ▼
    client.Close()  ← 断开 WebSocket
        │
        ▼
    runConsumer() defer redisClient.Close() → 进程退出
```

关键设计：
- **不主动 Subscribe**：订阅由 Centrifugo 根据连接令牌中的 `channels` claim 自动完成
- **Ready 三态**：Connecting → Connected → Ready（所有 cfg.Channels 均已订阅）
- **重连**：由 centrifuge-go SDK 内置指数退避处理；Consumer 只需在 `onDisconnected` / `onConnecting` 回调中重置状态

---

## Handler.Handle 公共处理流程 {#handle-phase}

deviceMessageHandler 两种模式共享前半段逻辑：

```
Centrifugo Publication.data (raw bytes)
    │
    ▼
[ParseEnvelope](../internal/adapter/inbound/centrifugo/envelope.go#L34)  — JSON → Envelope 结构体
    │ 失败 → ERROR 日志 + return
    ▼
[Envelope.Validate](../internal/adapter/inbound/centrifugo/envelope.go#L44)  — event_id/device_id/connection_id/message_type/payload 必填校验
    │ 失败 → ERROR 日志 + return
    ▼
记录 INFO 日志 (event_id, device_id, connection_id, message_type, mode)
    │
    ▼
switch h.mode:
    "queue" ──→ handleQueue()        ← 见 queue-mode-phase
    "direct" ─→ semaphore 限流 ──→ directProcess() goroutine  ← 见 direct-mode-phase
```

Envelope 结构：

| 字段 | 类型 | 来源 |
|---|---|---|
| event_id | string | Centrifugo 服务端生成（UUIDv7） |
| connection_id | string | WebSocket 连接标识 |
| device_id | string | 认证上下文 |
| message_type | int | 业务消息类型 |
| payload | json.RawMessage | 设备原始业务 JSON |

---

## queue 模式：EnqueueTask → Asynq → Redis {#queue-mode-phase}

```
deviceMessageHandler.handleQueue()           ← handler_device_message.go#L202
    │
    ├── Envelope.ToTaskPayload()             ← envelope.go#L68
    ├── json.Marshal(payload)
    │
    ▼
usecase.EnqueueTask.Execute()                ← enqueue_task.go#L63
    │
    ├── registry.Lookup(task.TypeDeviceMessage)  ← domain/task/registry.go#L125
    ├── idempotency.Get()                    ← 幂等键查询 (dmsq:idem:scope:key)
    │   命中 → 直接返回 TaskResult（不重复入队）
    │
    ▼
asynqadapter.Client.EnqueueTask()            ← asynq/client.go#L41
    │
    ├── task.NewEnvelope()                   ← 统一投递信封
    ├── json.Marshal(envelope)
    │
    ▼
asynq.Client.EnqueueContext()                ← hibiken/asynq 库
    │
    ▼
Redis: 写入队列 + 待执行任务
```

幂等机制：同一 `ProducerID + TaskType + event_id` 的组合在 TTL 窗口内只入队一次。

---

## direct 模式：PHP API + Centrifugo Publish {#direct-mode-phase}

```
deviceMessageHandler.Handle() 中的 semaphore select
    │ (获取到 semaphore → 启动 goroutine)
    ▼
deviceMessageHandler.directProcess()         ← handler_device_message.go#L262
    │
    ├── [recover] panic 保护
    ├── context.WithTimeout(ctx, phpTimeout) — goroutine 独立超时
    │
    ├── Envelope.ToTaskPayload()             ← 构造 DeviceMessagePayload
    │
    ├── BusinessIdempotencyStore.Mark()      ← redis/business_idempotency.go#L34
    │   (dmsq:biz:event_id → SETNX + TTL)
    │   false → INFO duplicate skipped, return
    │
    ├── buildPHPRequestBody()                ← handler_device_message.go#L381
    │   (payload 展开 + meta 字段合并)
    │
    ▼
    httpClient.Post(phpURL, phpBody)         ← HTTP POST 到固定 PHP endpoint
        │ 网络错误 → classifyNetworkError → WARN
        │ HTTP >= 400 → WARN + return
        │
        ▼
        json.Unmarshal → PHPSuccessResponse
            │
            ▼
deviceMessageHandler.pushResult()            ← handler_device_message.go#L431
    │
    ├── channel = "$connection:{connection_id}:response"  ← 动态频道
    ├── json.Marshal(phpResp)
    │
    ▼
centrifugooutbound.Publisher.Publish()       ← publisher.go#L48
    │
    ├── POST {http_endpoint}/api/publish
    ├── Header: X-API-Key + Content-Type: application/json
    │
    ▼
Centrifugo HTTP API → 推送回设备连接结果频道
```

direct 模式并发控制：`directSem` 容量 = `cfg.DeviceMessage.DirectConcurrency`（默认 100），满时用 non-blocking select 快速丢弃并 WARN。

---

## 关闭链路 {#shutdown}

```
操作系统 SIGINT / SIGTERM
    │
    ▼
signal.NotifyContext() 的 ctx.Done() channel 触发
    │
    ▼
Consumer.Run() 中的 <-ctx.Done() 返回
    │
    ▼
centrifuge.client.Close()                    ← 断开 WebSocket，停止接收新消息
    │
    ▼
runConsumer() 返回 error 或 nil
    │
    ▼
runConsumer defer 链：
    ├── asynqadapter.Client.Close()          ← queue 模式
    ├── redisadapter.Client.Close()         ← 所有模式
    └── centrifugooutbound.Publisher        ← 无需关闭的资源

runConsumer 返回 main.run()
    │
    ▼
main.run() defer: observability.zap.Logger.Sync()  ← Windows 下可能返回 "The handle is invalid"，忽略
    │
    ▼
main() → os.Exit(0 或 1)
```

**direct 模式 goroutine 关闭保证**：`directProcess` 使用 `context.WithTimeout` 创建独立的 processCtx；当 Consumer 主 ctx 被取消时，processCtx 的父 context 也会被取消，后续的 `httpClient.Post` 和 `publisher.Publish` 调用会失败并 return。未完成的 goroutine 会在退出时释放 semaphore。

---

## 辅助表格

### 连接生命周期三态 {#connection-states}

| 状态 | 进入条件 | 退出条件 | 处理 |
|---|---|---|---|
| Connecting | centrifuge 建连中 | OnConnected 或 OnDisconnected | 重置 connected/ready/subscribed |
| Connected | OnConnected 回调 | OnDisconnected | 订阅列表置空，等待 OnSubscribed 事件 |
| Ready | 所有 cfg.Channels 均收到 OnSubscribed | OnDisconnected 或 OnUnsubscribed | 标记 ready=true，INFO 日志 |

### 消息丢弃/告警场景 {#drop-scenarios}

| 分类 | 触发条件 | Consumer 行为 | 位置 |
|---|---|---|---|
| 无注册 Handler | channel 未注册 Handler | WARN + 丢弃（不影响其他频道） | [dispatch](../internal/adapter/inbound/centrifugo/consumer.go#L246) |
| Envelope 解析失败 | JSON 非法 | ERROR + return（不重试） | [Handle](../internal/adapter/inbound/centrifugo/handler_device_message.go#L136) |
| Envelope 校验失败 | 必填字段缺失 | ERROR + return（不重试） | [Handle](../internal/adapter/inbound/centrifugo/handler_device_message.go#L147) |
| direct 并发限流 | directSem 已满 | WARN + 返回 error | [Handle](../internal/adapter/inbound/centrifugo/handler_device_message.go#L186) |
| 幂等重复 | event_id 已处理 | INFO + return（跳过 PHP/Asynq） | [directProcess](../internal/adapter/inbound/centrifugo/handler_device_message.go#L300) |
| Asynq 入队失败 | Redis 不可用 | WARN + return error（注意：PUB/SUB 不重试） | [handleQueue](../internal/adapter/inbound/centrifugo/handler_device_message.go#L232) |
| PHP 调用失败 | 网络错误 / HTTP >= 400 | WARN + return（direct 模式尽力而为） | [directProcess](../internal/adapter/inbound/centrifugo/handler_device_message.go#L332) |
| Publish 失败 | HTTP >= 300 | WARN + return（不影响主处理） | [pushResult](../internal/adapter/inbound/centrifugo/handler_device_message.go#L445) |
| Token/配置漂移 | 订阅的频道不在 cfg.Channels 中 | WARN（不阻塞） | [onSubscribed](../internal/adapter/inbound/centrifugo/consumer.go#L198) |

### 通道/频道命名规则 {#channel-names}

| 通道 | 格式 | 构造方式 | 用途 |
|---|---|---|---|
| 汇总频道 | `$device:events` | config.Channels 列表（默认值） | Consumer 订阅 |
| 响应频道 | `$connection:{connection_id}:response` | pushResult 动态拼接 | direct 模式推送 PHP 处理结果回设备 |
| 业务幂等键 | `dmsq:biz:{event_id}` | BusinessIdempotencyStore 常量前缀 + event_id | direct 模式幂等 |
| 投递幂等键 | `dmsq:idem:{producer}:{task_type}:{idempotency_key}` | IdempotencyStore + EnqueueTask | queue 模式幂等 |

### 两种模式对比 {#mode-compare}

| 维度 | queue 模式 | direct 模式 |
|---|---|---|
| 路径 | Consumer → Asynq → Worker → PHP | Consumer → goroutine → PHP → Centrifugo Publish |
| 异步 | 全链路异步（Asynq 队列） | Consumer 内 goroutine 并发 |
| 队列 | device queue（Asynq） | 无队列 |
| 重试 | Asynq MaxRetry（可配置） | 无重试（尽力而为） |
| 幂等层 | Gateway Idempotency（event_id） | BusinessIdempotency（event_id） |
| PHP 调用时机 | Worker 消费时（延迟） | Consumer goroutine（实时） |
| 结果回推 | 无（由 Worker 记录 history） | 动态 Centrifugo 频道推送 |
| 并发控制 | Asynq Worker Concurrency（默认 10） | directSem（默认 100） |
| 适用场景 | 高吞吐、允许延迟、需要可重试 | 低延迟、设备需实时响应 |

---

## 关键跳转索引 {#quick-index}

| 目的 | 点击（直接跳行） |
|---|---|
| 改启动流程 / 添加子命令 | [main.run](../cmd/dms-queue/main.go#L57) |
| 改 Consumer 装配（加新依赖） | [runConsumer](../cmd/dms-queue/main.go#L314) |
| 改 Centrifugo 连接配置解析 | [parseCentrifugoConfig](../internal/config/config.go#L875) |
| 改 DeviceMessage 配置解析 | [parseDeviceMessageConfig](../internal/config/config.go#L1024) |
| 改 Centrifugo Connection 生命周期 | [Consumer.Run](../internal/adapter/inbound/centrifugo/consumer.go#L65) |
| 改消息分发逻辑 | [Consumer.dispatch](../internal/adapter/inbound/centrifugo/consumer.go#L240) |
| 改 Envelope 校验 | [Envelope.Validate](../internal/adapter/inbound/centrifugo/envelope.go#L44) |
| 改 queue 模式处理 | [handleQueue](../internal/adapter/inbound/centrifugo/handler_device_message.go#L202) |
| 改 direct 模式处理 | [directProcess](../internal/adapter/inbound/centrifugo/handler_device_message.go#L262) |
| 改 EnqueueTask 幂等/校验 | [EnqueueTask.Execute](../internal/application/usecase/enqueue_task.go#L63) |
| 改 Asynq 投递（队列、重试、超时） | [asynqadapter.Client.EnqueueTask](../internal/adapter/outbound/asynq/client.go#L41) |
| 改 PHP 请求体构造 | [buildPHPRequestBody](../internal/adapter/inbound/centrifugo/handler_device_message.go#L381) |
| 改 Centrifugo HTTP Publish | [Publisher.Publish](../internal/adapter/outbound/centrifugo/publisher.go#L48) |
| 改业务幂等 Redis key / TTL | [BusinessIdempotencyStore.Mark](../internal/adapter/outbound/redis/business_idempotency.go#L34) |
| 改投递幂等 Redis key / TTL | [IdempotencyStore.Get](../internal/adapter/outbound/redis/idempotency_store.go#L30) |
| 加新 Handler 到 Consumer | [Consumer.RegisterHandler](../internal/adapter/inbound/centrifugo/consumer.go#L50) |
| 加新任务类型到 Registry | [Registry.RegisterHandler](../internal/domain/task/registry.go#L114) |
