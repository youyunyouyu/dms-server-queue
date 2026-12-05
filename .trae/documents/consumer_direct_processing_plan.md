# Consumer 设备消息直接处理模式 实现计划

## Repository Research

### 当前架构

```
设备 → Centrifugo ($device:events)
  → centrifugo.Consumer (WebSocket)
    → deviceMessageHandler.Handle()
      ├─ ParseEnvelope + Validate
      ├─ EnqueueTask → Asynq Publisher → Redis
      └─ Asynq Worker → DeviceMessageHandler (Application)
           └─ 调 PHP 内部 API (同步)
```

**关键发现：**

| 组件 | 位置 | 职责 |
|------|------|------|
| Consumer | `internal/adapter/inbound/centrifugo/consumer.go` | 单 WebSocket 连接 + 自动订阅 + dispatch |
| Handler 接口 | `centrifugo/handler_device_message.go` | `Handle(ctx, data []byte) error` |
| 当前 deviceMessageHandler | 同上 | Envelope 解析/校验 → EnqueueTask 入队 |
| DeviceMessageHandler（Worker 侧） | `internal/application/handler/device_message.go` | 解码 → 校验 → 幂等 → 调 PHP API → 错误分类 |
| port.HTTPClient | `internal/application/port/outbound.go` | HTTP 出站端口，已有 |
| port.BusinessIdempotency | 同上 | 业务幂等端口，已有 |
| Centrifugo Publish | **不存在** | 需要新增端口 + 适配器 |
| DeviceMessageConfig | `config/config.go` | 只有 PHP endpoint/path/timeout/幂等，无 mode 切换 |

### 用户需求

Consumer 处理设备消息增加一种模式：
1. **不是**投入 Asynq 消息队列
2. **而是**直接同步调 PHP 内部 API
3. 获取 PHP 返回值后，**调 Centrifugo API 推送消息**（publish 到指定频道）
4. 两种模式通过配置项切换

### 技术约束

- Consumer 当前 `dispatch` 是**同步调用** `handler.Handle(ctx, data)`，队列模式下 EnqueueTask 很快（微秒级）；但 direct 模式同步调 PHP（可能达 10s 超时）会**阻塞后续所有消息**。需要在 Handler 内部用 goroutine 异步处理，或加 context.WithTimeout 保护。
- Centrifugo Publish API 使用 HTTP POST `/api/publish`，需要 Admin API Key。centrifuge-go 是 WebSocket 客户端 SDK，**没有 publish 功能**。需要新增 HTTP 出站适配器。
- direct 模式跳过了 Asynq 的重试和 dead 队列，可靠性比队列模式低——这是用户已知的权衡。

---

## Files and Modules

### 新增文件

| 文件 | 说明 |
|------|------|
| `internal/application/port/centrifugo_publish.go` | Centrifugo Publish 端口接口 |
| `internal/adapter/outbound/centrifugo/publisher.go` | Centrifugo HTTP API Publish 适配器 |
| `internal/adapter/outbound/centrifugo/publisher_test.go` | Publish 适配器单元测试 |
| `internal/adapter/inbound/centrifugo/handler_device_message_direct.go` | direct 模式 Handler（或合并重构现有文件） |

### 修改文件

| 文件 | 变更 |
|------|------|
| `internal/config/config.go` | CentrifugoConfig 新增 Publish 配置；DeviceMessageConfig 新增 Mode 与 PublishChannel；fileConfig 新增对应 YAML 字段；parse 函数新增校验 |
| `internal/config/config.example.yaml` | 新增配置示例 |
| `internal/config/config_test.go` | 覆盖新配置字段的默认值/校验 |
| `internal/adapter/inbound/centrifugo/handler_device_message.go` | 内部加 mode 分支，新增 direct 路径的 PHP 同步调用 + Centrifugo Publish |
| `internal/adapter/inbound/centrifugo/consumer_test.go` | 新增 direct 模式 Handler 测试 |
| `cmd/dms-queue/main.go` | `runConsumer` 根据 device_message.mode 装配不同依赖（direct 模式额外需要 HTTPClient + BusinessIdempotency + CentrifugoPublisher） |

---

## Implementation Steps

### Step 1: 配置扩展

#### 1a. DeviceMessageConfig 新增字段

```go
type DeviceMessageConfig struct {
    PHPEndpoint       string
    PHPPath           string
    PHPTTimeout       time.Duration
    BizIdempotencyTTL time.Duration
    Mode              string  // 新增："queue" (默认) | "direct"
    PublishChannel     string  // direct 模式下推送 PHP 处理结果的频道，如 "$device:results"
}
```

#### 1b. CentrifugoConfig 新增 Publish 子配置

```go
type CentrifugoConfig struct {
    // ...现有字段...
    Publish CentrifugoPublishConfig
}

type CentrifugoPublishConfig struct {
    HTTPEndpoint string        // Centrifugo HTTP API 基础地址，如 "http://centrifugo:8000"
    APIKey       string        // Admin API key（敏感值，不入日志）
    Timeout      time.Duration // 默认 5s
}
```

#### 1c. fileConfig 新增 YAML 映射

- `centrifugo.publish.http_endpoint` / `api_key` / `timeout`
- `device_message.mode` / `publish_channel`

#### 1d. parse 函数

- `parseDeviceMessageConfig`: mode 默认 `"queue"`，非法值启动失败；direct 模式下 publish_channel 为空时用默认 `"$device:results"`
- `parseCentrifugoConfig`: publish 子节整节缺失时 Publish 保持零值（enabled=false 或 mode=queue 时不需要）；direct 模式启动时检查 publish 配置完整性

#### 1e. 默认值常量

```go
const (
    defaultDeviceMessageMode          = "queue"
    defaultDeviceMessagePublishChannel = "$device:results"
    defaultCentrifugoPublishTimeout   = 5 * time.Second
)
```

### Step 2: Centrifugo Publish 端口

**文件**: `internal/application/port/centrifugo_publish.go`

```go
type CentrifugoPublisher interface {
    // Publish 向指定频道发布 JSON 数据；data 为 JSON 序列化后的字节。
    // 返回 error：HTTP 网络/认证失败 → 调用方决定重试策略。
    Publish(ctx context.Context, channel string, data []byte) error
}
```

### Step 3: Centrifugo HTTP Publish 适配器

**文件**: `internal/adapter/outbound/centrifugo/publisher.go`

- 用 `net/http` + `http.Client`（timeout 来自配置）
- POST `{http_endpoint}/api/publish`
- Header: `Content-Type: application/json`、`X-API-Key: {api_key}`
- Body: `{"channel": channel, "data": <raw data>}`
- 响应码非 2xx 时返回 error（含状态码和响应体预览）
- 敏感值（HTTP endpoint / API key）只在启动时记录 endpoint，API key 永不入日志

**安全考量**: HTTP endpoint 来自配置，不从消息 payload 读取——与 PHP endpoint SSRF 防护一致。

### Step 4: DeviceMessageHandler（direct 路径）

#### 4a. 重构现有 Handler 为通用框架

当前 `deviceMessageHandler`（Centrifugo 入站适配器）构造函数：
```go
func NewDeviceMessageHandler(enqueueTask *usecase.EnqueueTask, logger port.Logger) Handler
```

需要扩展为同时支持两种模式：
```go
type deviceMessageHandler struct {
    mode              string
    // queue 模式依赖
    enqueue           *usecase.EnqueueTask
    // direct 模式依赖
    httpClient        port.HTTPClient
    bizIdemp          port.BusinessIdempotency
    phpEndpoint       string
    phpPath           string
    idempTTL          time.Duration
    publisher         port.CentrifugoPublisher
    publishChannel    string
    phpTimeout        time.Duration
    logger            port.Logger
}
```

构造函数扩展为能接受两种模式的完整依赖集合，或提供两个构造函数。推荐一个构造函数，按 mode 分支使用对应依赖——main.go 在装配时保证所需依赖不为 nil。

#### 4b. Handle 方法模式分支

```go
func (h *deviceMessageHandler) Handle(ctx context.Context, raw []byte) error {
    // === 公共：ParseEnvelope + Validate（两种模式复用）===
    env, err := ParseEnvelope(raw)
    if err != nil { ... }
    if err := env.Validate(); err != nil { ... }
    
    switch h.mode {
    case "direct":
        return h.handleDirect(ctx, env)
    default: // "queue"
        return h.handleQueue(ctx, env)
    }
}
```

`handleQueue` 就是当前已有的逻辑（ToTaskPayload → EnqueueTask）。

`handleDirect` 新增逻辑：
1. **goroutine 包装**：`go func() { h.directProcess(env) }()`
   - 防止阻塞 Consumer 的消息接收循环
   - goroutine 数量由消息速率自然控制（Consumer 本身是单 WebSocket 连接）
2. **构造 DeviceMessagePayload**（复用 `env.ToTaskPayload()`）
3. **业务幂等检查**（复用 `bizIdemp.Mark(event_id, ttl)`）
4. **构造 PHP 请求体**（复用 Worker 侧 `DeviceMessageHandler.buildPHPRequestBody` 的逻辑——为避免重复，后续可考虑抽取到公共位置，但本次直接复制）
5. **同步调 PHP API**：`httpClient.Post(ctx, phpEndpoint+phpPath, body, nil)`
6. **解析 PHP 响应**：code!=0 → 业务失败日志
7. **构造推送消息**：`{"event_id": "...", "device_id": "...", "processed": true/false, "php_code": 0, "php_message": "..."}`
8. **推送 Centrifugo**：`publisher.Publish(ctx, h.publishChannel, pushData)`
9. **完整日志**：每个阶段都记录 event_id + device_id + stage + status

### Step 5: main.go runConsumer 装配分支

```go
func runConsumer(cfg config.Config, logger port.Logger, registry *task.Registry) error {
    // ... 现有 Redis 客户端创建 ...
    
    switch cfg.DeviceMessage.Mode {
    case "direct":
        // Direct 模式：需要 HTTPClient + BusinessIdempotency + CentrifugoPublisher
        httpClient := httpclientadapter.NewClient(cfg.DeviceMessage.PHPTTimeout)
        bizIdemp := redisadapter.NewBusinessIdempotencyStore(redisClient)
        
        publisher := centrifugoadapter.NewPublisher(
            cfg.Centrifugo.Publish.HTTPEndpoint,
            cfg.Centrifugo.Publish.APIKey,
            cfg.Centrifugo.Publish.Timeout,
        )
        
        deviceHandler := centrifugoadapter.NewDeviceMessageHandlerDirect(
            httpClient, bizIdemp, publisher,
            cfg.DeviceMessage.PHPEndpoint, cfg.DeviceMessage.PHPPath,
            cfg.DeviceMessage.BizIdempotencyTTL,
            cfg.DeviceMessage.PublishChannel,
            cfg.DeviceMessage.PHPTTimeout,
            logger,
        )
    default: // "queue"
        // 现有逻辑：EnqueueTask → Asynq
        publisher := asynqadapter.NewClient(cfg.Redis, registry)
        defer publisher.Close()
        
        idempotencyStore := redisadapter.NewIdempotencyStore(redisClient, cfg.Gateway.Idempotency.TTL)
        enqueueTask := usecase.NewEnqueueTask(publisher, registry, idempotencyStore)
        
        deviceHandler := centrifugoadapter.NewDeviceMessageHandler(enqueueTask, logger)
    }
    
    // ... 注册到 Consumer ...
}
```

### Step 6: 测试

| 测试文件 | 覆盖 |
|---------|------|
| `config_test.go` | DeviceMessage.Mode 默认值/非法值拒绝；Centrifugo.Publish 默认值；direct 模式缺 publish 配置告警 |
| `publisher_test.go` | 构造请求正确、HTTP 非 2xx 返回 error、网络失败返回 error |
| `handler_device_message_direct_test.go`（或扩展现有 consumer_test.go） | direct 模式：幂等跳过、PHP 成功 + Publish、PHP 失败 + Publish 结果、goroutine 不阻塞 Handle 快速返回、Envelope 非法拒绝 |

---

## Dependencies and Considerations

### 依赖

**无新增外部依赖**。`net/http` 已是标准库；HTTP Client 适配器已存在；Redis Client 已在 runConsumer 中创建并可复用。

### 关键架构决策

1. **端口而非直接实现**：新增 `CentrifugoPublisher` 端口，Application/Handler 层不感知 Centrifugo HTTP API 细节——符合六边形架构。
2. **goroutine 解阻塞**：Consumer dispatch 是同步的，direct 模式需要 goroutine 包装防止消息堆积。这比 Consumer 层改 dispatch 为并发更安全（不影响 queue 模式现有行为）。
3. **PHP 调用逻辑复用**：Worker 侧 DeviceMessageHandler 的 `buildPHPRequestBody` + 错误分类逻辑，在 direct Handler 中复制一份。后续可考虑将公共的 PHP 调用逻辑抽到 Application 层独立组件（如 `internal/application/usecase/process_device_message.go`），但本次为最小改动。
4. **幂等键沿用 event_id**：direct 模式跳过 Asynq，但仍用 BusinessIdempotency（Redis）去重——防止重复处理。
5. **direct 模式不进 Worker**：config.mode=direct 时 Worker 端 DeviceMessageHandler 虽然仍注册到 Registry，但 Consumer 不会再投递 device:message 任务。这不会冲突，是正常的"没人发就没人收"。

### 可靠性影响

| 维度 | queue 模式 | direct 模式 |
|------|-----------|------------|
| 消息持久化 | Asynq Redis | 内存（Consumer goroutine） |
| 重试 | Asynq 指数退避 | 无重试（Consumer 不重发） |
| dead 队列 | Asynq archived | 丢弃（Consumer goroutine panic 也不会重发） |
| PHP 背压 | Worker 独立并发度 | Consumer goroutine 自动背压（消息速率限制） |
| 适用场景 | 高可靠、可重试 | 低延迟、低可靠要求 |

---

## Validation

- `gofmt -w .` → `gofmt -l .` 空输出
- `go vet ./...` 全绿
- `go build ./...` 全绿
- `go test -count=1 ./...` 全绿

### 功能验证清单

| # | 验证项 | 方式 |
|---|--------|------|
| 1 | mode=queue（默认）行为不变 | 现有 consumer_test.go 全部通过 |
| 2 | mode=direct Handler 幂等跳过 | 同一 event_id 两次调用只触发一次 PHP + Publish |
| 3 | mode=direct PHP 成功 + Publish 成功 | 完整链路 mock 验证 |
| 4 | mode=direct PHP 返回 code!=0 + 仍 Publish | 验证 PHP 失败也推送结果 |
| 5 | mode=direct goroutine 不阻塞 Handle | Handle 立即返回，goroutine 异步执行 |
| 6 | YAML mode 非法值启动失败 | config_test.go 覆盖 |
| 7 | YAML publish 配置解析正确 | config_test.go 覆盖 |
| 8 | Worker 不受 direct 模式影响 | Worker 仍能正常处理其他任务类型 |

---

## Risks

| 风险 | 影响 | 处理 |
|------|------|------|
| **Consumer CPU/内存压力** | direct 模式下高消息速率导致 goroutine 数爆炸 | 当前 Consumer 是单 WebSocket 连接，goroutine 数由 Centrifugo 消息速率限制。可考虑后续加 semaphore 控制并发（本次不做） |
| **direct 模式 panic 丢失消息** | goroutine panic 不会被 Asynq 捕获 | direct 模式是"尽力而为"语义；可加 recover + 日志兜底（本次做：`defer recover`） |
| **配置模式不匹配** | 切 mode 后忘了重启 Consumer 或 Worker | 启动时明确日志打印：`device_message.mode=queue|direct` |
| **Centrifugo Publish API Key 敏感** | 入配置文件可能泄漏 | 与 Token 同规则：config.example.yaml 用 `${ENV_VAR}` 占位，真实值从 Secret 注入 |
| **PHP 处理时间长** | goroutine 阻塞期间 Consumer 仍在接收消息，但不阻塞 dispatch | goroutine 数自然背压；如 PHP 持续慢，Consumer goroutine 堆积，可能内存上涨 |
