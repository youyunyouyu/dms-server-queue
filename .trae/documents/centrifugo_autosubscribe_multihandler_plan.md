# Centrifugo Consumer 自动订阅 + 多 Handler 改造 实施计划

## Repository Research

**当前实现（`internal/adapter/inbound/centrifugo/consumer.go`）：**
- 单 Consumer 连接 Centrifugo，在 `client.OnConnected` 回调内调用 `client.NewSubscription(cfg.Channel, centrifuge.SubscriptionConfig{Token: cfg.SubscriptionToken})` 再 `sub.Subscribe()` 主动订阅 `$device:events`。
- 用 `sub.OnPublication` 收消息 → `handlePublication` 解析 Envelope → 校验 → 构造 `DeviceMessagePayload` → `EnqueueTask` 投递 `device:message`。
- 断线重连由 centrifuge-go 内置 `MinReconnectDelay`/`MaxReconnectDelay` 承担；`Run` 阻塞在 `<-ctx.Done()`，取消后 `client.Close()` 优雅退出。

**配置（`internal/config/config.go` + `configs/config.example.yaml`）：**
- `CentrifugoConfig` 含 `Channel string`（默认 `$device:events`）、`Token`（连接 token）、`SubscriptionToken`（订阅 token）。
- `Load` 使用 `yaml.KnownFields(true)` **严格模式**：删除/重命名 YAML 字段会导致旧配置加载失败，必须作为部署迁移步骤处理。

**SDK 能力（`github.com/centrifugal/centrifuge-go v0.13.0`，go.mod 当前标 `// indirect`）：**
- 已提供服务端（自动）订阅事件：`client.OnPublication(ServerPublicationEvent{Channel, Publication.Data})` 接收自动订阅频道的消息；`client.OnSubscribed(ServerSubscribedEvent{Channel})` 通知某频道自动订阅成功；另有 `OnSubscribing`/`OnUnsubscribed`/`OnConnecting`/`OnConnected`/`OnDisconnected`。
- Centrifugo 端通过 Connection Token 的 `channels` claim（或服务端 OnConnect）完成自动订阅，客户端无需、也不应再主动 `Subscribe()`。

**已有文档：** `.trae/specs/centrifugo-consumer/`（spec/tasks/review）与 `docs/centrifugo.md` 描述的是旧的「主动订阅单频道」方案，对应实现已全部 `completed`。本次是对已落地链路的**订阅模型重构**，不改变 `device:message` 任务契约、Envelope 格式与 Asynq 投递逻辑。

**用户确认的范围：**
1. 只搭建多 Handler 机制 + 迁移现有 `$device:events`→`device:message` Handler；**不为** `$device:raw`/`$device:status`/`$device:command` 编造业务规则（其任务契约未定义，AGENTS.md §2 禁止编造）。
2. 期望订阅的 channel 由配置显式 `channels` 列表驱动（用于 Ready 判定与漂移告警）。

## Files and Modules

- `internal/adapter/inbound/centrifugo/consumer.go`：重构为「连接生命周期 + 多 Handler 分发器」。新增 `Handler` 接口、`handlers map`、`RegisterHandler`、三态状态机（Connecting/Connected/Ready）、`Ready()` 访问器；删除 `setupSubscription`/`NewSubscription`/`Subscribe`/`SubscriptionToken`；改用 `client.OnPublication` 按 channel 分发、`client.OnSubscribed` 追踪 Ready。
- `internal/adapter/inbound/centrifugo/handler_device_message.go`（新建）：把现有 `handlePublication` 的 Envelope 解析→校验→构造 `DeviceMessagePayload`→`EnqueueTask` 逻辑抽为 `deviceMessageHandler`，实现 `Handler` 接口，行为与日志字段保持不变。
- `internal/adapter/inbound/centrifugo/consumer_test.go`（新建）：内部测试覆盖按 channel 分发命中/未命中、Ready 状态机（全部订阅→Ready、部分→未 Ready、断线/重连重置）、未知 channel 告警路径。
- `internal/config/config.go`：`CentrifugoConfig` 用 `Channels []string` 替换 `Channel`/`SubscriptionToken`；更新 `centrifugoFileConfig` 与 `parseCentrifugoConfig`（空列表默认 `["$device:events"]`、非空去重与非空校验）；更新注释与默认常量。
- `internal/config/config_test.go`：同步配置用例（channels 默认值/自定义、移除 subscription_token 断言）。
- `configs/config.example.yaml`：删除 `subscription_token`，`channel` 改为 `channels` 列表，更新注释说明自动订阅由 Connection Token 承载。
- `cmd/dms-queue/main.go`：`runConsumer` 构造 Consumer 后，为 `cfg.Centrifugo.Channels` 注册 `deviceMessageHandler`，再 `Run`。
- `docs/development/decisions.md`：记录订阅模型变更决策（Connection Token 自动订阅、多 Handler 分发、三态生命周期）。
- `docs/centrifugo.md`：聚焦更新 §5.6（生命周期：连接后不再主动订阅）与 §11 配置示例，保持文档与实现一致。

## Implementation Steps

1. **抽取 Handler**：在 `centrifugo` 包定义 `Handler` 接口（`Handle(ctx context.Context, data []byte) error`），新建 `handler_device_message.go`，将现有 `handlePublication` 主体迁移为 `deviceMessageHandler`（持有 `*usecase.EnqueueTask` 与 `port.Logger`）。保持解析、校验、投递与日志字段完全不变，确保 Asynq 投递逻辑不受影响。
2. **重构 consumer.go**：
   - `Consumer` 增加 `handlers map[string]Handler`、`mu sync.RWMutex`，以及 `connected bool`/`ready bool`/`subscribed map[string]struct{}` 状态；新增 `RegisterHandler(channel, h)` 与 `Ready() bool`。
   - `Run` 中删除 `setupSubscription` 闭包与 `SubscriptionToken` 相关告警日志；`OnConnected` 只记录连接成功（含 `client_id`），不再调用任何订阅。
   - 注册事件：`OnConnecting`→Connecting；`OnConnected`→Connected 并重置 `subscribed`/`ready`；`OnDisconnected`→重置 `connected`/`ready`/`subscribed`；`OnSubscribed`→记录已订阅 channel，若 channel 不在 `cfg.Channels` 则 WARN，若 `cfg.Channels` 全部命中则置 `ready=true` 并日志；`OnPublication`→按 `event.Channel` 查 handler，命中则 `handler.Handle(ctx, data)`，未命中则 WARN（含 channel 与截断预览），不向上抛错。
   - 保持 `clientCfg` 重连配置、`client.Connect()`、`<-ctx.Done()`、`client.Close()` 不变。
3. **配置层改造**：`CentrifugoConfig` 改为 `Channels []string`；`parseCentrifugoConfig` 对空列表取默认 `["$device:events"]`、对非空列表去空串与去重并校验非空；移除 `Channel` 与 `SubscriptionToken` 字段及相关注释；`config.example.yaml` 同步（删 `subscription_token`、`channel`→`channels`）。
4. **装配**：`cmd/dms-queue/main.go` 的 `runConsumer` 中，`NewConsumer(cfg.Centrifugo, logger)` 后，遍历 `cfg.Centrifugo.Channels` 调用 `RegisterHandler` 注册 `NewDeviceMessageHandler(enqueueTask, logger)`，再 `consumer.Run(ctx)`。
5. **测试**：新增 `consumer_test.go`，用 fake handler + 可注入的 enqueue 替身断言分发命中/未命中与 Ready 转移（含断线重置）；更新 `config_test.go` 配置用例。
6. **文档**：`docs/development/decisions.md` 追加一条决策记录；`docs/centrifugo.md` 聚焦修订 §5.6 与 §11。
7. **验证**：`gofmt -w .` → `gofmt -l .`（空）→ `go vet ./...` → `go build ./...` → `go test -count=1 ./...`；执行 `go mod tidy` 确认 centrifuge-go 依赖标注正确（不升级版本）。

## Dependencies and Considerations

- **不新增依赖**；`centrifuge-go v0.13.0` 已存在。实现后跑 `go mod tidy` 确认其从 `// indirect` 归正为直接依赖（源码已 import），不升级版本。
- **严格配置模式的破坏性变更**：`KnownFields(true)` 下，移除 `subscription_token`、`channel`→`channels` 会让仍含旧键的配置加载失败。现有 `configs/config.yaml` 与所有部署配置必须同步清理，列为必须的部署迁移步骤。
- **Connection Token 的 `channels` claim 由 Token 生成端维护**，dms-server-queue 只消费；`cfg.Channels` 应与 Token 频道一致，Consumer 对不一致（缺失/多余）仅 WARN 不崩溃。
- **Ready 仅用于日志与可观测性**：`consumer` 子命令当前无 HTTP 服务，不暴露 `/readyz`（未来需要可再加，不在本次范围）。
- **保持单 Consumer 实例约束**（spec D012）：多 Handler 是单连接内的分发，不引入多连接。
- **PUB/SUB 无确认语义**：handler 返回 error 仅记录 WARN，不重试、不 ack（与现有行为一致）。
- **不编造 raw/status/command 业务**：新增 channel 须先定义其任务契约（Domain 任务类型 + Payload + 校验 + Worker Handler），再在 `runConsumer` 注册对应 Handler。

## Validation

- `gofmt -l .` 空输出；`go vet ./...` 全绿；`go build ./...` 成功。
- `go test -count=1 ./...` 全通过（含新增 `consumer_test.go` 与更新后的 `config_test.go`）。
- 静态断言：`internal/adapter/inbound/centrifugo` 内不再出现 `NewSubscription`/`.Subscribe(`/`SubscriptionToken`；`OnConnected` 回调内无订阅调用。
- 手动冒烟（依赖真实 Centrifugo 环境，非 CI 强制）：配置正确 Connection Token（含 `$device:events`）启动 consumer，观察日志 `connected` → 各 channel `subscribed` → `ready`；发布一条设备消息确认入队 `device:message`，日志字段与改造前一致。

## Risks

- **旧配置启动失败**：严格模式下 `subscription_token`/`channel` 残留会导致加载报错。缓解：交付说明明确列出配置迁移步骤（移除 `subscription_token`、`channel`→`channels`），并在部署前核对。
- **Token channels 与 cfg.Channels 不一致**：Consumer 只告警不阻塞，可能长期停在非 Ready。缓解：部署前核对 Connection Token 的 `channels` 与配置一致；日志输出缺失/多余 channel 便于排查。
- **重连后 Ready 判定残留**：每次 `OnConnected` 重置 `subscribed` 集合，确保 Ready 基于当前连接的订阅事件重新计算，缓解状态残留。
- **端到端联调不在 CI**：单测覆盖分发与状态逻辑；真实 Centrifugo 链路需预发环境手动验证（与原 spec AC-14 一致，依赖真实环境）。
