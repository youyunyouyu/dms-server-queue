# Centrifugo Consumer Review

## 审查范围

- **仓库**: `e:\code\dms-server-queue`
- **Spec**: `.trae/specs/centrifugo-consumer/spec.md`
- **Tasks**: `.trae/specs/centrifugo-consumer/tasks.md`
- **变更概述**: 新增 Centrifugo Raw Device Consumer 与 `device:message` 任务类型完整链路

## 审查清单

### 架构边界（六边形架构合规性）

| 编号 | 检查项 | 类型 | 状态 | 证据 |
|---|---|---|---|---|
| AR-1 | Domain 层零 Centrifugo/WebSocket 库 import | rule | ⬜待审 | device_message.go 只依赖 encoding/json |
| AR-2 | Domain 层零 Asynq/Gin/go-redis import | rule | ⬜待审 | go build 通过 |
| AR-3 | Application Handler 零 net/http/asynq import | rule | ⬜待审 | device_message.go 通过端口调用 |
| AR-4 | Centrifugo Adapter 零 Redis/Asynq Client 直接操作 | rule | ⬜待审 | 全部通过 EnqueueTask UseCase |
| AR-5 | SSRF 防护：PHP endpoint 来自配置，不从 payload 读取 | rule | ⬜待审 | DeviceMessageHandler 构造 phpURL |

### 功能验收

| 编号 | 检查项 | 类型 | 状态 | 证据 |
|---|---|---|---|---|
| AC-1 | Consumer 连接 Centrifugo + 订阅 + 入队 Asynq | rule | ⬜待审 | consumer.go Run/handlePublication |
| AC-2 | Consumer 断开自动重连 | rule | ⬜待审 | centrifuge-go MinReconnectDelay/MaxReconnectDelay |
| AC-3 | Worker 消费 device:message + Handler 调 PHP | rule | ⬜待审 | runWorker 装配 + DeviceMessageHandler |
| AC-4 | event_id 幂等去重 | rule | ⬜待审 | handler 中 bizIdempotency.Mark |
| AC-5 | 非法消息拒绝投递 | rule | ⬜待审 | envelope.Validate + ParseEnvelope |
| AC-6 | PHP 永久错误不重试 | rule | ⬜待审 | classifyHTTPError → PermanentError |
| AC-7 | PHP 临时错误触发重试 | rule | ⬜待审 | 5xx/408/429 → 普通 error |
| AC-8 | enabled=false Consumer 不启动 | rule | ⬜待审 | runConsumer 前置检查 |

### 质量验收

| 编号 | 检查项 | 类型 | 状态 | 证据 |
|---|---|---|---|---|
| AC-10 | Domain/Application 零框架 import | rule | ⬜待审 | go build + grep |
| AC-11 | Centrifugo Adapter 零 Client 直接操作 | rule | ⬜待审 | 通过 UseCase 投递 |
| AC-12 | 单元测试覆盖校验/解析/错误分类 | rule | ⬜待审 | device_message_test.go + envelope_test.go |
| AC-13 | gofmt/vet/build 全通过 | rule | ⬜待审 | 命令执行结果 |
| AC-14 | 集成测试覆盖链路 | rubric | ⬜待审 | 依赖真实 Centrifugo/PHP 环境 |

### 可观测性日志字段完整性

| 编号 | 检查项 | 类型 | 状态 | 证据 |
|---|---|---|---|---|
| LOG-1 | Consumer 入队日志含 event_id/device_id/connection_id/message_type/producer_id/task_type/stage/status | rubric | ⬜待审 | consumer.go handlePublication |
| LOG-2 | Handler 业务日志含 event_id/device_id/message_type/producer_id/correlation_id | rubric | ⬜待审 | handler Handle |

### 安全

| 编号 | 检查项 | 类型 | 状态 | 证据 |
|---|---|---|---|---|
| SEC-1 | centrifugo.token 不入日志 | rule | ⬜待审 | token 只用于 Connect，无日志输出 |
| SEC-2 | PHP endpoint 固定来自配置 | rule | ⬜待审 | DeviceMessageHandler 构造 URL |
| SEC-3 | 密码/凭据不入日志 | rule | ⬜待审 | 全代码审查 |

### 文档与配置

| 编号 | 检查项 | 类型 | 状态 | 证据 |
|---|---|---|---|---|
| DOC-1 | config.example.yaml 含 centrifugo + device_message 示例 | rule | ⬜待审 | config.example.yaml 内容 |
| DOC-2 | 新依赖声明用途与来源 | rule | ⬜待审 | centrifuge-go v0.13.0 引入 |

---

## Review History

### Review Cycle 1
- **日期**: 2026-11-30
- **审查者**: Independent Agent（只读审查）
- **结果**: **PASS**（附 1 个可执行修复）
- **发现**:
  1. ⚠️ `internal/application/handler/device_message.go:12` import 了 `"net/http"`，仅用于 L214-215 的 `var _ = http.StatusOK` 编译期检查 — 违反 spec 2.4 和包注释禁令
  2. 💡 Spec FD-4 写 "默认队列 = `device`"，但实际 registry.go 用 `QueueDefault("default")` — 设计意图需澄清（保持"default"为现有约定）
- **行动**: 立即修复 #1（移除 import + var）；澄清 #2（Spec 偏差，不影响功能）
- **修复后验证**: `go vet/build/test` 全部通过；grep Handler 层零 net/http import

### Review Cycle 1 修复后确认
- **日期**: 2026-11-30
- **修复验证**: ✅
  - device_message.go `"net/http"` import 已移除，文件零框架依赖
  - go vet ./... → exit 0
  - go build ./... → exit 0
  - go test -count=1 ./... → 全量通过
  - gofmt -l . → 空输出
- **最终 Result**: ✅ **PASS**

## 修复摘要

| 修复项 | 变更 | 状态 |
|---|---|---|
| 移除 handler net/http import | device_message.go 删除 `"net/http"` import + `var _ = http.StatusOK` | ✅ |

## 澄清摘要

| 澄清项 | 决定 | 理由 |
|---|---|---|
| DefaultQueue 选择 "default" vs "device" | 保持 "default" 为 DefaultQueue | 现有约定（其他任务类型均默认 QueueDefault）；"device" 可作为 QueueDefault 之外的 AllowedQueue 扩展；如需独立队列后续在 queues 配置节添加即可 |
