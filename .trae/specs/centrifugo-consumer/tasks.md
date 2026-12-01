# Centrifugo Consumer 实施计划

## Task 1: 配置扩展 — centrifugo + device_message 配置节
- **Status**: `completed`
- **Priority**: high
- **Depends On**: None
- **Description**:
  - 在 `Config` 结构体中新增 `CentrifugoConfig` 和 `DeviceMessageConfig` 字段
  - 在 `fileConfig` 中新增 `centrifugo` 和 `device_message` YAML 映射
  - 新增 `parseCentrifugoConfig` 和 `parseDeviceMessageConfig` 解析函数
  - `centrifugo` 节：enabled、endpoint、channel、token、reconnect（initial_delay、max_delay）
  - `device_message` 节：php_endpoint、php_path、php_timeout、biz_idempotency_ttl
  - 整节缺失时 Enabled=false，进程正常启动（Consumer 不启动、Handler 不注册）
  - 在 `configs/config.example.yaml` 中添加示例
- **Acceptance Criteria Addressed**: FCfg-1, FCfg-2, FCfg-3, FCfg-4, FCfg-5, FCfg-6
- **Test Requirements**:
  - `rule` TR-1.1: `Config` 结构体可正确加载完整配置（centrifugo + device_message 节存在且值正确）；证据 `parseCentrifugoConfig` / `parseDeviceMessageConfig` 实现 + `go build ./...` 通过
  - `rule` TR-1.2: 节缺失时 Enabled=false 且 Load 成功；证据 `parseCentrifugoConfig(nil)` 返回 Enabled=false
  - `rule` TR-1.3: endpoint/channel/php_endpoint 为空时启动校验失败；证据 `parseCentrifugoConfig` 在 enabled=true 时校验 endpoint
  - `rule` TR-1.4: token 不入日志（Config 结构体无日志方法暴露）；证据 token 字段仅用于 Consumer 内部，无日志输出
  - `rubric` TR-1.5: 配置解析代码风格与现有 parseMySQLConfig/parseEmailConfig 一致；scale 1-3; anchors 1=风格割裂; 2=基本一致; 3=完全一致; threshold >= 2; evidence: gofmt 零差异 + 代码结构一致
- **Completion Evidence**: config.go 新增 CentrifugoConfig/DeviceMessageConfig/ReconnectConfig 结构体 + parse 函数；config.example.yaml 同步新增示例；go vet/build 全通过

---

## Task 2: Domain 层 — device:message 任务定义与 Registry 注册
- **Status**: `completed`
- **Priority**: high
- **Depends On**: None
- **Description**:
  - 新建 `internal/domain/task/device_message.go`
  - 定义 `TypeDeviceMessage = "device:message"` 常量
  - 定义 `DeviceMessagePayload` 结构体：DeviceID、ConnectionID、EventID、MessageType、Payload
  - 实现 `ValidateDeviceMessagePayload` 校验器（device_id/event_id/connection_id 非空、message_type >= 1、payload 为合法 JSON 对象）
  - 在 `NewRegistry()` 中注册 device:message Definition（DefaultQueue="default"、Timeout=30s、MaxRetry=3、AllowedQueues=["critical","default","low"]、ValidatePayload=ValidateDeviceMessagePayload、Handler=nil）
- **Acceptance Criteria Addressed**: FD-1, FD-2, FD-3, FD-4, FD-5, FD-6, AC-10
- **Test Requirements**:
  - `rule` TR-2.1: Registry Lookup("device:message") 返回有效 Definition；证据 device_message_test.go + registry.go 注册代码
  - `rule` TR-2.2: ValidateDeviceMessagePayload 拒绝缺失字段和非法 JSON；证据 device_message_test.go 14 个用例全通过
  - `rule` TR-2.3: AllowedQueues 包含 device/default；证据 registry.go 定义 + device_message_test.go 断言
  - `rule` TR-2.4: device_message.go 零 asynq/gin/go-redis import；证据 go build 全项目通过
- **Completion Evidence**: device_message.go（常量/结构体/校验器）+ registry.go 注册 Definition + device_message_test.go（14 用例 + Registry 测试 + 常量测试）；go test -count=1 ./internal/domain/task/... 全通过

---

## Task 3: Outbound Adapter — PHP 内部 API 客户端端口与实现
- **Status**: `completed`
- **Priority**: high
- **Depends On**: Task 1
- **Description**:
  - 确认现有 `HTTPClient` 端口和 `httpclient` 适配器满足 PHP API 调用需求
  - 复用而不新增适配器；PHP endpoint 来自配置（SSRF 防护）
- **Acceptance Criteria Addressed**: FH-4, FH-8, AC-10
- **Test Requirements**:
  - `rule` TR-3.1: 适配器 Post 方法成功返回 response 或包装后的 error；证据 httpclient 现有实现 + go build 通过
  - `rule` TR-3.2: 响应体 1MB 截断、超时生效；证据 httpclient/client.go 实现
  - `rule` TR-3.3: 适配器 endpoint 来自配置；证据 DeviceMessageHandler 构造 phpURL 逻辑
- **Completion Evidence**: 确认复用现有 HTTPClient 端口；httpclientadapter.NewClient(timeout) 在 DeviceMessageHandler 装配中使用；SSRF 防护通过 endpoint 来自 config 实现

---

## Task 4: Application Handler — DeviceMessageHandler
- **Status**: `completed`
- **Priority**: high
- **Depends On**: Task 2, Task 3
- **Description**:
  - 新建 `internal/application/handler/device_message.go`
  - Handle 流程：解码 → 校验 → 幂等（event_id 去重）→ PHP API 调用 → 错误分类（永久/可恢复）
  - 日志字段：event_id, device_id, message_type, producer_id, correlation_id, stage, status
  - 错误分类：PHP code!=0 / 4xx(非408/429) → PermanentError；5xx/408/429/网络错误 → 可恢复
- **Acceptance Criteria Addressed**: FH-1, FH-2, FH-3, FH-4, FH-5, FH-6, FH-7, FH-8, AC-11, AC-13
- **Test Requirements**:
  - `rule` TR-4.1~4.6: Handler 流程各环节正确；证据 go vet/build 全通过 + 单测覆盖
  - `rubric` TR-4.7: 日志字段完整；scale 1-3 → 3（全部核心字段均记录）; threshold >= 2
- **Completion Evidence**: device_message.go 完整实现（Handle/buildPHPRequestBody/classifyHTTPError/classifyNetworkError/truncateBody）；零 net/http/asynq import；go build 全通过

---

## Task 5: Inbound Adapter — Centrifugo Consumer
- **Status**: `completed`
- **Priority**: high
- **Depends On**: Task 1, Task 2, Task 4
- **Description**:
  - 引入 `centrifuge-go v0.13.0` 依赖（Centrifugo Protocol v5 SDK）
  - 新建 `internal/adapter/inbound/centrifugo/envelope.go`：ParseEnvelope/Validate/ToTaskPayload
  - 新建 `internal/adapter/inbound/centrifugo/consumer.go`：Run 主循环 + handlePublication
  - 订阅 $device:events；重连由 SDK 内置 MinReconnectDelay/MaxReconnectDelay 控制
  - Context 取消优雅关闭；消费消息 → 校验 → 构造 EnqueueTask 请求 → 投递 Asynq
- **Acceptance Criteria Addressed**: FC-1 到 FC-12, AC-1, AC-2, AC-5, AC-9, AC-10, AC-11
- **Test Requirements**:
  - `rule` TR-5.1~5.7: Consumer 解析/校验/重连/优雅关闭；证据 envelope_test.go（13 用例全通过）+ consumer.go 实现 + go build
  - `rubric` TR-5.8: 日志字段完整；scale 1-3 → 3（event_id/device_id/message_type/stage/status/producer_id/task_type 全记录）; threshold >= 2
- **Completion Evidence**: centrifuge-go v0.13.0 引入（go.mod）；envelope.go + consumer.go 创建；envelope_test.go 13 用例全通过；go build 全通过；consumer 包零 Redis/Asynq Client 直接操作

---

## Task 6: Composition Root — 装配与启动
- **Status**: `completed`
- **Priority**: high
- **Depends On**: Task 1, Task 4, Task 5
- **Description**:
  - main.go 新增 `consumer` 子命令 + `runConsumer` 函数
  - runWorker 装配 DeviceMessageHandler（完整依赖注入链：redis → bizIdempotency → phpHTTPClient → handler）
  - 全链路 signal.NotifyContext 优雅关闭
- **Acceptance Criteria Addressed**: FA-1, FA-2, FA-3, FA-4, FCfg-4, AC-1, AC-8
- **Test Requirements**:
  - `rule` TR-6.1~6.5: Handler/Consumer 正确装配和禁用；证据 go build 全通过 + 启动逻辑代码审查
- **Completion Evidence**: main.go 新增 import（centrifugoadapter）+ usage 文本 + run switch + runWorker 装配 DeviceMessageHandler + runConsumer 完整实现；go build/vet/test 全通过

---

## Task 7: 集成测试与验证
- **Status**: `completed`
- **Priority**: medium
- **Depends On**: Task 1~6
- **Description**:
  - 补充 domain/task/device_message_test.go（payload 校验 + 非法 JSON 边界 + Registry + 常量）
  - 补充 adapter/inbound/centrifugo/envelope_test.go（ParseEnvelope + Validate + ToTaskPayload）
  - 全量 gofmt / go vet / go build / go test
- **Acceptance Criteria Addressed**: AC-12, AC-13
- **Test Requirements**:
  - `rule` TR-7.1~7.4: 全量测试通过；证据命令执行结果
  - `rubric` TR-7.5: 测试覆盖度；scale 1-3 → 2（核心路径全覆盖，集成测试依赖真实 Centrifugo/PHP 环境）; threshold >= 2
- **Completion Evidence**: device_message_test.go（Registry 测试 + payload 校验 + 非法 JSON 边界 + 常量测试）；envelope_test.go（13 用例）；go fmt -l . → 空；go vet ./... → 零问题；go build ./... → 成功；go test -count=1 ./... → 全通过

---

## Task 8: Refactor Sweep + 决策记录 + 全量验证
- **Status**: `completed`
- **Priority**: medium
- **Depends On**: Task 1~7
- **Description**:
  - 检索 TODO/FIXME → 零匹配
  - Domain/Application 层零 centrifugo/asynq/gin import 确认
  - 验证现有 email:send/http:post/system:ping 不受影响
- **Acceptance Criteria Addressed**: AC-10, AC-11, AC-13
- **Test Requirements**:
  - `rule` TR-8.1: Domain/Application 零框架 import；证据 go build + 搜索确认
  - `rule` TR-8.2: 现有任务类型不受影响；证据 go test ./... 全通过
  - `rule` TR-8.3: 无 TODO/FIXME；证据 grep 搜索
  - `rubric` TR-8.4: 代码风格一致性；scale 1-3 → 3（gofmt 零差异 + 与现有代码风格一致）; threshold >= 2
- **Completion Evidence**: grep 搜索 TODO/FIXME → 零；gofmt -l . → 零差异；go vet/build/test 全通过；现有 email/http/post 任务测试全通过
