package centrifugo

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"time"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/application/usecase"
	"dms-server-queue/internal/domain/task"
)

// Handler 处理一个 Centrifugo 自动订阅频道收到的原始消息。
//
// 每个频道注册一个独立 Handler，由 Consumer 按 channel 分发。
// 实现方负责解析、校验与业务投递；返回的 error 仅用于可观测性与测试断言——
// Centrifugo PUB/SUB 无确认语义，Consumer 不会据此重试或 ack，Handler 自身
// 应负责输出详尽的结构化日志（含 event_id / device_id 等追踪字段）。
type Handler interface {
	Handle(ctx context.Context, channel string, data []byte) error
}

// PHPSuccessResponse 是 PHP 内部 API 成功时的响应体结构。
// 与 Worker 侧 device:message Handler 的结构保持一致。
type PHPSuccessResponse struct {
	Code int `json:"code"`
}

// phpRequestMeta 是 PHP 请求体中的 meta 字段。
type phpRequestMeta struct {
	EventID      string `json:"event_id"`
	DeviceID     string `json:"device_id"`
	ConnectionID string `json:"connection_id"`
	MessageType  int    `json:"message_type"`
}

// deviceMessageHandler 处理设备消息汇总频道（默认 $device:events）的上行消息。
// 支持两种处理模式：
//
//  1. queue 模式（默认）：解析 Envelope → 校验 → 构造 DeviceMessagePayload →
//     调用 EnqueueTask 投递 device:message 到 Asynq，由 Worker 异步消费。
//
//  2. direct 模式：解析 Envelope → 校验 → 幂等 → goroutine 内同步调 PHP API
//     → 获取 PHP 返回值 → 推送 Centrifugo Publish 到结果频道。跳过 Asynq，缩短延迟。
//
// 架构约束：
//   - 不直接操作 Redis / Asynq Client（queue 模式通过 EnqueueTask UseCase）
//   - 不直接操作 net/http（通过 port.HTTPClient）
//   - PHP endpoint / path / Centrifugo publish endpoint 全部来自配置，不从 payload 读取（SSRF 防护）
//   - Envelope 校验在 Handler 层完成，非法消息拒绝处理
type deviceMessageHandler struct {
	mode string // "queue" | "direct"

	// queue 模式依赖
	enqueue *usecase.EnqueueTask

	// direct 模式依赖
	httpClient  port.HTTPClient
	bizIdemp    port.BusinessIdempotency
	bizIdempTTL time.Duration
	phpEndpoint string
	phpPath     string
	phpTimeout  time.Duration
	publisher   port.CentrifugoPublisher
	// concurrency 控制 direct 模式下最大同时运行的 goroutine 数量；
	// 通过 directSem channel（容量 = concurrency）实现有界并发，防止高消息速率下 goroutine 爆炸。
	concurrency int
	directSem   chan struct{}

	logger port.Logger
}

// NewDeviceMessageHandler 创建设备消息 Handler（queue 模式）。
// 装配：EnqueueTask UseCase + Logger。
func NewDeviceMessageHandler(enqueueTask *usecase.EnqueueTask, logger port.Logger) Handler {
	return &deviceMessageHandler{
		mode:    "queue",
		enqueue: enqueueTask,
		logger:  logger,
	}
}

// NewDeviceMessageHandlerDirect 创建设备消息 Handler（direct 模式）。
// 装配：HTTPClient + BusinessIdempotency + CentrifugoPublisher + PHP 配置 + Concurrency + Logger。
// direct 模式下 Consumer 直接同步调 PHP API 并推送 Centrifugo 结果频道。
// 推送频道按消息的 ConnectionID 动态拼接："$connection:{connection_id}:response"。
// concurrency 为 direct 模式最大并发 goroutine 数；为 0 时退化为默认 100。
func NewDeviceMessageHandlerDirect(
	httpClient port.HTTPClient,
	bizIdemp port.BusinessIdempotency,
	bizIdempTTL time.Duration,
	phpEndpoint, phpPath string,
	phpTimeout time.Duration,
	publisher port.CentrifugoPublisher,
	concurrency int,
	logger port.Logger,
) Handler {
	if concurrency <= 0 {
		concurrency = 100
	}
	return &deviceMessageHandler{
		mode:        "direct",
		httpClient:  httpClient,
		bizIdemp:    bizIdemp,
		bizIdempTTL: bizIdempTTL,
		phpEndpoint: phpEndpoint,
		phpPath:     phpPath,
		phpTimeout:  phpTimeout,
		publisher:   publisher,
		concurrency: concurrency,
		directSem:   make(chan struct{}, concurrency),
		logger:      logger,
	}
}

// Handle 实现 Handler 接口，按 mode 分支处理汇总频道发布的一条消息。
//
// 公共流程：解析 Envelope → 校验。
// queue 模式：构造 DeviceMessagePayload JSON → 调用 EnqueueTask.Execute 投递。
// direct 模式：goroutine 包装（不阻塞 Consumer）→ 幂等 → 同步调 PHP → 推送 Centrifugo 结果。
//
// 非法消息（ParseEnvelope / Validate 失败）两种模式均拒绝处理。
func (h *deviceMessageHandler) Handle(ctx context.Context, channel string, raw []byte) error {
	h.logger.Debug("centrifugo message received raw",
		port.F("stage", "receive"),
		port.F("mode", h.mode),
		port.F("raw_preview", truncateRaw(string(raw), 500)),
	)

	// 1. 解析 Envelope（公共）
	env, err := ParseEnvelope(raw)
	if err != nil {
		h.logger.Error("centrifugo envelope parse failed",
			port.F("stage", "parse"),
			port.F("status", "invalid"),
			port.F("error", err),
			port.F("raw_preview", truncateRaw(string(raw), 200)),
		)
		return err
	}

	// 2. 校验 Envelope 必要字段（公共）
	if err := env.Validate(); err != nil {
		h.logger.Error("centrifugo envelope validation failed",
			port.F("event_id", env.EventID),
			port.F("device_id", env.DeviceID),
			port.F("stage", "validate"),
			port.F("status", "invalid"),
			port.F("error", err),
		)
		return err
	}

	h.logger.Info("centrifugo envelope received",
		port.F("event_id", env.EventID),
		port.F("device_id", env.DeviceID),
		port.F("connection_id", env.ConnectionID),
		port.F("message_type", env.MessageType),
		port.F("producer_id", task.ProducerIDCentrifugoRawDevice),
		port.F("task_type", string(task.TypeDeviceMessage)),
		port.F("mode", h.mode),
		port.F("stage", "receive"),
		port.F("status", "ok"),
	)

	// 3. 按模式分支
	switch h.mode {
	case "direct":
		// 并发上限控制：先尝试获取 semaphore，满时用 non-blocking select 快速丢弃
		// —— Consumer dispatch 是同步调用，不能阻塞消息接收；direct 模式是"尽力而为"语义。
		select {
		case h.directSem <- struct{}{}:
			// 拿到信号量 → 启动 goroutine，结束时释放
			go func() {
				defer func() {
					<-h.directSem
				}()
				h.directProcess(ctx, channel, env)
			}()
			return nil
		default:
			h.logger.Warn("centrifugo direct concurrency limit reached, message dropped",
				port.F("event_id", env.EventID),
				port.F("device_id", env.DeviceID),
				port.F("concurrency_limit", h.concurrency),
				port.F("stage", "concurrency"),
				port.F("status", "dropped"),
			)
			// 返回错误让上层可观测，不影响 Consumer 运行
			return fmt.Errorf("direct concurrency limit (%d) reached, event_id=%s dropped", h.concurrency, env.EventID)
		}
	default: // "queue"
		return h.handleQueue(ctx, env)
	}
}

// handleQueue 队列模式：构造 DeviceMessagePayload → EnqueueTask 入队。
func (h *deviceMessageHandler) handleQueue(ctx context.Context, env Envelope) error {
	// 构造 DeviceMessagePayload JSON
	payload, err := env.ToTaskPayload()
	if err != nil {
		h.logger.Error("centrifugo envelope to task payload failed",
			port.F("event_id", env.EventID),
			port.F("error", err),
		)
		return err
	}

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		h.logger.Error("centrifugo task payload marshal failed",
			port.F("event_id", env.EventID),
			port.F("error", err),
		)
		return err
	}

	// 投递到 Asynq
	output, err := h.enqueue.Execute(ctx, usecase.EnqueueTaskInput{
		TaskType:       task.TypeDeviceMessage,
		ProducerID:     task.ProducerIDCentrifugoRawDevice,
		CorrelationID:  env.EventID,
		IdempotencyKey: env.EventID,
		Data:           payloadBytes,
	})

	if err != nil {
		h.logger.Warn("centrifugo enqueue task failed",
			port.F("event_id", env.EventID),
			port.F("device_id", env.DeviceID),
			port.F("producer_id", task.ProducerIDCentrifugoRawDevice),
			port.F("stage", "enqueue"),
			port.F("status", "failed"),
			port.F("error", err),
		)
		return err
	}

	h.logger.Info("centrifugo task enqueued",
		port.F("event_id", env.EventID),
		port.F("device_id", env.DeviceID),
		port.F("connection_id", env.ConnectionID),
		port.F("message_type", env.MessageType),
		port.F("task_id", output.TaskID),
		port.F("queue", output.Queue),
		port.F("task_type", string(output.TaskType)),
		port.F("producer_id", output.ProducerID),
		port.F("correlation_id", env.EventID),
		port.F("mode", h.mode),
		port.F("stage", "enqueue"),
		port.F("status", "success"),
	)
	return nil
}

// directProcess direct 模式完整处理流程（goroutine 内执行）。
// 包含：recover、幂等检查、PHP 调用、推送 Centrifugo 结果频道、完整日志。
func (h *deviceMessageHandler) directProcess(ctx context.Context, channel string, env Envelope) {
	defer func() {
		if r := recover(); r != nil {
			h.logger.Error("centrifugo direct process panic recovered",
				port.F("event_id", env.EventID),
				port.F("device_id", env.DeviceID),
				port.F("panic", fmt.Sprint(r)),
				port.F("stage", "direct"),
				port.F("status", "panic"),
			)
		}
	}()

	// 使用带独立超时的 context（goroutine 不能依赖 Consumer 的 ctx 生命周期）
	processCtx, cancel := context.WithTimeout(ctx, h.phpTimeout)
	defer cancel()

	// 1. 构造 DeviceMessagePayload
	payload, err := env.ToTaskPayload()
	if err != nil {
		h.logger.Error("centrifugo direct to task payload failed",
			port.F("event_id", env.EventID),
			port.F("device_id", env.DeviceID),
			port.F("error", err),
		)
		return
	}

	// 2. 业务幂等检查 — event_id 去重，已处理则跳过
	saved, err := h.bizIdemp.Mark(processCtx, env.EventID, h.bizIdempTTL)
	if err != nil {
		h.logger.Warn("centrifugo direct business idempotency check failed",
			port.F("event_id", env.EventID),
			port.F("error", err),
		)
		// 幂等存储故障不阻断处理——继续执行，业务幂等由 PHP 兜底
	}
	if !saved {
		h.logger.Info("centrifugo direct duplicate skipped (event_id already processed)",
			port.F("event_id", env.EventID),
			port.F("device_id", env.DeviceID),
			port.F("connection_id", env.ConnectionID),
		)
		return
	}

	// 3. 构造 PHP 请求体（与 Worker 侧 buildPHPRequestBody 逻辑一致）
	phpBodyBytes, err := h.buildPHPRequestBody(payload)
	if err != nil {
		h.logger.Error("centrifugo direct build php request body failed",
			port.F("event_id", env.EventID),
			port.F("error", err),
		)
		return
	}

	phpURL := h.phpEndpoint + h.phpPath

	h.logger.Info("centrifugo direct calling php api",
		port.F("event_id", env.EventID),
		port.F("device_id", env.DeviceID),
		port.F("connection_id", env.ConnectionID),
		port.F("message_type", env.MessageType),
		port.F("php_url", phpURL),
		port.F("stage", "call_php"),
	)

	// 4. 同步调 PHP API
	result, err := h.httpClient.Post(processCtx, phpURL, phpBodyBytes, nil)
	if err != nil {
		classified := h.classifyNetworkError(err)
		h.logger.Warn("centrifugo direct php api network error",
			port.F("event_id", env.EventID),
			port.F("device_id", env.DeviceID),
			port.F("php_url", phpURL),
			port.F("stage", "call_php"),
			port.F("error", classified),
		)
		return
	}

	// 5. HTTP 状态码分类
	if result.StatusCode >= 400 {
		h.logger.Warn("centrifugo direct php api http error",
			port.F("event_id", env.EventID),
			port.F("device_id", env.DeviceID),
			port.F("status_code", result.StatusCode),
			port.F("stage", "call_php"),
		)
		return
	}

	// 6. 解析 PHP 业务响应
	var phpResp PHPSuccessResponse
	if len(result.Body) > 0 {
		if err := json.Unmarshal(result.Body, &phpResp); err != nil {
			h.logger.Warn("centrifugo direct php response decode failed",
				port.F("event_id", env.EventID),
				port.F("status_code", result.StatusCode),
				port.F("body_preview", truncateBody(string(result.Body), 200)),
			)
			return
		}
	}
	isSuccess := phpResp.Code == 200

	// 7. PHP 成功 — 推送成功结果
	h.logger.Info("centrifugo direct php api success",
		port.F("event_id", env.EventID),
		port.F("device_id", env.DeviceID),
		port.F("connection_id", env.ConnectionID),
		port.F("message_type", env.MessageType),
		port.F("php_code", phpResp.Code),
		port.F("stage", "php_done"),
		port.F("status", "success"),
	)
	h.pushResult(processCtx, channel, env, isSuccess, result.Body)
}

// buildPHPRequestBody 构造成 PHP 内部 API 期望的 JSON 请求体（与 Worker 侧逻辑一致）。
func (h *deviceMessageHandler) buildPHPRequestBody(payload task.DeviceMessagePayload) ([]byte, error) {
	// 把设备 payload 展开成 map，后续与 meta 合并
	var merged map[string]json.RawMessage
	if err := json.Unmarshal(payload.Payload, &merged); err != nil {
		// payload 不是 object（虽然 Validate 已校验过，这里兜底）：退而用空 map
		merged = map[string]json.RawMessage{}
	}

	metaBytes, err := json.Marshal(phpRequestMeta{
		EventID:      payload.EventID,
		DeviceID:     payload.DeviceID,
		ConnectionID: payload.ConnectionID,
		MessageType:  payload.MessageType,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal meta: %w", err)
	}
	merged["meta"] = metaBytes

	result, err := json.Marshal(merged)
	if err != nil {
		return nil, fmt.Errorf("marshal merged body: %w", err)
	}

	return result, nil
}

// classifyNetworkError 将网络错误分类为可恢复 error。
func (h *deviceMessageHandler) classifyNetworkError(err error) error {
	var netErr net.Error
	if netErrorAs(err, &netErr) {
		return fmt.Errorf("centrifugo direct network error: %w", err)
	}
	return fmt.Errorf("centrifugo direct php api request failed: %w", err)
}

// netErrorAs 检查 error 是否为 net.Error（包装 errors.As 便于单测 mock）。
var netErrorAs = func(err error, target interface{}) bool {
	// errors.As 需要具体 *net.Error 类型目标，这里用类型断言替代
	if _, ok := err.(net.Error); ok {
		return true
	}
	return false
}

// getChannel 获取动态频道名称。
func (h *deviceMessageHandler) getPublishChannel(channel string, env Envelope) string {
	if channel == "$device:event" {
		return fmt.Sprintf("$device:%s:cmd", env.DeviceID)
	}
	return fmt.Sprintf("$connection:%s:response", env.ConnectionID)
}

// pushResult 构造 Centrifugo 推送消息体并发布到动态频道 "$connection:{connection_id}:response"。
// processed: PHP 处理是否成功
// phpCode: PHP HTTP 状态码或业务 code（负数表示网络错误）
// message: PHP 返回的 message 或错误描述
// 推送失败只输出 WARN，不影响处理语义（结果已日志化）。
func (h *deviceMessageHandler) pushResult(ctx context.Context, channel string, env Envelope, isSuccess bool, body []byte) {
	// 动态频道：每条 Centrifugo 连接独立的响应频道
	publishChannel := h.getPublishChannel(channel, env)
	eventID, err := newEventID()
	if err != nil {
		h.logger.Warn("centrifugo direct push result newEventID failed",
			port.F("event_id", env.EventID),
			port.F("error", err),
		)
		return
	}
	resEnv := Envelope{
		EventID:      eventID,
		DeviceID:     env.DeviceID,
		ConnectionID: env.ConnectionID,
		MessageType:  env.MessageType,
		Payload:      json.RawMessage(body),
		Success:      &isSuccess,
	}

	resultBytes, err := json.Marshal(resEnv)
	if err != nil {
		h.logger.Warn("centrifugo direct push result marshal failed",
			port.F("event_id", env.EventID),
			port.F("error", err),
		)
		return
	}

	if err := h.publisher.Publish(ctx, publishChannel, resultBytes); err != nil {
		h.logger.Warn("centrifugo direct push publish failed",
			port.F("event_id", env.EventID),
			port.F("device_id", env.DeviceID),
			port.F("channel", channel),
			port.F("error", err),
		)
		return
	}

	h.logger.Info("centrifugo direct push published",
		port.F("event_id", env.EventID),
		port.F("device_id", env.DeviceID),
		port.F("channel", channel),
		port.F("stage", "publish"),
		port.F("status", "success"),
	)
}

// truncateBody 截断响应体预览到指定长度。
func truncateBody(body string, maxLen int) string {
	if len(body) <= maxLen {
		return body
	}
	return body[:maxLen] + "..."
}
