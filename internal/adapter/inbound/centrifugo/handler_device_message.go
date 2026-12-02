package centrifugo

import (
	"context"
	"encoding/json"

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
	Handle(ctx context.Context, data []byte) error
}

// deviceMessageHandler 处理设备消息汇总频道（默认 $device:events）的上行消息：
// 解析 Envelope → 校验 → 构造 DeviceMessagePayload → 调用 EnqueueTask 投递 device:message。
//
// 架构约束：
//   - 不直接操作 Redis / Asynq Client，全部通过 EnqueueTask UseCase 投递
//   - 不做 payload 业务转换（保持设备原始 JSON）
//   - Envelope 校验在 Handler 层完成，非法消息拒绝投递
type deviceMessageHandler struct {
	enqueue *usecase.EnqueueTask
	logger  port.Logger
}

// NewDeviceMessageHandler 创建设备消息 Handler；由 Composition Root 装配并注册到对应 channel。
func NewDeviceMessageHandler(enqueueTask *usecase.EnqueueTask, logger port.Logger) Handler {
	return &deviceMessageHandler{
		enqueue: enqueueTask,
		logger:  logger,
	}
}

// Handle 实现 Handler 接口，处理汇总频道发布的一条消息。
//
// 流程：解析 Envelope → 校验 → 构造 DeviceMessagePayload JSON → 调用 EnqueueTask.Execute。
// 投递成功/失败均记录结构化日志；非法消息拒绝投递。
func (h *deviceMessageHandler) Handle(ctx context.Context, raw []byte) error {
	h.logger.Debug("centrifugo message received raw",
		port.F("stage", "receive"),
		port.F("raw_preview", truncateRaw(string(raw), 500)),
	)
	// 1. 解析 Envelope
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

	// 2. 校验 Envelope 必要字段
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
		port.F("stage", "receive"),
		port.F("status", "ok"),
	)

	// 3. 构造 DeviceMessagePayload JSON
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

	// 4. 投递到 Asynq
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
		port.F("stage", "enqueue"),
		port.F("status", "success"),
	)
	return nil
}
