// Package centrifugo 实现 Centrifugo Raw Device 汇总频道 Consumer。
// 本包属于 Adapter（Inbound）层：负责 WebSocket 连接、订阅、消息解析与投递。
// 核心业务逻辑（Payload 校验、幂等、PHP API 调用）委托给 UseCase + Handler。
package centrifugo

import (
	"bytes"
	"encoding/json"
	"fmt"

	"dms-server-queue/internal/domain/task"

	"github.com/google/uuid"
)

// Envelope 是 Centrifugo Raw Device 汇总频道发布的消息结构。
// 由 Centrifugo 服务端在 Raw Device 消息处理流程中统一生成，
// 双发布到设备专属频道和汇总频道时复用同一 Envelope（相同 event_id）。
//
// 字段来源约束（由 Centrifugo 端保证）：
//   - event_id: Centrifugo 服务端生成（UUIDv7 或等价全局唯一 ID）
//   - connection_id: Centrifugo WebSocket 连接唯一标识
//   - device_id: 来自认证上下文，不能信任消息体自报的 ID
//   - message_type: 设备业务消息类型
//   - payload: 设备原始 JSON 业务数据
type Envelope struct {
	EventID      string          `json:"event_id"`
	ConnectionID string          `json:"connection_id"`
	DeviceID     string          `json:"device_id"`
	MessageType  int             `json:"message_type"`
	Payload      json.RawMessage `json:"payload"`
	Success      *bool           `json:"success,omitempty"`
}

// newEventID generates the server side event id for an authenticated upstream
// message. Device supplied identifiers are never trusted.
func newEventID() (string, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", err
	}
	return id.String(), nil
}

// ParseEnvelope 从 Centrifugo 收到的原始字节中解析 Envelope。
// 解析失败（非法 JSON）返回错误并拒绝投递。
func ParseEnvelope(raw []byte) (Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return Envelope{}, fmt.Errorf("centrifugo envelope decode failed: %w", err)
	}
	return env, nil
}

// Validate 校验 Envelope 必要字段。
// 返回错误表示消息非法，Consumer 应拒绝投递并记录错误日志。
func (e Envelope) Validate() error {
	if e.EventID == "" {
		return fmt.Errorf("envelope.event_id is required")
	}
	if e.DeviceID == "" {
		return fmt.Errorf("envelope.device_id is required")
	}
	if e.ConnectionID == "" {
		return fmt.Errorf("envelope.connection_id is required")
	}
	if e.MessageType < 1 {
		return fmt.Errorf("envelope.message_type must be >= 1, got %d", e.MessageType)
	}

	trimmed := bytes.TrimSpace(e.Payload)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("envelope.payload must not be null or empty")
	}

	return nil
}

// ToTaskPayload 将 Envelope 转换为 task.DeviceMessagePayload，
// 用于构造 EnqueueTask 请求的 Data 字段。
func (e Envelope) ToTaskPayload() (task.DeviceMessagePayload, error) {
	return task.DeviceMessagePayload{
		DeviceID:     e.DeviceID,
		ConnectionID: e.ConnectionID,
		EventID:      e.EventID,
		MessageType:  e.MessageType,
		Payload:      e.Payload,
	}, nil
}
