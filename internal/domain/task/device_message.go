package task

import (
	"bytes"
	"encoding/json"
	"fmt"
)

const (
	// TypeDeviceMessage 是设备上行消息异步任务类型。
	// 由 Centrifugo Consumer 投递、Worker 消费并转发到 PHP 内部 API。
	TypeDeviceMessage Type = "device:message"

	// ProducerIDCentrifugoRawDevice 是 Centrifugo Consumer 投递的 producer 标识。
	ProducerIDCentrifugoRawDevice = "centrifugo-raw-device"
)

// DeviceMessagePayload 是 device:message 任务的业务载荷。
// 字段与 Centrifugo Raw Device Envelope 保持一致；payload 为设备原始 JSON 业务数据。
//
// 安全约束：
//   - DeviceID 来自认证上下文，不能信任消息体自报的 ID
//   - EventID 由 Centrifugo 服务端生成，作为全链路幂等键
//   - Payload 保持 JSON.RawMessage，Handler 层按业务需要解析
type DeviceMessagePayload struct {
	DeviceID     string          `json:"device_id"`
	ConnectionID string          `json:"connection_id"`
	EventID      string          `json:"event_id"`
	MessageType  int             `json:"message_type"`
	Payload      json.RawMessage `json:"payload"`
}

// ValidateDeviceMessagePayload 校验 device:message 的 payload 字段完整性。
//
// 校验规则：
//   - device_id / connection_id / event_id 非空
//   - message_type >= 1
//   - payload 为合法 JSON 对象（非 null、非数组、非标量）
//
// 不合法返回 PermanentError（任务不应重试）。
func ValidateDeviceMessagePayload(data json.RawMessage) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return NewPermanent(fmt.Errorf("device:message payload is required"))
	}
	if !json.Valid(data) {
		return NewPermanent(fmt.Errorf("device:message payload is not valid JSON"))
	}

	var payload DeviceMessagePayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return NewPermanent(fmt.Errorf("device:message payload decode failed: %w", err))
	}

	if payload.DeviceID == "" {
		return NewPermanent(fmt.Errorf("device:message device_id is required"))
	}
	if payload.ConnectionID == "" {
		return NewPermanent(fmt.Errorf("device:message connection_id is required"))
	}
	if payload.EventID == "" {
		return NewPermanent(fmt.Errorf("device:message event_id is required"))
	}
	if payload.MessageType < 1 {
		return NewPermanent(fmt.Errorf("device:message message_type must be >= 1, got %d", payload.MessageType))
	}

	payloadTrimmed := bytes.TrimSpace(payload.Payload)
	if len(payloadTrimmed) == 0 || bytes.Equal(payloadTrimmed, []byte("null")) {
		return NewPermanent(fmt.Errorf("device:message payload.payload must not be null or empty"))
	}

	return nil
}
