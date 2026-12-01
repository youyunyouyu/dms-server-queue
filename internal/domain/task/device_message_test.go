package task

import (
	"strings"
	"testing"
)

// =============================================================================
// ValidateDeviceMessagePayload 测试
// =============================================================================

func TestValidateDeviceMessagePayload(t *testing.T) {
	tests := []struct {
		name    string
		rawJSON string
		wantErr bool
	}{
		{
			name:    "合法 payload 通过",
			rawJSON: `{"device_id":"394","connection_id":"conn-uuid-abc","event_id":"01936f25-9b50-7b62-9e9c-2d1234567890","message_type":1,"payload":{"temperature":25,"status":1}}`,
			wantErr: false,
		},
		{
			name:    "device_id 为空",
			rawJSON: `{"device_id":"","connection_id":"conn-uuid-abc","event_id":"evt-001","message_type":1,"payload":{"k":"v"}}`,
			wantErr: true,
		},
		{
			name:    "connection_id 为空",
			rawJSON: `{"device_id":"394","connection_id":"","event_id":"evt-001","message_type":1,"payload":{"k":"v"}}`,
			wantErr: true,
		},
		{
			name:    "event_id 为空",
			rawJSON: `{"device_id":"394","connection_id":"conn-abc","event_id":"","message_type":1,"payload":{"k":"v"}}`,
			wantErr: true,
		},
		{
			name:    "message_type < 1",
			rawJSON: `{"device_id":"394","connection_id":"conn-abc","event_id":"evt-001","message_type":0,"payload":{"k":"v"}}`,
			wantErr: true,
		},
		{
			name:    "message_type 为负数",
			rawJSON: `{"device_id":"394","connection_id":"conn-abc","event_id":"evt-001","message_type":-1,"payload":{"k":"v"}}`,
			wantErr: true,
		},
		{
			name:    "payload 为 null",
			rawJSON: `{"device_id":"394","connection_id":"conn-abc","event_id":"evt-001","message_type":1,"payload":null}`,
			wantErr: true,
		},
		{
			name:    "payload 为空对象通过",
			rawJSON: `{"device_id":"394","connection_id":"conn-abc","event_id":"evt-001","message_type":1,"payload":{}}`,
			wantErr: false,
		},
		{
			name:    "完整合法 message_type=1 边界通过",
			rawJSON: `{"device_id":"394","connection_id":"conn-abc","event_id":"evt-001","message_type":1,"payload":{"k":"v"}}`,
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotErr := ValidateDeviceMessagePayload([]byte(tt.rawJSON)) != nil
			if gotErr != tt.wantErr {
				t.Errorf("ValidateDeviceMessagePayload() gotErr=%v wantErr=%v (input=%s)", gotErr, tt.wantErr, tt.rawJSON)
			}
		})
	}
}

// =============================================================================
// 非法 JSON 边界测试
// =============================================================================

func TestValidateDeviceMessagePayloadInvalidJSON(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr string // 错误消息应包含的关键字
	}{
		{"空输入", "", "required"},
		{"null 输入", "null", "required"},
		{"非法 JSON 结构", "{bad", "valid JSON"},
		{"数组而非对象", "[1,2,3]", "decode failed"},
		{"空格填充", "   ", "required"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateDeviceMessagePayload([]byte(tt.raw))
			if err == nil {
				t.Fatalf("expected error for %q", tt.name)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("error %q does not contain %q", err.Error(), tt.wantErr)
			}
		})
	}
}

// =============================================================================
// Registry 注册测试
// =============================================================================

func TestRegistryDeviceMessageDefinition(t *testing.T) {
	registry := NewRegistry()

	def, ok := registry.Lookup(TypeDeviceMessage)
	if !ok {
		t.Fatalf("device:message not found in registry")
	}

	if def.DefaultQueue != QueueDefault {
		t.Errorf("DefaultQueue got %q want %q", def.DefaultQueue, QueueDefault)
	}
	if def.Timeout != 30*1000*1000*1000 { // 30s in nanoseconds
		t.Errorf("Timeout got %v want 30s", def.Timeout)
	}
	if def.MaxRetry != 3 {
		t.Errorf("MaxRetry got %d want 3", def.MaxRetry)
	}

	allowed := map[string]bool{}
	for _, q := range def.AllowedQueues {
		allowed[q] = true
	}
	if !allowed[QueueDefault] {
		t.Errorf("AllowedQueues missing default queue")
	}
}

// =============================================================================
// 类型常量测试
// =============================================================================

func TestDeviceMessageTypeConstants(t *testing.T) {
	if TypeDeviceMessage != "device:message" {
		t.Errorf("TypeDeviceMessage got %q want %q", TypeDeviceMessage, "device:message")
	}
	if ProducerIDCentrifugoRawDevice != "centrifugo-raw-device" {
		t.Errorf("ProducerID got %q want %q", ProducerIDCentrifugoRawDevice, "centrifugo-raw-device")
	}
}
