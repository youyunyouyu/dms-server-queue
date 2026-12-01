package centrifugo

import (
	"encoding/json"
	"testing"
)

// =============================================================================
// ParseEnvelope 测试
// =============================================================================

func TestParseEnvelope(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr bool
	}{
		{
			name: "合法 JSON 解析成功",
			raw:  `{"event_id":"evt-001","connection_id":"conn-abc","device_id":"394","message_type":1,"payload":{"temperature":25}}`,
		},
		{
			name:    "非法 JSON",
			raw:     `{bad json`,
			wantErr: true,
		},
		{
			name:    "空字符串",
			raw:     ``,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseEnvelope([]byte(tt.raw))
			if (err != nil) != tt.wantErr {
				t.Errorf("ParseEnvelope() error=%v wantErr=%v", err, tt.wantErr)
			}
		})
	}
}

// =============================================================================
// Envelope.Validate 测试
// =============================================================================

func TestEnvelopeValidate(t *testing.T) {
	validPayload := `{"temperature":25}`
	validEnvelope := func() Envelope {
		env, _ := ParseEnvelope([]byte(`{"event_id":"evt-001","connection_id":"conn-abc","device_id":"394","message_type":1,"payload":` + validPayload + `}`))
		return env
	}

	tests := []struct {
		name    string
		env     func() Envelope
		mutate  func(*Envelope)
		wantErr bool
	}{
		{
			name:    "完整合法 Envelope",
			env:     validEnvelope,
			mutate:  nil,
			wantErr: false,
		},
		{
			name:    "event_id 为空",
			env:     validEnvelope,
			mutate:  func(e *Envelope) { e.EventID = "" },
			wantErr: true,
		},
		{
			name:    "device_id 为空",
			env:     validEnvelope,
			mutate:  func(e *Envelope) { e.DeviceID = "" },
			wantErr: true,
		},
		{
			name:    "connection_id 为空",
			env:     validEnvelope,
			mutate:  func(e *Envelope) { e.ConnectionID = "" },
			wantErr: true,
		},
		{
			name:    "message_type < 1",
			env:     validEnvelope,
			mutate:  func(e *Envelope) { e.MessageType = 0 },
			wantErr: true,
		},
		{
			name:    "message_type 为负数",
			env:     validEnvelope,
			mutate:  func(e *Envelope) { e.MessageType = -5 },
			wantErr: true,
		},
		{
			name:    "payload 为 null",
			env:     validEnvelope,
			mutate:  func(e *Envelope) { e.Payload = json.RawMessage(`null`) },
			wantErr: true,
		},
		{
			name:    "payload 为空",
			env:     validEnvelope,
			mutate:  func(e *Envelope) { e.Payload = json.RawMessage{} },
			wantErr: true,
		},
		{
			name:    "message_type=1 边界通过",
			env:     validEnvelope,
			mutate:  func(e *Envelope) { e.MessageType = 1 },
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := tt.env()
			if tt.mutate != nil {
				tt.mutate(&env)
			}
			gotErr := env.Validate() != nil
			if gotErr != tt.wantErr {
				t.Errorf("Validate() gotErr=%v wantErr=%v (env=%+v)", gotErr, tt.wantErr, env)
			}
		})
	}
}

// =============================================================================
// Envelope.ToTaskPayload 测试
// =============================================================================

func TestEnvelopeToTaskPayload(t *testing.T) {
	env := Envelope{
		EventID:      "evt-001",
		ConnectionID: "conn-abc",
		DeviceID:     "394",
		MessageType:  1,
		Payload:      json.RawMessage(`{"temperature":25}`),
	}

	payload, err := env.ToTaskPayload()
	if err != nil {
		t.Fatalf("ToTaskPayload error: %v", err)
	}

	if payload.EventID != env.EventID {
		t.Errorf("EventID got %q want %q", payload.EventID, env.EventID)
	}
	if payload.DeviceID != env.DeviceID {
		t.Errorf("DeviceID got %q want %q", payload.DeviceID, env.DeviceID)
	}
	if payload.ConnectionID != env.ConnectionID {
		t.Errorf("ConnectionID got %q want %q", payload.ConnectionID, env.ConnectionID)
	}
	if payload.MessageType != env.MessageType {
		t.Errorf("MessageType got %d want %d", payload.MessageType, env.MessageType)
	}
}
