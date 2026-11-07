package task

import (
	"encoding/json"
	"testing"
)

func TestEnvelopeRoundTrip(t *testing.T) {
	data := json.RawMessage(`{"message":"hello"}`)
	envelope := NewEnvelope(DefaultProducerID, "correlation-1", "", data)

	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	var decoded Envelope
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if decoded.SchemaVersion != SchemaVersion {
		t.Fatalf("SchemaVersion = %d, want %d", decoded.SchemaVersion, SchemaVersion)
	}
	if decoded.ProducerID != DefaultProducerID {
		t.Fatalf("ProducerID = %q, want %q", decoded.ProducerID, DefaultProducerID)
	}
	if decoded.CorrelationID != "correlation-1" {
		t.Fatalf("CorrelationID = %q, want correlation-1", decoded.CorrelationID)
	}
	if string(decoded.Data) != `{"message":"hello"}` {
		t.Fatalf("Data = %s, want the original payload", decoded.Data)
	}
}

func TestEnvelopeValidate(t *testing.T) {
	tests := []struct {
		name     string
		envelope Envelope
	}{
		{
			name:     "unsupported schema version",
			envelope: Envelope{SchemaVersion: 2, ProducerID: DefaultProducerID, Data: json.RawMessage(`{}`)},
		},
		{
			name:     "missing producer id",
			envelope: Envelope{SchemaVersion: SchemaVersion, Data: json.RawMessage(`{}`)},
		},
		{
			name:     "missing data",
			envelope: Envelope{SchemaVersion: SchemaVersion, ProducerID: DefaultProducerID},
		},
		{
			name:     "null data",
			envelope: Envelope{SchemaVersion: SchemaVersion, ProducerID: DefaultProducerID, Data: json.RawMessage(`null`)},
		},
		{
			name:     "invalid data json",
			envelope: Envelope{SchemaVersion: SchemaVersion, ProducerID: DefaultProducerID, Data: json.RawMessage(`{"message":`)},
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			if err := testCase.envelope.Validate(); err == nil {
				t.Fatal("Validate() error = nil, want error")
			}
		})
	}
}
