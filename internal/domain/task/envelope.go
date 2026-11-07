package task

import (
	"bytes"
	"encoding/json"
	"fmt"
)

const (
	// SchemaVersion 是当前统一任务信封的协议版本。
	SchemaVersion = 1
	// DefaultProducerID 是系统内部任务的默认生产者标识。
	DefaultProducerID = "system"
)

// Envelope 是生产者与消费者之间的统一任务信封。
//
// task_type 由 Asynq 任务类型承载，不放入信封；data 保存各任务类型自己的
// 业务载荷，必须是可以解析的 JSON。信封字段属于跨服务契约，变更需保持兼容。
type Envelope struct {
	SchemaVersion  int             `json:"schema_version"`
	ProducerID     string          `json:"producer_id"`
	CorrelationID  string          `json:"correlation_id"`
	IdempotencyKey string          `json:"idempotency_key"`
	Data           json.RawMessage `json:"data"`
}

// NewEnvelope 组装当前版本的信封；producerID 为空时使用系统默认生产者标识。
func NewEnvelope(producerID, correlationID, idempotencyKey string, data json.RawMessage) Envelope {
	if producerID == "" {
		producerID = DefaultProducerID
	}
	return Envelope{
		SchemaVersion:  SchemaVersion,
		ProducerID:     producerID,
		CorrelationID:  correlationID,
		IdempotencyKey: idempotencyKey,
		Data:           data,
	}
}

// Validate 校验信封版本和必要字段，避免消费端接受协议外的数据。
func (e Envelope) Validate() error {
	if e.SchemaVersion != SchemaVersion {
		return fmt.Errorf("unsupported envelope schema_version %d: want %d", e.SchemaVersion, SchemaVersion)
	}
	if e.ProducerID == "" {
		return fmt.Errorf("envelope producer_id is required")
	}
	trimmed := bytes.TrimSpace(e.Data)
	if len(trimmed) == 0 {
		return fmt.Errorf("envelope data is required")
	}
	if bytes.Equal(trimmed, []byte("null")) {
		return fmt.Errorf("envelope data must not be null")
	}
	if !json.Valid(e.Data) {
		return fmt.Errorf("envelope data is not valid JSON")
	}
	return nil
}
