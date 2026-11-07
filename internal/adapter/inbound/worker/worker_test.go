package worker

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/hibiken/asynq"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/domain/task"
)

// logRecord 保存一次日志调用，便于断言基线字段是否齐全。
type logRecord struct {
	msg    string
	fields map[string]any
}

// recordingLogger 是日志端口的测试替身，按级别记录调用。
type recordingLogger struct {
	info []logRecord
	errs []logRecord
}

func (l *recordingLogger) Debug(string, ...port.Field) {}

func (l *recordingLogger) Info(msg string, fields ...port.Field) {
	l.info = append(l.info, logRecord{msg: msg, fields: toMap(fields)})
}

func (l *recordingLogger) Warn(msg string, fields ...port.Field) {
	l.info = append(l.info, logRecord{msg: msg, fields: toMap(fields)})
}

func (l *recordingLogger) Error(msg string, fields ...port.Field) {
	l.errs = append(l.errs, logRecord{msg: msg, fields: toMap(fields)})
}

func toMap(fields []port.Field) map[string]any {
	result := make(map[string]any, len(fields))
	for _, field := range fields {
		result[field.Key] = field.Value
	}
	return result
}

func TestHandlePingRejectsInvalidPayload(t *testing.T) {
	worker := &Worker{}
	envelope := task.Envelope{Data: json.RawMessage(`{"message":`)}
	if err := worker.handlePing(envelope); err == nil {
		t.Fatal("handlePing() error = nil, want payload decode error")
	}
}

func TestHandleRejectsInvalidEnvelopeJSON(t *testing.T) {
	logger := &recordingLogger{}
	worker := &Worker{logger: logger, registry: task.NewRegistry()}

	asynqTask := asynq.NewTask(string(task.TypeSystemPing), []byte(`{"schema_version":`))
	if err := worker.handle(context.Background(), asynqTask); err == nil {
		t.Fatal("handle() error = nil, want envelope decode error")
	}
	if len(logger.errs) != 1 {
		t.Fatalf("logged %d error records, want 1", len(logger.errs))
	}
}

func TestHandleLogsBaselineFieldsOnSuccess(t *testing.T) {
	logger := &recordingLogger{}
	worker := &Worker{logger: logger, registry: task.NewRegistry()}

	data := json.RawMessage(`{"message":"hello"}`)
	envelope := task.NewEnvelope(task.DefaultProducerID, "correlation-1", "", data)
	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	if err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload)); err != nil {
		t.Fatalf("handle() error = %v, want nil", err)
	}
	if len(logger.errs) != 0 {
		t.Fatalf("logged %d error records, want 0", len(logger.errs))
	}
	if len(logger.info) != 1 || logger.info[0].msg != "task completed" {
		t.Fatalf("info logs = %+v, want one task completed record", logger.info)
	}

	fields := logger.info[0].fields
	for _, key := range []string{
		"task_id",
		"task_type",
		"queue",
		"producer_id",
		"correlation_id",
		"elapsed_ms",
	} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("log field %q missing from %+v", key, fields)
		}
	}
	if fields["task_type"] != string(task.TypeSystemPing) {
		t.Fatalf("task_type = %v, want %q", fields["task_type"], task.TypeSystemPing)
	}
	if fields["producer_id"] != task.DefaultProducerID {
		t.Fatalf("producer_id = %v, want %q", fields["producer_id"], task.DefaultProducerID)
	}
	if fields["correlation_id"] != "correlation-1" {
		t.Fatalf("correlation_id = %v, want correlation-1", fields["correlation_id"])
	}
}

func TestDispatchRejectsUnregisteredType(t *testing.T) {
	worker := &Worker{}

	if err := worker.dispatch(task.Definition{Type: task.Type("unknown:task")}, task.Envelope{}); err == nil {
		t.Fatal("dispatch() error = nil, want unregistered handler error")
	}
}
