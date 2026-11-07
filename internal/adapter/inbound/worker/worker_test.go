package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hibiken/asynq"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/domain/task"
)

// fakeServer 是 Asynq Server 生命周期的测试替身，只记录启动与关闭调用。
type fakeServer struct {
	startErr   error
	started    chan struct{}
	shutdownCh chan struct{}
}

func newFakeServer() *fakeServer {
	return &fakeServer{
		started:    make(chan struct{}),
		shutdownCh: make(chan struct{}),
	}
}

func (s *fakeServer) Start(asynq.Handler) error {
	if s.startErr != nil {
		return s.startErr
	}
	close(s.started)
	return nil
}

func (s *fakeServer) Shutdown() {
	close(s.shutdownCh)
}

// nopLogger 丢弃所有日志，供并发测试使用，避免测试替身成为数据竞争点。
type nopLogger struct{}

func (nopLogger) Debug(string, ...port.Field) {}
func (nopLogger) Info(string, ...port.Field)  {}
func (nopLogger) Warn(string, ...port.Field)  {}
func (nopLogger) Error(string, ...port.Field) {}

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
	if got := worker.inFlight.Load(); got != 0 {
		t.Fatalf("inFlight = %d, want 0 after handle returned", got)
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

func TestRunLogsShutdownPhasesInOrder(t *testing.T) {
	logger := &recordingLogger{}
	server := newFakeServer()
	worker := &Worker{
		server:          server,
		logger:          logger,
		registry:        task.NewRegistry(),
		shutdownTimeout: 30 * time.Second,
	}
	// 模拟收到信号时仍有 1 个在途任务。
	worker.inFlight.Add(1)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()

	select {
	case <-server.started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start in time")
	}
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	select {
	case <-server.shutdownCh:
	default:
		t.Fatal("Shutdown() was not called")
	}

	wantMessages := []string{
		"worker started",
		"worker shutting down: stop accepting new tasks",
		"worker waiting for in-flight tasks",
		"worker stopped",
		"worker stopped with tasks still running",
	}
	if len(logger.info) != len(wantMessages) {
		t.Fatalf("logged %d records, want %d: %+v", len(logger.info), len(wantMessages), logger.info)
	}
	for index, want := range wantMessages {
		if got := logger.info[index].msg; got != want {
			t.Fatalf("log[%d] = %q, want %q", index, got, want)
		}
	}
	if got := logger.info[2].fields["in_flight"]; got != int64(1) {
		t.Fatalf("in_flight = %v, want 1", got)
	}
	if got := logger.info[4].fields["remaining"]; got != int64(1) {
		t.Fatalf("remaining = %v, want 1", got)
	}
}

func TestRunWithoutInFlightTasksStopsCleanly(t *testing.T) {
	logger := &recordingLogger{}
	server := newFakeServer()
	worker := &Worker{
		server:          server,
		logger:          logger,
		registry:        task.NewRegistry(),
		shutdownTimeout: 30 * time.Second,
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()

	select {
	case <-server.started:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not start in time")
	}
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}
	if len(logger.info) != 4 {
		t.Fatalf("logged %d records, want 4: %+v", len(logger.info), logger.info)
	}
	if got := logger.info[2].fields["in_flight"]; got != int64(0) {
		t.Fatalf("in_flight = %v, want 0", got)
	}
}

func TestRunReturnsStartErrorWithoutShutdownLogs(t *testing.T) {
	logger := &recordingLogger{}
	server := newFakeServer()
	startErr := errors.New("redis unavailable")
	server.startErr = startErr
	worker := &Worker{server: server, logger: logger, registry: task.NewRegistry()}

	err := worker.Run(context.Background())
	if err == nil {
		t.Fatal("Run() error = nil, want start error")
	}
	if !errors.Is(err, startErr) {
		t.Fatalf("Run() error = %v, want wrapped start error", err)
	}
	if !strings.Contains(err.Error(), "start asynq server") {
		t.Fatalf("Run() error = %q, want operation context", err)
	}
	if len(logger.info) != 0 {
		t.Fatalf("logged %d records after start failure, want 0", len(logger.info))
	}
}

func TestHandleInFlightCounterIsConcurrencySafe(t *testing.T) {
	worker := &Worker{logger: nopLogger{}, registry: task.NewRegistry()}
	payload := []byte(`{"schema_version":`)

	var waitGroup sync.WaitGroup
	for i := 0; i < 32; i++ {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			_ = worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
		}()
	}
	waitGroup.Wait()

	if got := worker.inFlight.Load(); got != 0 {
		t.Fatalf("inFlight = %d, want 0 after all handlers returned", got)
	}
}
