package worker

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/hibiken/asynq"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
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

// fakeHistory 是任务历史端口的测试替身，记录每次写入并可按需返回错误。
type fakeHistory struct {
	mu      sync.Mutex
	records []port.TaskHistoryRecord
	err     error
}

func (h *fakeHistory) Record(_ context.Context, record port.TaskHistoryRecord) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, record)
	return h.err
}

func (h *fakeHistory) snapshot() []port.TaskHistoryRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]port.TaskHistoryRecord(nil), h.records...)
}

// countMessage 统计指定消息的日志条数。
func (l *recordingLogger) countMessage(msg string) int {
	count := 0
	for _, record := range l.info {
		if record.msg == msg {
			count++
		}
	}
	return count
}

// ---------- 永久/可恢复错误分类测试 ----------

func TestHandleRejectsInvalidEnvelopeJSONAsPermanent(t *testing.T) {
	// 信封 JSON 非法 → 永久失败 → asynq.SkipRetry。
	logger := &recordingLogger{}
	worker := &Worker{logger: logger, registry: task.NewRegistry()}

	asynqTask := asynq.NewTask(string(task.TypeSystemPing), []byte(`{"schema_version":`))
	if err := worker.handle(context.Background(), asynqTask); err != asynq.SkipRetry {
		t.Fatalf("handle() error = %v, want asynq.SkipRetry (permanent)", err)
	}
	if len(logger.errs) != 1 {
		t.Fatalf("logged %d error records, want 1", len(logger.errs))
	}
	if !strings.Contains(logger.errs[0].msg, "permanent") {
		t.Fatalf("log msg = %q, want 'permanent' marker", logger.errs[0].msg)
	}
	if got := worker.inFlight.Load(); got != 0 {
		t.Fatalf("inFlight = %d, want 0 after handle returned", got)
	}
}

func TestHandleRejectsUnregisteredTaskTypeAsPermanent(t *testing.T) {
	// 未注册 task_type → PermanentError → SkipRetry（防御兜底）。
	logger := &recordingLogger{}
	worker := &Worker{logger: logger, registry: task.NewRegistry()}

	envelope := task.NewEnvelope(task.DefaultProducerID, "corr", "", json.RawMessage(`{"message":"x"}`))
	payload, _ := json.Marshal(envelope)
	asynqTask := asynq.NewTask("unknown:task", payload)
	if err := worker.handle(context.Background(), asynqTask); err != asynq.SkipRetry {
		t.Fatalf("handle() error = %v, want asynq.SkipRetry (permanent)", err)
	}
}

func TestHandlePermanentErrorFromHandlerReturnsSkipRetry(t *testing.T) {
	// Handler 内部返回 PermanentError → Worker 翻译为 SkipRetry。
	logger := &recordingLogger{}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error {
		return task.NewPermanent(errors.New("business says no"))
	})
	worker := &Worker{logger: logger, registry: registry}

	data := json.RawMessage(`{"message":"hello"}`)
	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-1", "", data)
	payload, _ := json.Marshal(envelope)

	if err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload)); err != asynq.SkipRetry {
		t.Fatalf("handle() error = %v, want asynq.SkipRetry", err)
	}
	if len(logger.errs) != 1 {
		t.Fatalf("logged %d errors, want 1", len(logger.errs))
	}
	if !strings.Contains(logger.errs[0].msg, "permanent") {
		t.Fatalf("log msg = %q, want 'permanent' marker", logger.errs[0].msg)
	}
}

func TestHandleRecoverableErrorFromHandlerReturnsError(t *testing.T) {
	// Handler 返回普通 error → Worker 原样返回（Asynq 走指数退避重试）。
	logger := &recordingLogger{}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error {
		return errors.New("temporary resource issue")
	})
	worker := &Worker{logger: logger, registry: registry}

	data := json.RawMessage(`{"message":"hello"}`)
	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-1", "", data)
	payload, _ := json.Marshal(envelope)

	err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
	if err == nil {
		t.Fatal("handle() error = nil, want recoverable error")
	}
	if errors.Is(err, asynq.SkipRetry) {
		t.Fatal("handle() returned SkipRetry, want plain error for recoverable failure")
	}
}

// ---------- happy path 日志基线字段 ----------

func TestHandleLogsBaselineFieldsOnSuccess(t *testing.T) {
	logger := &recordingLogger{}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error { return nil })
	worker := &Worker{logger: logger, registry: registry}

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
	for _, key := range []string{"task_id", "task_type", "queue", "producer_id", "correlation_id", "elapsed_ms"} {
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

// ---------- Run 关闭三阶段日志 ----------

func TestRunLogsShutdownPhasesInOrder(t *testing.T) {
	logger := &recordingLogger{}
	server := newFakeServer()
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error { return nil })
	worker := &Worker{
		server:          server,
		logger:          logger,
		registry:        registry,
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
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error { return nil })
	worker := &Worker{
		server:          server,
		logger:          logger,
		registry:        registry,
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

// ---------- context.WithTimeout 安全网 ----------

func TestHandlePassesTimeoutContextToHandler(t *testing.T) {
	// Worker 应把 context.WithTimeout(ctx, definition.Timeout) 的结果传给 Handler，
	// 而不是原始 ctx；验证 Handler 收到的 ctx 携带了 deadline。
	logger := &recordingLogger{}
	registry := task.NewRegistry()
	var receivedHasDeadline bool
	var receivedTimeout time.Duration
	registry.RegisterHandler(task.TypeSystemPing, func(ctx context.Context, _ task.Envelope) error {
		deadline, ok := ctx.Deadline()
		receivedHasDeadline = ok
		if ok {
			receivedTimeout = time.Until(deadline)
		}
		return nil
	})
	worker := &Worker{logger: logger, registry: registry}

	data := json.RawMessage(`{"message":"hello"}`)
	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-1", "", data)
	payload, _ := json.Marshal(envelope)

	if err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload)); err != nil {
		t.Fatalf("handle() error = %v, want nil", err)
	}
	if !receivedHasDeadline {
		t.Fatal("handler ctx has no deadline, want context.WithTimeout safety net")
	}
	// definition.Timeout 是 30s，实际值可能略小于但不低于 29s（因为 time.Until 计算的是剩余时间）。
	if receivedTimeout <= 29*time.Second {
		t.Fatalf("handler ctx deadline = %v, want approximately 30s (definition.Timeout)", receivedTimeout)
	}
}

func TestHandleTimeoutErrorLogsDeadlineExceededField(t *testing.T) {
	// Handler 返回 context.DeadlineExceeded → Worker 日志应带 deadline_exceeded: true，
	// 且错误分类为可恢复（不 SkipRetry，走 Asynq 重试）。
	logger := &recordingLogger{}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(ctx context.Context, _ task.Envelope) error {
		// 直接返回 DeadlineExceeded 模拟超时场景
		return context.DeadlineExceeded
	})
	worker := &Worker{logger: logger, registry: registry}

	data := json.RawMessage(`{"message":"hello"}`)
	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-timeout", "", data)
	payload, _ := json.Marshal(envelope)

	err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
	if err == nil {
		t.Fatal("handle() error = nil, want DeadlineExceeded propagates")
	}
	if errors.Is(err, asynq.SkipRetry) {
		t.Fatal("handle() returned SkipRetry, timeout is recoverable — should not skip retry")
	}

	// 验证错误日志有 deadline_exceeded 字段。
	if len(logger.errs) != 1 {
		t.Fatalf("logged %d error records, want 1", len(logger.errs))
	}
	if got, ok := logger.errs[0].fields["deadline_exceeded"]; !ok {
		t.Fatalf("log missing deadline_exceeded field; fields = %+v", logger.errs[0].fields)
	} else if got != true {
		t.Fatalf("deadline_exceeded = %v, want true", got)
	}
	if !strings.Contains(logger.errs[0].msg, "task failed") || strings.Contains(logger.errs[0].msg, "permanent") {
		t.Fatalf("log msg = %q, want non-permanent failure", logger.errs[0].msg)
	}
}

func TestHandleRecoverableErrorDoesNotLogDeadlineExceeded(t *testing.T) {
	// Handler 返回普通 error → Worker 日志不应带 deadline_exceeded 字段。
	logger := &recordingLogger{}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error {
		return errors.New("downstream service unavailable")
	})
	worker := &Worker{logger: logger, registry: registry}

	data := json.RawMessage(`{"message":"hello"}`)
	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-plain", "", data)
	payload, _ := json.Marshal(envelope)

	_ = worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
	if len(logger.errs) != 1 {
		t.Fatalf("logged %d error records, want 1", len(logger.errs))
	}
	if _, ok := logger.errs[0].fields["deadline_exceeded"]; ok {
		t.Fatalf("log unexpectedly has deadline_exceeded field for non-timeout error; fields = %+v", logger.errs[0].fields)
	}
}

// ---------- retry 耗尽 WARN 日志 ----------

func TestHandlePermanentErrorDoesNotLogRetryWarn(t *testing.T) {
	// Handler 返回 PermanentError → SkipRetry 直达 dead → 没有重试过程，
	// 不应输出 "task exhausting retries" WARN（WARN 只在可恢复错误即将耗尽时触发）。
	logger := &recordingLogger{}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error {
		return task.NewPermanent(errors.New("business rule violation"))
	})
	worker := &Worker{logger: logger, registry: registry}

	data := json.RawMessage(`{"message":"hello"}`)
	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-perm-warn", "", data)
	payload, _ := json.Marshal(envelope)

	err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
	if err != asynq.SkipRetry {
		t.Fatalf("handle() error = %v, want asynq.SkipRetry", err)
	}

	// recordingLogger 的 Warn 存在 info 字段里；检查没有 WARN 消息。
	for _, record := range logger.info {
		if record.msg == "task exhausting retries" {
			t.Fatalf("unexpected WARN for permanent error; record = %+v", record)
		}
	}
}

func TestHandleFirstRecoverableErrorDoesNotLogRetryWarn(t *testing.T) {
	// Handler 返回普通可恢复错误，但 retry_count=0（首次执行失败），
	// MaxRetry=5 → WARN 条件 retry_count >= 4 不满足 → 不输出 WARN。
	logger := &recordingLogger{}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error {
		return errors.New("temporary glitch")
	})
	worker := &Worker{logger: logger, registry: registry}

	data := json.RawMessage(`{"message":"hello"}`)
	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-recoverable-warn", "", data)
	payload, _ := json.Marshal(envelope)

	err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
	if err == nil || errors.Is(err, asynq.SkipRetry) {
		t.Fatalf("handle() error = %v, want recoverable error", err)
	}

	// recordingLogger 的 Warn 存在 info 字段里；检查没有 WARN 消息。
	for _, record := range logger.info {
		if record.msg == "task exhausting retries" {
			t.Fatalf("unexpected WARN on first recoverable failure; record = %+v", record)
		}
	}
}

func TestHandleExhaustingRetriesLogsWarn(t *testing.T) {
	// 用 MaxRetry=1 的临时 Registry，WARN 条件是 retry_count >= 0；
	// 手动模拟 retry_count=0 即将耗尽的场景（MaxRetry=1 时 retry_count=0 就是最后一次重试）。
	// 由于 asynq.GetRetryCount 是从内部 metadata 读取，单元测试里无法直接设置，
	// 本测试通过临时修改 definition.MaxRetry 为 1 来让条件更宽松。
	// 注意：context.Background() 下 GetRetryCount 返回 0，WARN 条件 0 >= 1-1=0 成立。
	logger := &recordingLogger{}
	registry := task.NewRegistry()
	// 覆盖 MaxRetry 为 1，这样 retry_count=0 >= 0 就触发 WARN
	registry.RegisterType(task.Definition{
		Type:            task.TypeSystemPing,
		DefaultQueue:    task.QueueDefault,
		Timeout:         30 * time.Second,
		MaxRetry:        1, // 最后一次重试就是 retry_count=0（只执行 2 次：首次 + 1 次 retry）
		AllowedQueues:   []string{task.QueueDefault},
		ValidatePayload: func(_ json.RawMessage) error { return nil },
		Handler: func(_ context.Context, _ task.Envelope) error {
			return errors.New("service down")
		},
	})
	worker := &Worker{logger: logger, registry: registry}

	data := json.RawMessage(`{"message":"hello"}`)
	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-warn-hit", "", data)
	payload, _ := json.Marshal(envelope)

	err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
	if err == nil || errors.Is(err, asynq.SkipRetry) {
		t.Fatalf("handle() error = %v, want recoverable error", err)
	}

	// 断言 WARN 日志存在且字段正确。
	var foundWarn bool
	for _, record := range logger.info {
		if record.msg == "task exhausting retries" {
			foundWarn = true
			if got, ok := record.fields["retry_count"]; !ok || got != 0 {
				t.Fatalf("WARN retry_count = %v (ok=%v), want 0; fields = %+v", got, ok, record.fields)
			}
			if got, ok := record.fields["max_retry"]; !ok || got != 1 {
				t.Fatalf("WARN max_retry = %v (ok=%v), want 1; fields = %+v", got, ok, record.fields)
			}
			if _, ok := record.fields["task_id"]; !ok {
				t.Fatalf("WARN missing task_id; fields = %+v", record.fields)
			}
			if _, ok := record.fields["task_type"]; !ok {
				t.Fatalf("WARN missing task_type; fields = %+v", record.fields)
			}
			break
		}
	}
	if !foundWarn {
		t.Fatal("expected WARN 'task exhausting retries' was not logged")
	}
}

// ---------- 成功终态历史写入 ----------

// discardAsynqLogger 丢弃 Asynq 内部日志，供 New 的构造测试使用。
type discardAsynqLogger struct{}

func (discardAsynqLogger) Debug(...interface{}) {}
func (discardAsynqLogger) Info(...interface{})  {}
func (discardAsynqLogger) Warn(...interface{})  {}
func (discardAsynqLogger) Error(...interface{}) {}
func (discardAsynqLogger) Fatal(...interface{}) {}

// TestNewUsesConfiguredHistoryTimeout 验证历史写入超时取 mysql.write_timeout，未配置时回落到 2s。
func TestNewUsesConfiguredHistoryTimeout(t *testing.T) {
	tests := []struct {
		name       string
		configured time.Duration
		want       time.Duration
	}{
		{name: "使用配置值", configured: 5 * time.Second, want: 5 * time.Second},
		{name: "未配置时回落 2s", configured: 0, want: defaultHistoryTimeout},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			cfg := config.Config{MySQL: config.MySQLConfig{WriteTimeout: testCase.configured}}
			worker := New(cfg, &recordingLogger{}, discardAsynqLogger{}, task.NewRegistry(), nil)
			if worker.historyTimeout != testCase.want {
				t.Fatalf("historyTimeout = %v, want %v", worker.historyTimeout, testCase.want)
			}
		})
	}
}

// TestHandleWritesSuccessHistory 验证成功任务会把终态记录写入历史端口。
func TestHandleWritesSuccessHistory(t *testing.T) {
	logger := &recordingLogger{}
	history := &fakeHistory{}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error { return nil })
	worker := &Worker{logger: logger, registry: registry, history: history, historyTimeout: time.Second}

	data := json.RawMessage(`{"message":"hello"}`)
	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-history", "", data)
	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	if err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload)); err != nil {
		t.Fatalf("handle() error = %v, want nil", err)
	}

	records := history.snapshot()
	if len(records) != 1 {
		t.Fatalf("history records = %d, want 1", len(records))
	}
	record := records[0]
	if record.Status != port.TaskHistoryStatusSucceeded {
		t.Fatalf("Status = %q, want %q", record.Status, port.TaskHistoryStatusSucceeded)
	}
	if record.TaskType != string(task.TypeSystemPing) {
		t.Fatalf("TaskType = %q, want %q", record.TaskType, task.TypeSystemPing)
	}
	if record.ProducerID != task.DefaultProducerID || record.CorrelationID != "corr-history" {
		t.Fatalf("ProducerID/CorrelationID = %q/%q, want %q/corr-history",
			record.ProducerID, record.CorrelationID, task.DefaultProducerID)
	}
	if string(record.Data) != string(data) {
		t.Fatalf("Data = %s, want %s", record.Data, data)
	}
	if record.DataTruncated {
		t.Fatal("DataTruncated = true, want false for small payload")
	}
	if record.StartedAt.IsZero() || record.CompletedAt.Before(record.StartedAt) {
		t.Fatalf("times = %v/%v, want started before completed", record.StartedAt, record.CompletedAt)
	}
	if record.RetryCount != 0 {
		t.Fatalf("RetryCount = %d, want 0", record.RetryCount)
	}
	if record.ErrorMessage != "" {
		t.Fatalf("ErrorMessage = %q, want empty for succeeded record", record.ErrorMessage)
	}
}

// TestHandleHistoryErrorDoesNotFailTask 验证历史写入失败只输出 WARN，不改变任务成功结果。
func TestHandleHistoryErrorDoesNotFailTask(t *testing.T) {
	logger := &recordingLogger{}
	history := &fakeHistory{err: errors.New("mysql unavailable")}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error { return nil })
	worker := &Worker{logger: logger, registry: registry, history: history, historyTimeout: time.Second}

	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-history-error", "", json.RawMessage(`{"message":"hello"}`))
	payload, _ := json.Marshal(envelope)

	if err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload)); err != nil {
		t.Fatalf("handle() error = %v, want nil even when history write fails", err)
	}
	if len(history.snapshot()) != 1 {
		t.Fatalf("history records = %d, want 1 attempted write", len(history.snapshot()))
	}
	if logger.countMessage("task history write failed") != 1 {
		t.Fatalf("logged %d history WARN records, want 1", logger.countMessage("task history write failed"))
	}
	for _, record := range logger.info {
		if record.msg != "task history write failed" {
			continue
		}
		for _, key := range []string{"task_id", "task_type", "queue", "error"} {
			if _, ok := record.fields[key]; !ok {
				t.Fatalf("history WARN missing %q field: %+v", key, record.fields)
			}
		}
	}
}

// TestHandleMarksOversizedDataAsTruncated 验证 data 超过 64KB 时记录被标记为截断。
func TestHandleMarksOversizedDataAsTruncated(t *testing.T) {
	logger := &recordingLogger{}
	history := &fakeHistory{}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error { return nil })
	worker := &Worker{logger: logger, registry: registry, history: history, historyTimeout: time.Second}

	// 构造合法 JSON：{"message":"xxx..."}，总长度 = 14 + n。
	data := json.RawMessage(`{"message":"` + strings.Repeat("x", 65523) + `"}`)
	if len(data) != port.TaskHistoryMaxDataBytes+1 {
		t.Fatalf("test payload length = %d, want %d", len(data), port.TaskHistoryMaxDataBytes+1)
	}
	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-oversized", "", data)
	payload, _ := json.Marshal(envelope)

	if err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload)); err != nil {
		t.Fatalf("handle() error = %v, want nil", err)
	}

	records := history.snapshot()
	if len(records) != 1 {
		t.Fatalf("history records = %d, want 1", len(records))
	}
	if !records[0].DataTruncated {
		t.Fatal("DataTruncated = false, want true for payload over 64KB")
	}
	if len(records[0].Data) != port.TaskHistoryMaxDataBytes+1 {
		t.Fatalf("Data length = %d, want raw payload passed through to adapter", len(records[0].Data))
	}
}

// TestHandleWithoutHistoryDoesNotPanic 验证未配置 MySQL（history 为 nil）时成功路径不额外写历史。
func TestHandleWithoutHistoryDoesNotPanic(t *testing.T) {
	logger := &recordingLogger{}
	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error { return nil })
	worker := &Worker{logger: logger, registry: registry, history: nil, historyTimeout: time.Second}

	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-no-history", "", json.RawMessage(`{"message":"hello"}`))
	payload, _ := json.Marshal(envelope)

	if err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload)); err != nil {
		t.Fatalf("handle() error = %v, want nil", err)
	}
	if logger.countMessage("task completed") != 1 {
		t.Fatalf("task completed logs = %d, want 1", logger.countMessage("task completed"))
	}
	if logger.countMessage("task history write failed") != 0 {
		t.Fatal("unexpected history WARN when history port is nil")
	}
}

// ---------- 最终失败终态历史写入 ----------

// permanentFailureCase 描述一条永久失败路径及其期望的历史错误摘要。
type permanentFailureCase struct {
	name          string
	setup         func() *task.Registry
	taskType      string
	payload       []byte
	wantMessage   string
	wantEnveloped bool // 信封是否可用（决定 producer/correlation 是否有值）
}

// TestHandlePermanentPathsWriteSingleFailedRecord 覆盖五类永久失败路径：
// 未注册类型、信封 JSON 非法、信封校验失败、Handler 未注入、Handler 返回 PermanentError。
// 每条路径都必须 SkipRetry 并只写一条 status=failed 且 error_message 非空的记录。
func TestHandlePermanentPathsWriteSingleFailedRecord(t *testing.T) {
	validPayload := func() []byte {
		envelope := task.NewEnvelope(task.DefaultProducerID, "corr-permanent", "", json.RawMessage(`{"message":"x"}`))
		payload, err := json.Marshal(envelope)
		if err != nil {
			t.Fatalf("marshal envelope: %v", err)
		}
		return payload
	}

	cases := []permanentFailureCase{
		{
			name:        "未注册类型",
			setup:       task.NewRegistry,
			taskType:    "unknown:task",
			payload:     validPayload(),
			wantMessage: "not registered",
		},
		{
			name:        "信封 JSON 非法",
			setup:       task.NewRegistry,
			taskType:    string(task.TypeSystemPing),
			payload:     []byte(`{"schema_version":`),
			wantMessage: "decode task envelope",
		},
		{
			name:     "信封校验失败",
			setup:    task.NewRegistry,
			taskType: string(task.TypeSystemPing),
			payload: func() []byte {
				envelope := task.NewEnvelope(task.DefaultProducerID, "corr-invalid-schema", "", json.RawMessage(`{"message":"x"}`))
				envelope.SchemaVersion = 99
				payload, _ := json.Marshal(envelope)
				return payload
			}(),
			wantMessage:   "validate task envelope",
			wantEnveloped: true,
		},
		{
			name:          "Handler 未注入",
			setup:         task.NewRegistry,
			taskType:      string(task.TypeSystemPing),
			payload:       validPayload(),
			wantMessage:   "no registered handler",
			wantEnveloped: true,
		},
		{
			name: "Handler 返回 PermanentError",
			setup: func() *task.Registry {
				registry := task.NewRegistry()
				registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error {
					return task.NewPermanent(errors.New("business rule violation"))
				})
				return registry
			},
			taskType:      string(task.TypeSystemPing),
			payload:       validPayload(),
			wantMessage:   "business rule violation",
			wantEnveloped: true,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			logger := &recordingLogger{}
			history := &fakeHistory{}
			worker := &Worker{
				logger:         logger,
				registry:       testCase.setup(),
				history:        history,
				historyTimeout: time.Second,
			}

			err := worker.handle(context.Background(), asynq.NewTask(testCase.taskType, testCase.payload))
			if err != asynq.SkipRetry {
				t.Fatalf("handle() error = %v, want asynq.SkipRetry", err)
			}

			records := history.snapshot()
			if len(records) != 1 {
				t.Fatalf("history records = %d, want exactly 1 failed record", len(records))
			}
			record := records[0]
			if record.Status != port.TaskHistoryStatusFailed {
				t.Fatalf("Status = %q, want %q", record.Status, port.TaskHistoryStatusFailed)
			}
			if record.ErrorMessage == "" {
				t.Fatal("ErrorMessage is empty, want failure reason")
			}
			if !strings.Contains(record.ErrorMessage, testCase.wantMessage) {
				t.Fatalf("ErrorMessage = %q, want contains %q", record.ErrorMessage, testCase.wantMessage)
			}
			if record.TaskType != testCase.taskType {
				t.Fatalf("TaskType = %q, want %q", record.TaskType, testCase.taskType)
			}
			if testCase.wantEnveloped {
				if record.ProducerID != task.DefaultProducerID {
					t.Fatalf("ProducerID = %q, want %q", record.ProducerID, task.DefaultProducerID)
				}
				if record.CorrelationID == "" {
					t.Fatal("CorrelationID is empty, want envelope correlation id")
				}
			} else if record.ProducerID != "" || record.CorrelationID != "" {
				t.Fatalf("ProducerID/CorrelationID = %q/%q, want empty when envelope unavailable",
					record.ProducerID, record.CorrelationID)
			}
			if record.StartedAt.IsZero() || record.CompletedAt.Before(record.StartedAt) {
				t.Fatalf("times = %v/%v, want started before completed", record.StartedAt, record.CompletedAt)
			}
		})
	}
}

// newRegistryWithRetry 构造 MaxRetry 可控的 system:ping 定义，便于覆盖重试中间态与最终态。
func newRegistryWithRetry(maxRetry int, handler task.TaskHandler) *task.Registry {
	registry := task.NewRegistry()
	registry.RegisterType(task.Definition{
		Type:            task.TypeSystemPing,
		DefaultQueue:    task.QueueDefault,
		Timeout:         30 * time.Second,
		MaxRetry:        maxRetry,
		AllowedQueues:   []string{task.QueueDefault},
		ValidatePayload: func(_ json.RawMessage) error { return nil },
		Handler:         handler,
	})
	return registry
}

// TestHandleRecoverableErrorBeforeFinalAttemptSkipsHistory 验证中间重试不写历史。
func TestHandleRecoverableErrorBeforeFinalAttemptSkipsHistory(t *testing.T) {
	logger := &recordingLogger{}
	history := &fakeHistory{}
	worker := &Worker{
		logger: logger,
		registry: newRegistryWithRetry(2, func(_ context.Context, _ task.Envelope) error {
			return errors.New("temporary glitch")
		}),
		history:        history,
		historyTimeout: time.Second,
	}

	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-mid-retry", "", json.RawMessage(`{"message":"x"}`))
	payload, _ := json.Marshal(envelope)

	err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
	if err == nil || errors.Is(err, asynq.SkipRetry) {
		t.Fatalf("handle() error = %v, want recoverable error", err)
	}
	if records := history.snapshot(); len(records) != 0 {
		t.Fatalf("history records = %d, want 0 for non-final attempt", len(records))
	}
}

// TestHandleRecoverableErrorOnFinalAttemptWritesFailedHistory 验证重试耗尽时写一条 failed。
// 单测无法注入 Asynq 的重试计数，因此用 MaxRetry=0（首次失败即最终失败）覆盖判定分支。
func TestHandleRecoverableErrorOnFinalAttemptWritesFailedHistory(t *testing.T) {
	logger := &recordingLogger{}
	history := &fakeHistory{}
	worker := &Worker{
		logger: logger,
		registry: newRegistryWithRetry(0, func(_ context.Context, _ task.Envelope) error {
			return errors.New("service unavailable")
		}),
		history:        history,
		historyTimeout: time.Second,
	}

	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-final-retry", "", json.RawMessage(`{"message":"x"}`))
	payload, _ := json.Marshal(envelope)

	err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
	if err == nil || errors.Is(err, asynq.SkipRetry) {
		t.Fatalf("handle() error = %v, want recoverable error", err)
	}

	records := history.snapshot()
	if len(records) != 1 {
		t.Fatalf("history records = %d, want 1 failed record", len(records))
	}
	record := records[0]
	if record.Status != port.TaskHistoryStatusFailed {
		t.Fatalf("Status = %q, want %q", record.Status, port.TaskHistoryStatusFailed)
	}
	if !strings.Contains(record.ErrorMessage, "service unavailable") {
		t.Fatalf("ErrorMessage = %q, want contains service unavailable", record.ErrorMessage)
	}
	if record.RetryCount != 0 {
		t.Fatalf("RetryCount = %d, want 0", record.RetryCount)
	}
	if record.ProducerID != task.DefaultProducerID || record.CorrelationID != "corr-final-retry" {
		t.Fatalf("ProducerID/CorrelationID = %q/%q, want %q/corr-final-retry",
			record.ProducerID, record.CorrelationID, task.DefaultProducerID)
	}
}

// TestHandleTimeoutOnFinalAttemptWritesFailedHistory 验证超时耗尽时写 failed 且错误摘要含超时原因。
func TestHandleTimeoutOnFinalAttemptWritesFailedHistory(t *testing.T) {
	logger := &recordingLogger{}
	history := &fakeHistory{}
	worker := &Worker{
		logger: logger,
		registry: newRegistryWithRetry(0, func(_ context.Context, _ task.Envelope) error {
			return context.DeadlineExceeded
		}),
		history:        history,
		historyTimeout: time.Second,
	}

	envelope := task.NewEnvelope(task.DefaultProducerID, "corr-timeout-final", "", json.RawMessage(`{"message":"x"}`))
	payload, _ := json.Marshal(envelope)

	err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
	if err == nil || errors.Is(err, asynq.SkipRetry) {
		t.Fatalf("handle() error = %v, want recoverable DeadlineExceeded", err)
	}

	records := history.snapshot()
	if len(records) != 1 {
		t.Fatalf("history records = %d, want 1 failed record", len(records))
	}
	record := records[0]
	if record.Status != port.TaskHistoryStatusFailed {
		t.Fatalf("Status = %q, want %q", record.Status, port.TaskHistoryStatusFailed)
	}
	if !strings.Contains(record.ErrorMessage, "deadline exceeded") {
		t.Fatalf("ErrorMessage = %q, want contains deadline exceeded", record.ErrorMessage)
	}
}

// TestHandleHistoryWriteFailureDoesNotChangeFailureResult 验证 failed 写入失败只 WARN，返回值语义不变。
func TestHandleHistoryWriteFailureDoesNotChangeFailureResult(t *testing.T) {
	t.Run("永久错误仍返回 SkipRetry", func(t *testing.T) {
		logger := &recordingLogger{}
		history := &fakeHistory{err: errors.New("mysql unavailable")}
		worker := &Worker{
			logger:         logger,
			registry:       task.NewRegistry(),
			history:        history,
			historyTimeout: time.Second,
		}

		envelope := task.NewEnvelope(task.DefaultProducerID, "corr-history-fail", "", json.RawMessage(`{"message":"x"}`))
		payload, _ := json.Marshal(envelope)

		if err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload)); err != asynq.SkipRetry {
			t.Fatalf("handle() error = %v, want asynq.SkipRetry", err)
		}
		if logger.countMessage("task history write failed") != 1 {
			t.Fatalf("history WARN = %d, want 1", logger.countMessage("task history write failed"))
		}
	})

	t.Run("可恢复错误仍返回原错误", func(t *testing.T) {
		logger := &recordingLogger{}
		history := &fakeHistory{err: errors.New("mysql unavailable")}
		workerErr := errors.New("downstream service unavailable")
		worker := &Worker{
			logger: logger,
			registry: newRegistryWithRetry(0, func(_ context.Context, _ task.Envelope) error {
				return workerErr
			}),
			history:        history,
			historyTimeout: time.Second,
		}

		envelope := task.NewEnvelope(task.DefaultProducerID, "corr-history-fail-final", "", json.RawMessage(`{"message":"x"}`))
		payload, _ := json.Marshal(envelope)

		err := worker.handle(context.Background(), asynq.NewTask(string(task.TypeSystemPing), payload))
		if !errors.Is(err, workerErr) {
			t.Fatalf("handle() error = %v, want original %v", err, workerErr)
		}
		if logger.countMessage("task history write failed") != 1 {
			t.Fatalf("history WARN = %d, want 1", logger.countMessage("task history write failed"))
		}
	})
}

// ---------- 失败原因脱敏与截断 ----------

// TestSanitizeErrorMessageRedactsSensitiveValues 覆盖常见敏感键值形式的脱敏。
func TestSanitizeErrorMessageRedactsSensitiveValues(t *testing.T) {
	tests := []struct {
		name     string
		message  string
		mustMask []string
	}{
		{
			name:     "查询串形式的密码与 token",
			message:  "request failed: password=hunter2&token=abc123&page=1",
			mustMask: []string{"hunter2", "abc123"},
		},
		{
			name:     "JSON 形式的 secret 与 api_key",
			message:  `upstream response {"secret":"s3cr3t","api_key":"key-123"}`,
			mustMask: []string{"s3cr3t", "key-123"},
		},
		{
			name:     "Authorization Bearer 与 Cookie",
			message:  "Authorization: Bearer header-token-456\nCookie: session=cookie-789",
			mustMask: []string{"header-token-456", "cookie-789"},
		},
		{
			name:     "passwd 形式",
			message:  "connect failed passwd=legacy-pass",
			mustMask: []string{"legacy-pass"},
		},
		{
			name:     "复合键名 access_token 与 client_secret",
			message:  "oauth failed access_token=at-123 client_secret=cs-456",
			mustMask: []string{"at-123", "cs-456"},
		},
		{
			name:     "X-API-Key 请求头",
			message:  "X-API-Key: xkey-789",
			mustMask: []string{"xkey-789"},
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			sanitized := sanitizeErrorMessage(errors.New(testCase.message))
			for _, secret := range testCase.mustMask {
				if strings.Contains(sanitized, secret) {
					t.Fatalf("sanitized message still contains %q: %q", secret, sanitized)
				}
			}
			if !strings.Contains(sanitized, "***") {
				t.Fatalf("sanitized message = %q, want *** marker", sanitized)
			}
		})
	}
}

// TestSanitizeErrorMessageKeepsNonSensitiveText 验证普通错误文本不被误伤。
func TestSanitizeErrorMessageKeepsNonSensitiveText(t *testing.T) {
	if got := sanitizeErrorMessage(nil); got != "" {
		t.Fatalf("sanitizeErrorMessage(nil) = %q, want empty", got)
	}

	const message = "smtp dial tcp 10.0.0.1:465: connection refused"
	if got := sanitizeErrorMessage(errors.New(message)); got != message {
		t.Fatalf("sanitizeErrorMessage() = %q, want %q", got, message)
	}
}

// TestSanitizeErrorMessageTruncatesToLimit 验证超长错误截断到 1024 字节且 UTF-8 有效。
func TestSanitizeErrorMessageTruncatesToLimit(t *testing.T) {
	t.Run("ASCII 超长", func(t *testing.T) {
		message := strings.Repeat("x", 5000)
		got := sanitizeErrorMessage(errors.New(message))
		if len(got) != port.TaskHistoryMaxErrorMessageBytes {
			t.Fatalf("len = %d, want %d", len(got), port.TaskHistoryMaxErrorMessageBytes)
		}
		if !utf8.ValidString(got) {
			t.Fatal("truncated message is not valid UTF-8")
		}
	})

	t.Run("多字节字符截断", func(t *testing.T) {
		message := strings.Repeat("中文错误", 1000)
		got := sanitizeErrorMessage(errors.New(message))
		if len(got) > port.TaskHistoryMaxErrorMessageBytes {
			t.Fatalf("len = %d, want <= %d", len(got), port.TaskHistoryMaxErrorMessageBytes)
		}
		if !utf8.ValidString(got) {
			t.Fatal("truncated message is not valid UTF-8")
		}
	})
}
