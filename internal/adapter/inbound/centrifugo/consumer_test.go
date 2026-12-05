package centrifugo

import (
	"context"
	"sync"
	"testing"

	"github.com/centrifugal/centrifuge-go"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/application/usecase"
	"dms-server-queue/internal/config"
	"dms-server-queue/internal/domain/task"
)

// nopLogger 是日志端口的空实现，用于不需要断言日志的测试。
type nopLogger struct{}

func (nopLogger) Debug(string, ...port.Field) {}
func (nopLogger) Info(string, ...port.Field)  {}
func (nopLogger) Warn(string, ...port.Field)  {}
func (nopLogger) Error(string, ...port.Field) {}

// logEntry 记录一次日志调用，便于断言。
type logEntry struct {
	level  string
	msg    string
	fields map[string]any
}

// recordingLogger 按调用顺序记录全部日志，用于断言告警是否输出。
type recordingLogger struct {
	mu      sync.Mutex
	entries []logEntry
}

func (l *recordingLogger) add(level, msg string, fields []port.Field) {
	l.mu.Lock()
	defer l.mu.Unlock()
	m := make(map[string]any, len(fields))
	for _, f := range fields {
		m[f.Key] = f.Value
	}
	l.entries = append(l.entries, logEntry{level: level, msg: msg, fields: m})
}

func (l *recordingLogger) Debug(msg string, fields ...port.Field) { l.add("debug", msg, fields) }
func (l *recordingLogger) Info(msg string, fields ...port.Field)  { l.add("info", msg, fields) }
func (l *recordingLogger) Warn(msg string, fields ...port.Field)  { l.add("warn", msg, fields) }
func (l *recordingLogger) Error(msg string, fields ...port.Field) { l.add("error", msg, fields) }

func (l *recordingLogger) hasMsg(level, msgSubstr string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, e := range l.entries {
		if e.level == level && contains(e.msg, msgSubstr) {
			return true
		}
	}
	return false
}

func contains(s, substr string) bool {
	if len(substr) == 0 {
		return true
	}
	for i := 0; i+len(substr) <= len(s); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

// fakeHandler 记录收到的原始消息，用于验证按 channel 分发。
type fakeHandler struct {
	mu    sync.Mutex
	calls [][]byte
	err   error
}

func (f *fakeHandler) Handle(_ context.Context, channel string, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, data)
	return f.err
}

func (f *fakeHandler) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// =============================================================================
// dispatch 分发测试
// =============================================================================

func TestDispatchRoutesToRegisteredHandler(t *testing.T) {
	c := NewConsumer(config.CentrifugoConfig{Enabled: true, Channels: []string{"$device:events"}}, nopLogger{})
	h := &fakeHandler{}
	c.RegisterHandler("$device:events", h)

	c.dispatch(context.Background(), "$device:events", []byte(`{"hello":"world"}`))

	if got := h.callCount(); got != 1 {
		t.Fatalf("registered handler call count = %d, want 1", got)
	}
	if string(h.calls[0]) != `{"hello":"world"}` {
		t.Errorf("handler data = %q, want original payload", h.calls[0])
	}
}

func TestDispatchUnknownChannelIsDropped(t *testing.T) {
	c := NewConsumer(config.CentrifugoConfig{Enabled: true, Channels: []string{"$device:events"}}, nopLogger{})
	h := &fakeHandler{}
	c.RegisterHandler("$device:events", h)

	// 未注册 Handler 的频道：不 panic、不调用任何 handler。
	c.dispatch(context.Background(), "$device:unregistered", []byte(`{}`))

	if got := h.callCount(); got != 0 {
		t.Fatalf("handler should not be called for unregistered channel, got %d", got)
	}
}

func TestDispatchUnknownChannelLogsWarn(t *testing.T) {
	log := &recordingLogger{}
	c := NewConsumer(config.CentrifugoConfig{Enabled: true, Channels: []string{"$device:events"}}, log)

	c.dispatch(context.Background(), "$device:ghost", []byte(`{}`))

	if !log.hasMsg("warn", "no handler") {
		t.Errorf("expected warn log for unregistered channel, entries=%+v", log.entries)
	}
}

// =============================================================================
// 三态状态机测试（Connecting / Connected / Ready）
// =============================================================================

func TestReadyStateMachine(t *testing.T) {
	c := NewConsumer(config.CentrifugoConfig{Enabled: true, Channels: []string{"a", "b"}}, nopLogger{})

	if c.Ready() {
		t.Fatal("initial state should not be ready")
	}

	// Connected 但尚未订阅 → 未 Ready
	c.onConnected(centrifuge.ConnectedEvent{ClientID: "c1"})
	if c.Ready() {
		t.Fatal("should not be ready right after connect")
	}

	// 订阅 a（仍缺 b）→ 未 Ready
	c.onSubscribed(centrifuge.ServerSubscribedEvent{Channel: "a"})
	if c.Ready() {
		t.Fatal("should not be ready with only one of two channels subscribed")
	}

	// 订阅 b → Ready
	c.onSubscribed(centrifuge.ServerSubscribedEvent{Channel: "b"})
	if !c.Ready() {
		t.Fatal("should be ready when all expected channels subscribed")
	}

	// 取消订阅 → 退出 Ready
	c.onUnsubscribed(centrifuge.ServerUnsubscribedEvent{Channel: "a"})
	if c.Ready() {
		t.Fatal("should not be ready after unsubscribe")
	}

	// 断线 → 重置；重连后需重新订阅才能再次 Ready
	c.onDisconnected(centrifuge.DisconnectedEvent{})
	c.onConnected(centrifuge.ConnectedEvent{ClientID: "c2"})
	if c.Ready() {
		t.Fatal("reconnect should reset ready state")
	}
	c.onSubscribed(centrifuge.ServerSubscribedEvent{Channel: "a"})
	c.onSubscribed(centrifuge.ServerSubscribedEvent{Channel: "b"})
	if !c.Ready() {
		t.Fatal("should become ready again after resubscribing all channels")
	}
}

func TestOnSubscribedUnexpectedChannelDoesNotMakeReady(t *testing.T) {
	log := &recordingLogger{}
	c := NewConsumer(config.CentrifugoConfig{Enabled: true, Channels: []string{"a"}}, log)

	c.onConnected(centrifuge.ConnectedEvent{})
	c.onSubscribed(centrifuge.ServerSubscribedEvent{Channel: "x"}) // 不在配置期望列表

	if c.Ready() {
		t.Fatal("unexpected channel must not trigger ready")
	}
	if !log.hasMsg("warn", "unexpected") {
		t.Errorf("expected warn log for unexpected channel, entries=%+v", log.entries)
	}
}

func TestOnConnectingResetsState(t *testing.T) {
	c := NewConsumer(config.CentrifugoConfig{Enabled: true, Channels: []string{"a"}}, nopLogger{})
	c.onConnected(centrifuge.ConnectedEvent{})
	c.onSubscribed(centrifuge.ServerSubscribedEvent{Channel: "a"})
	if !c.Ready() {
		t.Fatal("setup: should be ready")
	}

	c.onConnecting()
	if c.Ready() {
		t.Fatal("onConnecting should reset ready state")
	}
}

// =============================================================================
// deviceMessageHandler 投递测试
// =============================================================================

// fakePublisher 是 TaskPublisher 端口的测试替身，捕获投递请求。
type fakePublisher struct {
	mu       sync.Mutex
	requests []port.TaskRequest
	result   port.TaskResult
	err      error
}

func (f *fakePublisher) EnqueueTask(_ context.Context, req port.TaskRequest) (port.TaskResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.requests = append(f.requests, req)
	return f.result, f.err
}

func (f *fakePublisher) lastRequest() (port.TaskRequest, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.requests) == 0 {
		return port.TaskRequest{}, false
	}
	return f.requests[len(f.requests)-1], true
}

const validEnvelopeJSON = `{"event_id":"evt-001","connection_id":"conn-abc","device_id":"394","message_type":1,"payload":{"temperature":25}}`

func TestDeviceMessageHandlerEnqueuesValidEnvelope(t *testing.T) {
	pub := &fakePublisher{
		result: port.TaskResult{
			TaskID:     "task-1",
			Queue:      "default",
			TaskType:   task.TypeDeviceMessage,
			ProducerID: task.ProducerIDCentrifugoRawDevice,
		},
	}
	enqueue := usecase.NewEnqueueTask(pub, task.NewRegistry(), nil)
	h := NewDeviceMessageHandler(enqueue, nopLogger{})

	if err := h.Handle(context.Background(), "", []byte(validEnvelopeJSON)); err != nil {
		t.Fatalf("Handle() error = %v, want nil", err)
	}

	req, ok := pub.lastRequest()
	if !ok {
		t.Fatal("publisher was not called")
	}
	if req.TaskType != task.TypeDeviceMessage {
		t.Errorf("TaskType = %q, want %q", req.TaskType, task.TypeDeviceMessage)
	}
	if req.ProducerID != task.ProducerIDCentrifugoRawDevice {
		t.Errorf("ProducerID = %q, want %q", req.ProducerID, task.ProducerIDCentrifugoRawDevice)
	}
	if req.CorrelationID != "evt-001" {
		t.Errorf("CorrelationID = %q, want event_id", req.CorrelationID)
	}
	if req.IdempotencyKey != "evt-001" {
		t.Errorf("IdempotencyKey = %q, want event_id", req.IdempotencyKey)
	}
}

func TestDeviceMessageHandlerRejectsInvalidEnvelope(t *testing.T) {
	pub := &fakePublisher{}
	enqueue := usecase.NewEnqueueTask(pub, task.NewRegistry(), nil)
	h := NewDeviceMessageHandler(enqueue, nopLogger{})

	// 缺少 event_id → 校验失败，不应投递
	raw := []byte(`{"connection_id":"conn-abc","device_id":"394","message_type":1,"payload":{"x":1}}`)
	if err := h.Handle(context.Background(), "", raw); err == nil {
		t.Fatal("Handle() error = nil, want non-nil for invalid envelope")
	}
	if _, ok := pub.lastRequest(); ok {
		t.Fatal("publisher should not be called for invalid envelope")
	}
}
