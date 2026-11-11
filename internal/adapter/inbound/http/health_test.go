package httpadapter

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"dms-server-queue/internal/application/port"
)

// fakePinger 记录就绪探测拿到的 context 截止时间，并返回预设错误。
type fakePinger struct {
	err      error
	deadline time.Time
}

func (f *fakePinger) Ping(ctx context.Context) error {
	f.deadline, _ = ctx.Deadline()
	return f.err
}

// loggedEntry 是 fakeLogger 捕获的一条日志，用于断言日志内容与脱敏。
type loggedEntry struct {
	level   string
	message string
	fields  []port.Field
}

// fakeLogger 记录告警次数与全部日志条目，用于断言失败日志与密钥脱敏。
type fakeLogger struct {
	warnings int
	entries  []loggedEntry
}

func (f *fakeLogger) Debug(msg string, fields ...port.Field) { f.record("debug", msg, fields) }
func (f *fakeLogger) Info(msg string, fields ...port.Field)  { f.record("info", msg, fields) }
func (f *fakeLogger) Warn(msg string, fields ...port.Field) {
	f.warnings++
	f.record("warn", msg, fields)
}
func (f *fakeLogger) Error(msg string, fields ...port.Field) { f.record("error", msg, fields) }

func (f *fakeLogger) record(level, msg string, fields []port.Field) {
	f.entries = append(f.entries, loggedEntry{level: level, message: msg, fields: fields})
}

func TestHealthzIgnoresRedis(t *testing.T) {
	pinger := &fakePinger{err: errors.New("redis is down")}
	handler := NewServer(pinger, &fakeLogger{}, nil, nil, 1048576, testRateLimit)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200", recorder.Code)
	}
}

func TestReadyzSucceedsWhenRedisIsReachable(t *testing.T) {
	handler := NewServer(&fakePinger{}, &fakeLogger{}, nil, nil, 1048576, testRateLimit)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want 200", recorder.Code)
	}
}

func TestReadyzReturns503WhenRedisIsUnreachable(t *testing.T) {
	logger := &fakeLogger{}
	handler := NewServer(&fakePinger{err: errors.New("connection refused")}, logger, nil, nil, 1048576, testRateLimit)

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /readyz status = %d, want 503", recorder.Code)
	}
	if logger.warnings != 1 {
		t.Fatalf("warnings = %d, want 1 structured warning", logger.warnings)
	}
}

// TestReadyzAppliesOneSecondTimeout 确保就绪探测不会无限等待 Redis。
func TestReadyzAppliesOneSecondTimeout(t *testing.T) {
	pinger := &fakePinger{}
	handler := NewServer(pinger, &fakeLogger{}, nil, nil, 1048576, testRateLimit)

	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if pinger.deadline.IsZero() {
		t.Fatal("Ping context has no deadline, want one about 1s")
	}
	remaining := time.Until(pinger.deadline)
	if remaining <= 0 || remaining > readyTimeout {
		t.Fatalf("Ping deadline remaining = %v, want (0, %v]", remaining, readyTimeout)
	}
}
