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

// fakeLogger 只记录告警次数，用于断言就绪失败留下日志。
type fakeLogger struct {
	warnings int
}

func (f *fakeLogger) Debug(string, ...port.Field) {}
func (f *fakeLogger) Info(string, ...port.Field)  {}
func (f *fakeLogger) Warn(string, ...port.Field)  { f.warnings++ }
func (f *fakeLogger) Error(string, ...port.Field) {}

func TestHealthzIgnoresRedis(t *testing.T) {
	pinger := &fakePinger{err: errors.New("redis is down")}
	handler := NewHandler(pinger, &fakeLogger{})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200", recorder.Code)
	}
}

func TestReadyzSucceedsWhenRedisIsReachable(t *testing.T) {
	handler := NewHandler(&fakePinger{}, &fakeLogger{})

	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /readyz status = %d, want 200", recorder.Code)
	}
}

func TestReadyzReturns503WhenRedisIsUnreachable(t *testing.T) {
	logger := &fakeLogger{}
	handler := NewHandler(&fakePinger{err: errors.New("connection refused")}, logger)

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
	handler := NewHandler(pinger, &fakeLogger{})

	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/readyz", nil))

	if pinger.deadline.IsZero() {
		t.Fatal("Ping context has no deadline, want one about 1s")
	}
	remaining := time.Until(pinger.deadline)
	if remaining <= 0 || remaining > readyTimeout {
		t.Fatalf("Ping deadline remaining = %v, want (0, %v]", remaining, readyTimeout)
	}
}
