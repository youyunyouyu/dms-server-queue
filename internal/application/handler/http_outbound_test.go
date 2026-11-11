package handler

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"testing"
	"time"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/domain/task"
)

// =============================================================================
// Mock 实现
// =============================================================================

// mockHTTPClient 记录调用参数，返回预设结果或错误
type mockHTTPClient struct {
	result port.HTTPPostResult
	err    error
	called bool
	gotURL string
}

func (m *mockHTTPClient) Post(_ context.Context, url string, _ []byte, _ map[string]string) (port.HTTPPostResult, error) {
	m.called = true
	m.gotURL = url
	return m.result, m.err
}

// 编译期检查
var _ port.HTTPClient = (*mockHTTPClient)(nil)

// =============================================================================
// 测试辅助
// =============================================================================

func makeHTTPEnvelope(payload task.HTTPPayload) task.Envelope {
	data, _ := json.Marshal(payload)
	return task.Envelope{
		SchemaVersion:  1,
		ProducerID:     "test-producer",
		CorrelationID:  "corr-http-test-001",
		IdempotencyKey: "idem-http-test-001",
		Data:           data,
	}
}

// =============================================================================
// 五类测试：成功 / 失败 / 重试 / 幂等 / 参数校验 + SSRF
// =============================================================================

func TestHTTPPostHandler_Success(t *testing.T) {
	httpClient := &mockHTTPClient{result: port.HTTPPostResult{StatusCode: 200, Body: []byte(`{"ok":true}`)}}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}

	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := makeHTTPEnvelope(task.HTTPPayload{
		BusinessID: "biz-http-001",
		URL:        "https://example.com/callback",
		Body:       map[string]any{"event": "test"},
	})

	err := handler.Handle(context.Background(), env)
	if err != nil {
		t.Fatalf("Handle() error = %v, want nil", err)
	}
	if !httpClient.called {
		t.Fatal("HTTPClient.Post not called")
	}
}

func TestHTTPPostHandler_Failure_5xx(t *testing.T) {
	httpClient := &mockHTTPClient{result: port.HTTPPostResult{StatusCode: 500}}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}
	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := makeHTTPEnvelope(task.HTTPPayload{
		BusinessID: "biz-http-500",
		URL:        "https://example.com/fail",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want error")
	}
	if errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want NON-PermanentError for 5xx", err)
	}
}

func TestHTTPPostHandler_Failure_4xxPermanent(t *testing.T) {
	httpClient := &mockHTTPClient{result: port.HTTPPostResult{StatusCode: 404}}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}
	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := makeHTTPEnvelope(task.HTTPPayload{
		BusinessID: "biz-http-404",
		URL:        "https://example.com/not-found",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want PermanentError for 4xx")
	}
	if !errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want PermanentError for 4xx", err)
	}
}

func TestHTTPPostHandler_Retry_408(t *testing.T) {
	httpClient := &mockHTTPClient{result: port.HTTPPostResult{StatusCode: 408}}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}
	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := makeHTTPEnvelope(task.HTTPPayload{
		BusinessID: "biz-http-408",
		URL:        "https://example.com/timeout",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want error")
	}
	if errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want NON-PermanentError for 408 (retryable)", err)
	}
}

func TestHTTPPostHandler_Retry_429(t *testing.T) {
	httpClient := &mockHTTPClient{result: port.HTTPPostResult{StatusCode: 429}}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}
	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := makeHTTPEnvelope(task.HTTPPayload{
		BusinessID: "biz-http-429",
		URL:        "https://example.com/rate-limited",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want error")
	}
	if errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want NON-PermanentError for 429 (retryable)", err)
	}
}

func TestHTTPPostHandler_Idempotency_DuplicateSkipped(t *testing.T) {
	httpClient := &mockHTTPClient{}
	idemp := &mockBizIdempotency{markSaved: false} // 已存在
	logger := &silentLogger{}
	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := makeHTTPEnvelope(task.HTTPPayload{
		BusinessID: "biz-http-duplicate",
		URL:        "https://example.com/callback",
	})

	err := handler.Handle(context.Background(), env)
	if err != nil {
		t.Fatalf("Handle() error = %v, want nil for duplicate", err)
	}
	if httpClient.called {
		t.Fatal("HTTPClient.Post should NOT be called for duplicate")
	}
}

func TestHTTPPostHandler_ParamValidation_NoBusinessID(t *testing.T) {
	httpClient := &mockHTTPClient{}
	idemp := &mockBizIdempotency{}
	logger := &silentLogger{}
	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := makeHTTPEnvelope(task.HTTPPayload{
		BusinessID: "",
		URL:        "https://example.com/callback",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want PermanentError")
	}
	if !errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want PermanentError", err)
	}
	if httpClient.called || idemp.called {
		t.Fatal("neither idempotency nor http client should be called for invalid payload")
	}
}

func TestHTTPPostHandler_SSRF_LocalhostBlocked(t *testing.T) {
	httpClient := &mockHTTPClient{}
	idemp := &mockBizIdempotency{}
	logger := &silentLogger{}
	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := makeHTTPEnvelope(task.HTTPPayload{
		BusinessID: "biz-http-ssrf",
		URL:        "http://localhost/admin",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want PermanentError for SSRF")
	}
	if !errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want PermanentError for SSRF", err)
	}
	if httpClient.called {
		t.Fatal("HTTPClient.Post should NOT be called when SSRF blocked")
	}
}

func TestHTTPPostHandler_SSRF_IPBlocked(t *testing.T) {
	httpClient := &mockHTTPClient{}
	idemp := &mockBizIdempotency{}
	logger := &silentLogger{}
	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := makeHTTPEnvelope(task.HTTPPayload{
		BusinessID: "biz-http-ssrf-ip",
		URL:        "http://127.0.0.1/admin",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want PermanentError for SSRF")
	}
	if !errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want PermanentError for SSRF", err)
	}
}

func TestHTTPPostHandler_NetworkError_Retryable(t *testing.T) {
	dnsErr := &netDNSError{err: errors.New("lookup example.com: no such host")}
	httpClient := &mockHTTPClient{err: dnsErr}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}
	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := makeHTTPEnvelope(task.HTTPPayload{
		BusinessID: "biz-http-net-fail",
		URL:        "https://example.com/fail",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want error")
	}
	if errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want NON-PermanentError for network error", err)
	}
}

func TestHTTPPostHandler_BrokenJSON(t *testing.T) {
	httpClient := &mockHTTPClient{}
	idemp := &mockBizIdempotency{}
	logger := &silentLogger{}
	handler := NewHTTPPostHandler(httpClient, idemp, 24*time.Hour, nil, nil, logger)

	env := task.Envelope{
		SchemaVersion: 1,
		Data:          json.RawMessage("not-json"),
	}

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want PermanentError")
	}
	if !errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want PermanentError", err)
	}
}

// =============================================================================
// 辅助函数测试：sanitizeURL / sanitizeHeaders
// =============================================================================

func TestSanitizeURL(t *testing.T) {
	// url.Values.Encode() 会把 * 编码成 %2A，这是标准 URL 编码行为
	tests := []struct {
		input string
		want  string
	}{
		{"https://example.com/api?token=secret123", "https://example.com/api?token=%2A%2A%2A"},
		{"https://example.com/api?foo=bar&key=abc&other=x", "https://example.com/api?foo=bar&key=%2A%2A%2A&other=x"},
		{"https://example.com/api?access_token=xyz", "https://example.com/api?access_token=%2A%2A%2A"},
		{"https://example.com/api", "https://example.com/api"},
	}
	for _, tc := range tests {
		got := sanitizeURL(tc.input)
		if got != tc.want {
			t.Fatalf("sanitizeURL(%q) = %q, want %q", tc.input, got, tc.want)
		}
	}
}

func TestSanitizeHeaders(t *testing.T) {
	headers := map[string]string{
		"Authorization": "Bearer secret-token",
		"Cookie":        "session=abc123",
		"X-Custom":      "keep-this",
		"Content-Type":  "application/json",
	}
	sanitized := sanitizeHeaders(headers)
	if sanitized["Authorization"] != "***" {
		t.Fatalf("Authorization = %q, want ***", sanitized["Authorization"])
	}
	if sanitized["Cookie"] != "***" {
		t.Fatalf("Cookie = %q, want ***", sanitized["Cookie"])
	}
	if sanitized["X-Custom"] != "keep-this" {
		t.Fatalf("X-Custom = %q, want keep-this", sanitized["X-Custom"])
	}
	// 原 map 不应被修改
	if headers["Authorization"] != "Bearer secret-token" {
		t.Fatal("original headers map was mutated!")
	}
}

// =============================================================================
// Test Infrastructure
// =============================================================================

// netDNSError 模拟 net.Error — DNS 解析失败
type httpDNSError struct {
	err error
}

func (e *httpDNSError) Error() string   { return e.err.Error() }
func (e *httpDNSError) Temporary() bool { return true }
func (e *httpDNSError) Timeout() bool   { return false }

var _ net.Error = (*httpDNSError)(nil)
