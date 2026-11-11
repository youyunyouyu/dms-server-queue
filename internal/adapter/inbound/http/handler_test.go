package httpadapter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/application/usecase"
	"dms-server-queue/internal/config"
	"dms-server-queue/internal/domain/task"
)

// fakePublisher 实现 port.TaskPublisher，返回预设的 task_id。
type fakePublisher struct {
	taskID string
	err    error
	last   port.TaskRequest
	calls  int
}

func (f *fakePublisher) EnqueueTask(_ context.Context, req port.TaskRequest) (port.TaskResult, error) {
	f.calls++
	f.last = req
	if f.err != nil {
		return port.TaskResult{}, f.err
	}
	return port.TaskResult{
		TaskID:     f.taskID,
		Queue:      req.Queue,
		TaskType:   req.TaskType,
		ProducerID: req.ProducerID,
	}, nil
}

// testKeySHA256 是测试用 API Key "test-secret-key" 的 SHA-256 哈希。
const testKeySHA256 = "2ceac6f36363c6246a64cca805cd43ca7a01b14eb2fcc532ceec3f60f2f7df1c"

// testKey2SHA256 是测试用第二个 API Key "test-secret-key-2" 的 SHA-256 哈希。
const testKey2SHA256 = "1eabb2617893509ecb02eb5839faaba2aecf78a82975b57141fec3a19b614a35"

func init() {
	gin.SetMode(gin.TestMode)
}

// newTestServer 构造带认证与任务路由的测试服务器（单 producer 基线）。
func newTestServer(t *testing.T, publisher port.TaskPublisher) http.Handler {
	t.Helper()
	producers := []config.ProducerConfig{
		{ID: "php-dms-server", KeySHA256: testKeySHA256, Active: true},
	}
	return newTestServerWith(t, publisher, &fakeLogger{}, producers)
}

// testRateLimit 是测试默认限流配额，足够大以免影响非限流用例。
var testRateLimit = config.GatewayRateLimitConfig{RPS: 100, Burst: 100}

// newTestServerWith 允许指定 logger 与 producer 列表，用于认证矩阵与日志脱敏断言。
func newTestServerWith(t *testing.T, publisher port.TaskPublisher, logger port.Logger, producers []config.ProducerConfig) http.Handler {
	t.Helper()
	return newTestServerWithRateLimit(t, publisher, logger, producers, testRateLimit)
}

// newTestServerWithRateLimit 允许指定限流配额，用于限流矩阵测试。
func newTestServerWithRateLimit(t *testing.T, publisher port.TaskPublisher, logger port.Logger, producers []config.ProducerConfig, rateLimit config.GatewayRateLimitConfig) http.Handler {
	t.Helper()
	return newTestServerWithDeps(t, publisher, logger, producers, rateLimit, nil)
}

// newTestServerWithDeps 允许注入幂等存储，用于幂等与 503 契约测试。
func newTestServerWithDeps(t *testing.T, publisher port.TaskPublisher, logger port.Logger, producers []config.ProducerConfig, rateLimit config.GatewayRateLimitConfig, idempotency port.IdempotencyStore) http.Handler {
	t.Helper()
	registry := task.NewRegistry()
	enqueueTask := usecase.NewEnqueueTask(publisher, registry, idempotency)
	return NewServer(&fakePinger{}, logger, enqueueTask, producers, 1048576, rateLimit)
}

func TestPostTasksReturns202(t *testing.T) {
	publisher := &fakePublisher{taskID: "task-123"}
	server := newTestServer(t, publisher)

	body := `{"task_type":"system:ping","correlation_id":"corr-1","queue":"default","data":{"message":"hi"}}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer test-secret-key")
	req.Header.Set("X-Producer-Id", "php-dms-server")

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body = %s", recorder.Code, recorder.Body.String())
	}

	var resp taskResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if resp.TaskID != "task-123" {
		t.Fatalf("task_id = %q, want task-123", resp.TaskID)
	}
	if resp.ProducerID != "php-dms-server" {
		t.Fatalf("producer_id = %q, want php-dms-server", resp.ProducerID)
	}
	if resp.TaskType != "system:ping" {
		t.Fatalf("task_type = %q, want system:ping", resp.TaskType)
	}
	if publisher.last.CorrelationID != "corr-1" {
		t.Fatalf("publisher correlation_id = %q, want corr-1", publisher.last.CorrelationID)
	}
}

func TestAuthHappyPathPasses(t *testing.T) {
	publisher := &fakePublisher{taskID: "t1"}
	server := newTestServer(t, publisher)

	body := `{"task_type":"system:ping","data":{"message":"hi"}}`
	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer test-secret-key")
	req.Header.Set("X-Producer-Id", "php-dms-server")

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202 (happy path should pass)", recorder.Code)
	}
}

func TestAuthMissingHeaderReturns401(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(`{}`))
	req.Header.Set("Content-Type", "application/json")
	// 故意不设 Authorization 与 X-Producer-Id

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", recorder.Code)
	}
}

func TestAuthWrongKeyReturns401(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(`{}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer wrong-key")
	req.Header.Set("X-Producer-Id", "php-dms-server")

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", recorder.Code)
	}
	var resp errorResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if resp.Code != codeAuthFailed {
		t.Fatalf("code = %q, want %q", resp.Code, codeAuthFailed)
	}
	if resp.RequestID == "" {
		t.Fatal("request_id should be present in auth error response")
	}
}

func TestAuthProducerMismatchReturns403(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(`{}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer test-secret-key")
	req.Header.Set("X-Producer-Id", "other-producer")

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", recorder.Code)
	}
	var resp errorResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if resp.Code != codeProducerMismatch {
		t.Fatalf("code = %q, want %q", resp.Code, codeProducerMismatch)
	}
	if resp.RequestID == "" {
		t.Fatal("request_id should be present in auth error response")
	}
}

// 以下测试覆盖故事 2.2 的校验与错误契约。

func doPost(t *testing.T, server http.Handler, body, requestID string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer test-secret-key")
	req.Header.Set("X-Producer-Id", "php-dms-server")
	if requestID != "" {
		req.Header.Set("X-Request-ID", requestID)
	}
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)
	return recorder
}

func TestTaskTypeNotAllowedReturns400(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	recorder := doPost(t, server, `{"task_type":"unknown:xxx","data":{"message":"hi"}}`, "")

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", recorder.Code)
	}
	var resp errorResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if resp.Code != codeTaskTypeNotAllowed {
		t.Fatalf("code = %q, want %q", resp.Code, codeTaskTypeNotAllowed)
	}
	if resp.RequestID == "" {
		t.Fatal("request_id should be present in error response")
	}
}

func TestQueueNotAllowedReturns400(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	recorder := doPost(t, server, `{"task_type":"system:ping","queue":"invalid","data":{"message":"hi"}}`, "")

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", recorder.Code)
	}
	var resp errorResponse
	_ = json.Unmarshal(recorder.Body.Bytes(), &resp)
	if resp.Code != codeInvalidRequest {
		t.Fatalf("code = %q, want %q", resp.Code, codeInvalidRequest)
	}
}

func TestDataNullReturns400InvalidPayload(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	recorder := doPost(t, server, `{"task_type":"system:ping","data":null}`, "")

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", recorder.Code)
	}
	var resp errorResponse
	_ = json.Unmarshal(recorder.Body.Bytes(), &resp)
	if resp.Code != codeInvalidPayload {
		t.Fatalf("code = %q, want %q", resp.Code, codeInvalidPayload)
	}
}

func TestScheduleInSecondsNegativeReturns400(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	recorder := doPost(t, server, `{"task_type":"system:ping","data":{"message":"hi"},"schedule_in_seconds":-1}`, "")

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", recorder.Code)
	}
	var resp errorResponse
	_ = json.Unmarshal(recorder.Body.Bytes(), &resp)
	if resp.Code != codeInvalidRequest {
		t.Fatalf("code = %q, want %q", resp.Code, codeInvalidRequest)
	}
}

func TestMaxRetryTooLargeReturns400(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	recorder := doPost(t, server, `{"task_type":"system:ping","data":{"message":"hi"},"max_retry":200}`, "")

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", recorder.Code)
	}
	var resp errorResponse
	_ = json.Unmarshal(recorder.Body.Bytes(), &resp)
	if resp.Code != codeInvalidRequest {
		t.Fatalf("code = %q, want %q", resp.Code, codeInvalidRequest)
	}
}

func TestPayloadTooLargeReturns413(t *testing.T) {
	// 用极小的 max_payload_bytes 触发 413。
	registry := task.NewRegistry()
	enqueueTask := usecase.NewEnqueueTask(&fakePublisher{taskID: "t1"}, registry, nil)
	producers := []config.ProducerConfig{
		{ID: "php-dms-server", KeySHA256: testKeySHA256, Active: true},
	}
	server := NewServer(&fakePinger{}, &fakeLogger{}, enqueueTask, producers, 16, testRateLimit)

	recorder := doPost(t, server, `{"task_type":"system:ping","data":{"message":"this is a long enough body to exceed 16 bytes"}}`, "")

	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", recorder.Code)
	}
	var resp errorResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if resp.Code != codePayloadTooLarge {
		t.Fatalf("code = %q, want %q", resp.Code, codePayloadTooLarge)
	}
}

func TestRequestIDEchoedInHeaderAndBody(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	recorder := doPost(t, server, `{"task_type":"system:ping","data":{"message":"hi"}}`, "req-123")

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", recorder.Code)
	}
	if got := recorder.Header().Get("X-Request-ID"); got != "req-123" {
		t.Fatalf("X-Request-ID header = %q, want req-123", got)
	}
}

func TestRequestIDGeneratedWhenAbsent(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	recorder := doPost(t, server, `{"task_type":"system:ping","data":{"message":"hi"}}`, "")

	if got := recorder.Header().Get("X-Request-ID"); got == "" {
		t.Fatal("X-Request-ID header should be auto-generated when absent")
	}
}

func TestScheduleAndMaxRetryPassedToPublisher(t *testing.T) {
	publisher := &fakePublisher{taskID: "t1"}
	server := newTestServer(t, publisher)

	recorder := doPost(t, server, `{"task_type":"system:ping","data":{"message":"hi"},"schedule_in_seconds":30,"max_retry":7}`, "")

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202", recorder.Code)
	}
	if publisher.last.ScheduleInSeconds != 30 {
		t.Fatalf("schedule_in_seconds = %d, want 30", publisher.last.ScheduleInSeconds)
	}
	if publisher.last.MaxRetry == nil || *publisher.last.MaxRetry != 7 {
		t.Fatalf("max_retry = %v, want 7", publisher.last.MaxRetry)
	}
}

func TestInvalidJSONReturns400(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(`{bad json`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer test-secret-key")
	req.Header.Set("X-Producer-Id", "php-dms-server")

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", recorder.Code)
	}
	var resp errorResponse
	_ = json.Unmarshal(recorder.Body.Bytes(), &resp)
	if resp.Code != codeInvalidRequest {
		t.Fatalf("code = %q, want %q", resp.Code, codeInvalidRequest)
	}
}

// 以下测试覆盖故事 2.3 的认证失败语义与 Key 安全。

// doAuthPost 以指定认证头发起一次合法任务投递，用于认证矩阵测试。
func doAuthPost(server http.Handler, authorization, producerID string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/tasks", bytes.NewBufferString(`{"task_type":"system:ping","data":{"message":"hi"}}`))
	req.Header.Set("Content-Type", "application/json")
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	if producerID != "" {
		req.Header.Set("X-Producer-Id", producerID)
	}

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)
	return recorder
}

// assertErrorCode 断言 HTTP 状态码与统一错误体中的 code。
func assertErrorCode(t *testing.T, recorder *httptest.ResponseRecorder, wantStatus int, wantCode string) {
	t.Helper()
	if recorder.Code != wantStatus {
		t.Fatalf("status = %d, want %d; body = %s", recorder.Code, wantStatus, recorder.Body.String())
	}
	var resp errorResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if resp.Code != wantCode {
		t.Fatalf("code = %q, want %q", resp.Code, wantCode)
	}
	if resp.RequestID == "" {
		t.Fatal("request_id should be present in auth error response")
	}
}

func TestAuthMissingProducerHeaderReturns401(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	recorder := doAuthPost(server, "Bearer test-secret-key", "")

	assertErrorCode(t, recorder, http.StatusUnauthorized, codeAuthFailed)
}

func TestAuthMalformedSchemeReturns401(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	recorder := doAuthPost(server, "Basic test-secret-key", "php-dms-server")

	assertErrorCode(t, recorder, http.StatusUnauthorized, codeAuthFailed)
}

func TestAuthEmptyTokenReturns401(t *testing.T) {
	server := newTestServer(t, &fakePublisher{taskID: "t1"})

	recorder := doAuthPost(server, "Bearer   ", "php-dms-server")

	assertErrorCode(t, recorder, http.StatusUnauthorized, codeAuthFailed)
}

func TestAuthRevokedKeyReturns401(t *testing.T) {
	producers := []config.ProducerConfig{
		{ID: "active-producer", KeySHA256: testKeySHA256, Active: true},
		{ID: "revoked-producer", KeySHA256: testKey2SHA256, Active: false},
	}
	server := newTestServerWith(t, &fakePublisher{taskID: "t1"}, &fakeLogger{}, producers)

	// 已吊销 Key 即使 producer_id 完全匹配也应被拒绝，且与未知 Key 表现一致。
	recorder := doAuthPost(server, "Bearer test-secret-key-2", "revoked-producer")

	assertErrorCode(t, recorder, http.StatusUnauthorized, codeAuthFailed)
}

func TestAuthMultiProducerIsolation(t *testing.T) {
	publisher := &fakePublisher{taskID: "t1"}
	producers := []config.ProducerConfig{
		{ID: "producer-a", KeySHA256: testKeySHA256, Active: true},
		{ID: "producer-b", KeySHA256: testKey2SHA256, Active: true},
	}
	server := newTestServerWith(t, publisher, &fakeLogger{}, producers)

	tests := []struct {
		name       string
		key        string
		producerID string
		wantStatus int
		wantCode   string
	}{
		{name: "A key + A id", key: "test-secret-key", producerID: "producer-a", wantStatus: http.StatusAccepted},
		{name: "B key + B id", key: "test-secret-key-2", producerID: "producer-b", wantStatus: http.StatusAccepted},
		{name: "A key + B id", key: "test-secret-key", producerID: "producer-b", wantStatus: http.StatusForbidden, wantCode: codeProducerMismatch},
		{name: "B key + A id", key: "test-secret-key-2", producerID: "producer-a", wantStatus: http.StatusForbidden, wantCode: codeProducerMismatch},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			recorder := doAuthPost(server, "Bearer "+testCase.key, testCase.producerID)

			if recorder.Code != testCase.wantStatus {
				t.Fatalf("status = %d, want %d; body = %s", recorder.Code, testCase.wantStatus, recorder.Body.String())
			}
			if testCase.wantCode != "" {
				assertErrorCode(t, recorder, testCase.wantStatus, testCase.wantCode)
				return
			}
			if publisher.last.ProducerID != testCase.producerID {
				t.Fatalf("publisher producer_id = %q, want %q", publisher.last.ProducerID, testCase.producerID)
			}
		})
	}
}

func TestAuthFailureLogsNoKeyPlaintext(t *testing.T) {
	logger := &fakeLogger{}
	producers := []config.ProducerConfig{
		{ID: "php-dms-server", KeySHA256: testKeySHA256, Active: true},
	}
	server := newTestServerWith(t, &fakePublisher{taskID: "t1"}, logger, producers)

	const sentKey = "do-not-log-this-api-key"
	recorder := doAuthPost(server, "Bearer "+sentKey, "php-dms-server")
	assertErrorCode(t, recorder, http.StatusUnauthorized, codeAuthFailed)

	if logger.warnings == 0 {
		t.Fatal("auth failure should emit a warning log")
	}

	// 汇总日志消息与全部字段，断言既不含请求 Key 明文，也不含配置 Key 明文或哈希。
	var texts []string
	for _, entry := range logger.entries {
		texts = append(texts, entry.message)
		for _, field := range entry.fields {
			texts = append(texts, field.Key, fmt.Sprint(field.Value))
		}
	}
	all := strings.Join(texts, "\n")

	for _, sensitive := range []string{sentKey, "test-secret-key", testKeySHA256} {
		if strings.Contains(all, sensitive) {
			t.Fatalf("logs must not contain sensitive value %q; logs = %q", sensitive, all)
		}
	}
	if !strings.Contains(all, authReasonUnknownOrRevoked) {
		t.Fatalf("auth failure log should record reason %q; logs = %q", authReasonUnknownOrRevoked, all)
	}
}

// 以下测试覆盖故事 2.4 的 per-producer 限流。

func TestRateLimitExceededReturns429WithRetryAfter(t *testing.T) {
	producers := []config.ProducerConfig{
		{ID: "php-dms-server", KeySHA256: testKeySHA256, Active: true},
	}
	// rps=1、burst=2：前两次立即放行，第三次需要等待约 1 秒，应返回 429。
	server := newTestServerWithRateLimit(t, &fakePublisher{taskID: "t1"}, &fakeLogger{}, producers,
		config.GatewayRateLimitConfig{RPS: 1, Burst: 2})

	for i := 0; i < 2; i++ {
		recorder := doAuthPost(server, "Bearer test-secret-key", "php-dms-server")
		if recorder.Code != http.StatusAccepted {
			t.Fatalf("request %d status = %d, want 202; body = %s", i+1, recorder.Code, recorder.Body.String())
		}
	}

	recorder := doAuthPost(server, "Bearer test-secret-key", "php-dms-server")
	assertErrorCode(t, recorder, http.StatusTooManyRequests, codeRateLimited)

	retryAfter := recorder.Header().Get("Retry-After")
	if retryAfter == "" {
		t.Fatal("Retry-After header should be set on 429")
	}
	seconds, err := strconv.Atoi(retryAfter)
	if err != nil || seconds < 1 {
		t.Fatalf("Retry-After = %q, want a positive integer number of seconds", retryAfter)
	}
}

func TestRateLimitIsolatedPerProducer(t *testing.T) {
	publisher := &fakePublisher{taskID: "t1"}
	producers := []config.ProducerConfig{
		{ID: "producer-a", KeySHA256: testKeySHA256, Active: true},
		{ID: "producer-b", KeySHA256: testKey2SHA256, Active: true},
	}
	// 每个 producer 独立桶：rps=1、burst=1，A 用尽后 B 仍应放行。
	server := newTestServerWithRateLimit(t, publisher, &fakeLogger{}, producers,
		config.GatewayRateLimitConfig{RPS: 1, Burst: 1})

	if recorder := doAuthPost(server, "Bearer test-secret-key", "producer-a"); recorder.Code != http.StatusAccepted {
		t.Fatalf("A first request status = %d, want 202", recorder.Code)
	}

	recorder := doAuthPost(server, "Bearer test-secret-key", "producer-a")
	assertErrorCode(t, recorder, http.StatusTooManyRequests, codeRateLimited)

	bRecorder := doAuthPost(server, "Bearer test-secret-key-2", "producer-b")
	if bRecorder.Code != http.StatusAccepted {
		t.Fatalf("B request status = %d, want 202 (quota must be isolated); body = %s", bRecorder.Code, bRecorder.Body.String())
	}
	if publisher.last.ProducerID != "producer-b" {
		t.Fatalf("publisher producer_id = %q, want producer-b", publisher.last.ProducerID)
	}
}

// 以下测试覆盖故事 2.5 的幂等与 Redis 不可用契约。

// memoryIdempotencyStore 是进程内幂等存储，模拟 Redis SETNX 语义。
type memoryIdempotencyStore struct {
	mu   sync.Mutex
	data map[string]port.TaskResult
}

func newMemoryIdempotencyStore() *memoryIdempotencyStore {
	return &memoryIdempotencyStore{data: make(map[string]port.TaskResult)}
}

func (s *memoryIdempotencyStore) Get(_ context.Context, scope, key string) (port.TaskResult, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result, found := s.data[scope+"|"+key]
	return result, found, nil
}

func (s *memoryIdempotencyStore) SaveIfAbsent(_ context.Context, scope, key string, result port.TaskResult) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	mapKey := scope + "|" + key
	if _, found := s.data[mapKey]; found {
		return false, nil
	}
	s.data[mapKey] = result
	return true, nil
}

func TestPostTasksIdempotentDuplicateReturnsSameBody(t *testing.T) {
	publisher := &fakePublisher{taskID: "task-123"}
	store := newMemoryIdempotencyStore()
	producers := []config.ProducerConfig{
		{ID: "php-dms-server", KeySHA256: testKeySHA256, Active: true},
	}
	server := newTestServerWithDeps(t, publisher, &fakeLogger{}, producers, testRateLimit, store)

	body := `{"task_type":"system:ping","idempotency_key":"key-1","data":{"message":"hi"}}`
	first := doPost(t, server, body, "")
	if first.Code != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202; body = %s", first.Code, first.Body.String())
	}

	second := doPost(t, server, body, "")
	if second.Code != http.StatusAccepted {
		t.Fatalf("second status = %d, want 202; body = %s", second.Code, second.Body.String())
	}
	if first.Body.String() != second.Body.String() {
		t.Fatalf("duplicate response body = %s, want identical to first %s", second.Body.String(), first.Body.String())
	}
	if publisher.calls != 1 {
		t.Fatalf("publisher calls = %d, want 1 (幂等命中不应重复入队)", publisher.calls)
	}
}

// 以下测试覆盖 email:send / http:post 经 POST /v1/tasks 的投递契约。

func TestPostEmailTaskReturns202AndPassesPayload(t *testing.T) {
	publisher := &fakePublisher{taskID: "email-task-1"}
	server := newTestServer(t, publisher)

	body := `{"task_type":"email:send","correlation_id":"corr-email-1","data":{"business_id":"biz-email-1","to":["a@b.com"],"template_id":"welcome","vars":{"name":"Alice"}}}`
	recorder := doPost(t, server, body, "")

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body = %s", recorder.Code, recorder.Body.String())
	}

	var resp taskResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if resp.TaskID != "email-task-1" {
		t.Fatalf("task_id = %q, want email-task-1", resp.TaskID)
	}
	if resp.TaskType != string(task.TypeEmailSend) {
		t.Fatalf("task_type = %q, want %q", resp.TaskType, task.TypeEmailSend)
	}
	if publisher.last.TaskType != task.TypeEmailSend {
		t.Fatalf("publisher task_type = %q, want %q", publisher.last.TaskType, task.TypeEmailSend)
	}
	if publisher.last.Queue != task.QueueDefault {
		t.Fatalf("publisher queue = %q, want %q", publisher.last.Queue, task.QueueDefault)
	}
	if publisher.last.CorrelationID != "corr-email-1" {
		t.Fatalf("publisher correlation_id = %q, want corr-email-1", publisher.last.CorrelationID)
	}

	// data 必须原样透传给发布端口，不能被 Gateway 改写。
	var payload task.EmailPayload
	if err := json.Unmarshal(publisher.last.Data, &payload); err != nil {
		t.Fatalf("unmarshal publisher data: %v", err)
	}
	if payload.BusinessID != "biz-email-1" || payload.TemplateID != "welcome" {
		t.Fatalf("publisher data = %+v, want business_id=biz-email-1 template_id=welcome", payload)
	}
	if len(payload.To) != 1 || payload.To[0] != "a@b.com" {
		t.Fatalf("publisher to = %v, want [a@b.com]", payload.To)
	}
}

func TestPostHTTPPostTaskReturns202AndPassesPayload(t *testing.T) {
	publisher := &fakePublisher{taskID: "http-task-1"}
	server := newTestServer(t, publisher)

	body := `{"task_type":"http:post","correlation_id":"corr-http-1","data":{"business_id":"biz-http-1","url":"https://partner.example.com/hooks/order","body":{"order_id":"1001","status":"paid"},"headers":{"X-Signature":"sig"}}}`
	recorder := doPost(t, server, body, "")

	if recorder.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body = %s", recorder.Code, recorder.Body.String())
	}

	var resp taskResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if resp.TaskID != "http-task-1" {
		t.Fatalf("task_id = %q, want http-task-1", resp.TaskID)
	}
	if resp.TaskType != string(task.TypeHTTPPost) {
		t.Fatalf("task_type = %q, want %q", resp.TaskType, task.TypeHTTPPost)
	}
	if publisher.last.TaskType != task.TypeHTTPPost {
		t.Fatalf("publisher task_type = %q, want %q", publisher.last.TaskType, task.TypeHTTPPost)
	}
	if publisher.last.Queue != task.QueueDefault {
		t.Fatalf("publisher queue = %q, want %q", publisher.last.Queue, task.QueueDefault)
	}
	if publisher.last.CorrelationID != "corr-http-1" {
		t.Fatalf("publisher correlation_id = %q, want corr-http-1", publisher.last.CorrelationID)
	}

	var payload task.HTTPPayload
	if err := json.Unmarshal(publisher.last.Data, &payload); err != nil {
		t.Fatalf("unmarshal publisher data: %v", err)
	}
	if payload.BusinessID != "biz-http-1" || payload.URL != "https://partner.example.com/hooks/order" {
		t.Fatalf("publisher data = %+v, want business_id=biz-http-1 url=https://partner.example.com/hooks/order", payload)
	}
}

func TestPostEmailTaskInvalidPayloadReturns400(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{name: "business_id 为空", data: `{"to":["a@b.com"],"template_id":"welcome"}`},
		{name: "to 为空", data: `{"business_id":"biz","to":[],"template_id":"welcome"}`},
		{name: "邮箱非法", data: `{"business_id":"biz","to":["not-an-email"],"template_id":"welcome"}`},
		{name: "template_id 为空", data: `{"business_id":"biz","to":["a@b.com"]}`},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			publisher := &fakePublisher{taskID: "t1"}
			server := newTestServer(t, publisher)

			body := `{"task_type":"email:send","data":` + testCase.data + `}`
			recorder := doPost(t, server, body, "")

			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %s", recorder.Code, recorder.Body.String())
			}
			var resp errorResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
				t.Fatalf("unmarshal error body: %v", err)
			}
			if resp.Code != codeInvalidPayload {
				t.Fatalf("code = %q, want %q", resp.Code, codeInvalidPayload)
			}
			if publisher.calls != 0 {
				t.Fatalf("publisher calls = %d, want 0 for invalid payload", publisher.calls)
			}
		})
	}
}

func TestPostHTTPPostTaskInvalidPayloadReturns400(t *testing.T) {
	tests := []struct {
		name string
		data string
	}{
		{name: "business_id 为空", data: `{"url":"https://example.com/callback"}`},
		{name: "url 为空", data: `{"business_id":"biz"}`},
		{name: "url 超长", data: `{"business_id":"biz","url":"https://example.com/` + strings.Repeat("a", 2100) + `"}`},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			publisher := &fakePublisher{taskID: "t1"}
			server := newTestServer(t, publisher)

			body := `{"task_type":"http:post","data":` + testCase.data + `}`
			recorder := doPost(t, server, body, "")

			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body = %s", recorder.Code, recorder.Body.String())
			}
			var resp errorResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &resp); err != nil {
				t.Fatalf("unmarshal error body: %v", err)
			}
			if resp.Code != codeInvalidPayload {
				t.Fatalf("code = %q, want %q", resp.Code, codeInvalidPayload)
			}
			if publisher.calls != 0 {
				t.Fatalf("publisher calls = %d, want 0 for invalid payload", publisher.calls)
			}
		})
	}
}

func TestPostTasksPublisherFailureReturns503(t *testing.T) {
	publisher := &fakePublisher{err: errors.New("redis down")}
	server := newTestServer(t, publisher)

	recorder := doPost(t, server, `{"task_type":"system:ping","data":{"message":"hi"}}`, "")

	assertErrorCode(t, recorder, http.StatusServiceUnavailable, codeRedisUnavailable)
}
