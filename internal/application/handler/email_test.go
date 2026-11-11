package handler

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/domain/task"
)

// =============================================================================
// Mock 实现 — 这些 mock 不 import 任何 adapter 包，只实现端口接口
// =============================================================================

// mockSMTPSender 记录调用参数，返回预设错误
type mockSMTPSender struct {
	sendErr  error
	called   bool
	gotTo    []string
	gotTplID string
	gotVars  map[string]any
}

func (m *mockSMTPSender) SendTemplate(_ context.Context, to []string, templateID string, vars map[string]any) error {
	m.called = true
	m.gotTo = to
	m.gotTplID = templateID
	m.gotVars = vars
	return m.sendErr
}

// mockBizIdempotency 记录调用参数，返回预设结果
type mockBizIdempotency struct {
	markSaved bool
	markErr   error
	called    bool
	gotKey    string
	gotTTL    time.Duration
}

func (m *mockBizIdempotency) Mark(_ context.Context, businessKey string, ttl time.Duration) (bool, error) {
	m.called = true
	m.gotKey = businessKey
	m.gotTTL = ttl
	return m.markSaved, m.markErr
}

// nilLogger 是静默 Logger mock（测试不需要断言日志内容）
type nilLogger struct{}

func (nilLogger) Debug(string, ...interface{}) {}
func (nilLogger) Info(string, ...interface{})  {}
func (nilLogger) Warn(string, ...interface{})  {}
func (nilLogger) Error(string, ...interface{}) {}

// 注意：port.Logger 的字段是 port.Field，不是 interface{}。让我看看实际签名...
// 刚才读到的 Logger 是 port.Field... 让我直接用 port 包的 Logger 接口

// =============================================================================
// 测试辅助
// =============================================================================

func makeEmailEnvelope(payload task.EmailPayload) task.Envelope {
	data, _ := json.Marshal(payload)
	return task.Envelope{
		SchemaVersion:  1,
		ProducerID:     "test-producer",
		CorrelationID:  "corr-test-001",
		IdempotencyKey: "idem-test-001",
		Data:           data,
	}
}

// =============================================================================
// 五类测试：成功 / 失败 / 重试 / 幂等 / 参数校验
// =============================================================================

func TestEmailHandler_Success(t *testing.T) {
	sender := &mockSMTPSender{}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}
	handler := NewEmailHandler(sender, idemp, 24*time.Hour, logger)

	env := makeEmailEnvelope(task.EmailPayload{
		BusinessID: "biz-001",
		To:         []string{"a@b.com"},
		TemplateID: "welcome",
		Vars:       map[string]any{"name": "Alice"},
	})

	err := handler.Handle(context.Background(), env)
	if err != nil {
		t.Fatalf("Handle() error = %v, want nil", err)
	}

	if !sender.called {
		t.Fatal("SMTPSender.SendTemplate not called")
	}
	if sender.gotTplID != "welcome" {
		t.Fatalf("templateID = %q, want welcome", sender.gotTplID)
	}
	if sender.gotTo[0] != "a@b.com" {
		t.Fatalf("to = %v, want [a@b.com]", sender.gotTo)
	}
}

func TestEmailHandler_Failure_SMTPTimeout(t *testing.T) {
	sender := &mockSMTPSender{sendErr: errors.New("dial tcp smtp.example.internal:587: i/o timeout")}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}
	handler := NewEmailHandler(sender, idemp, 24*time.Hour, logger)

	env := makeEmailEnvelope(task.EmailPayload{
		BusinessID: "biz-002",
		To:         []string{"a@b.com"},
		TemplateID: "welcome",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want error")
	}
	// SMTP timeout → 普通 error（Asynq 可重试）
	if errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want NON-PermanentError for SMTP timeout", err)
	}
}

func TestEmailHandler_Retry_DNSFailure(t *testing.T) {
	// DNS 失败属于 net.Error — 普通 error，Handler 返回给 Asynq 重试
	dnsErr := &netDNSError{err: errors.New("lookup smtp.example.internal: no such host")}
	sender := &mockSMTPSender{sendErr: dnsErr}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}
	handler := NewEmailHandler(sender, idemp, 24*time.Hour, logger)

	env := makeEmailEnvelope(task.EmailPayload{
		BusinessID: "biz-003",
		To:         []string{"a@b.com"},
		TemplateID: "welcome",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want error")
	}
	if errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want NON-PermanentError for DNS failure", err)
	}
}

func TestEmailHandler_Idempotency_DuplicateSkipped(t *testing.T) {
	// 第二次消费：BusinessIdempotency.Mark 返回 false → 直接返回 nil，不调 SMTP
	sender := &mockSMTPSender{}
	idemp := &mockBizIdempotency{markSaved: false} // 已存在
	logger := &silentLogger{}
	handler := NewEmailHandler(sender, idemp, 24*time.Hour, logger)

	env := makeEmailEnvelope(task.EmailPayload{
		BusinessID: "biz-001", // 与第一次相同的 business_id
		To:         []string{"a@b.com"},
		TemplateID: "welcome",
	})

	err := handler.Handle(context.Background(), env)
	if err != nil {
		t.Fatalf("Handle() error = %v, want nil for duplicate", err)
	}

	if sender.called {
		t.Fatal("SMTPSender.SendTemplate should NOT be called for duplicate")
	}
}

func TestEmailHandler_Idempotency_RedisFailure(t *testing.T) {
	// BusinessIdempotency 底层 Redis 故障 → 返回普通 error（可恢复重试）
	sender := &mockSMTPSender{}
	idemp := &mockBizIdempotency{markErr: errors.New("redis: connection refused")}
	logger := &silentLogger{}
	handler := NewEmailHandler(sender, idemp, 24*time.Hour, logger)

	env := makeEmailEnvelope(task.EmailPayload{
		BusinessID: "biz-redis-fail",
		To:         []string{"a@b.com"},
		TemplateID: "welcome",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want error for Redis failure")
	}
	if errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want NON-PermanentError for Redis failure", err)
	}
	// 幂等检查失败不应调 SMTP
	if sender.called {
		t.Fatal("SMTPSender.SendTemplate should NOT be called when idempotency fails")
	}
}

func TestEmailHandler_ParamValidation_NoBusinessID(t *testing.T) {
	sender := &mockSMTPSender{}
	idemp := &mockBizIdempotency{}
	logger := &silentLogger{}
	handler := NewEmailHandler(sender, idemp, 24*time.Hour, logger)

	env := makeEmailEnvelope(task.EmailPayload{
		BusinessID: "", // 空 business_id
		To:         []string{"a@b.com"},
		TemplateID: "welcome",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want PermanentError")
	}
	if !errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want PermanentError", err)
	}
	if sender.called || idemp.called {
		t.Fatal("neither idempotency nor sender should be called for invalid payload")
	}
}

func TestEmailHandler_ParamValidation_BadEmailAddress(t *testing.T) {
	sender := &mockSMTPSender{}
	idemp := &mockBizIdempotency{}
	logger := &silentLogger{}
	handler := NewEmailHandler(sender, idemp, 24*time.Hour, logger)

	env := makeEmailEnvelope(task.EmailPayload{
		BusinessID: "biz-001",
		To:         []string{"not-an-email"},
		TemplateID: "welcome",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want PermanentError")
	}
	if !errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want PermanentError", err)
	}
}

// =============================================================================
// 错误分类专项测试
// =============================================================================

func TestEmailHandler_AuthFail_Permanent(t *testing.T) {
	sender := &mockSMTPSender{sendErr: errors.New("smtp auth failed: invalid credentials")}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}
	handler := NewEmailHandler(sender, idemp, 24*time.Hour, logger)

	env := makeEmailEnvelope(task.EmailPayload{
		BusinessID: "biz-auth-fail",
		To:         []string{"a@b.com"},
		TemplateID: "welcome",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want PermanentError")
	}
	if !errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want PermanentError for auth failure", err)
	}
}

func TestEmailHandler_TemplateMissing_Permanent(t *testing.T) {
	sender := &mockSMTPSender{sendErr: errors.New("smtp: load template 'nonexistent': open templates/email/nonexistent.html: no such file or directory")}
	idemp := &mockBizIdempotency{markSaved: true}
	logger := &silentLogger{}
	handler := NewEmailHandler(sender, idemp, 24*time.Hour, logger)

	env := makeEmailEnvelope(task.EmailPayload{
		BusinessID: "biz-tpl-missing",
		To:         []string{"a@b.com"},
		TemplateID: "nonexistent",
	})

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want PermanentError")
	}
	if !errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want PermanentError for template missing", err)
	}
}

func TestEmailHandler_BrokenJSON(t *testing.T) {
	sender := &mockSMTPSender{}
	idemp := &mockBizIdempotency{}
	logger := &silentLogger{}
	handler := NewEmailHandler(sender, idemp, 24*time.Hour, logger)

	env := task.Envelope{
		SchemaVersion: 1,
		Data:          json.RawMessage("not-json"),
	}

	err := handler.Handle(context.Background(), env)
	if err == nil {
		t.Fatal("Handle() error = nil, want PermanentError")
	}
	if !errors.Is(err, task.ErrPermanentTaskFailure) {
		t.Fatalf("Handle() error = %v, want PermanentError for broken JSON", err)
	}
}

// =============================================================================
// Test Infrastructure
// =============================================================================

// netDNSError 模拟 net.Error — DNS 解析失败
type netDNSError struct {
	err error
}

func (e *netDNSError) Error() string   { return e.err.Error() }
func (e *netDNSError) Temporary() bool { return true }
func (e *netDNSError) Timeout() bool   { return false }

// silentLogger 实现 port.Logger，测试中静默忽略
type silentLogger struct{}

func (silentLogger) Debug(string, ...port.Field) {}
func (silentLogger) Info(string, ...port.Field)  {}
func (silentLogger) Warn(string, ...port.Field)  {}
func (silentLogger) Error(string, ...port.Field) {}

// 编译期检查
var _ port.Logger = (*silentLogger)(nil)
