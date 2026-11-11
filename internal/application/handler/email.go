// Package handler 按任务类型提供业务处理器。
// 本包属于 Application 层：只依赖 Domain（task）与端口接口，不能 import Asynq/Gin/go-redis/net/smtp 等具体框架。
// Handler 在 Composition Root（cmd/dms-queue/main.go）装配时通过 Registry.RegisterHandler 注入到对应任务类型定义。
package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/domain/task"
)

// EmailHandler 是 email:send 的业务处理器：业务幂等 + payload 解析校验 + SMTP 发送。
//
// 错误分类（对齐 PermanentError 定义）：
//
//	SMTP dial timeout / DNS 失败 / 连接被拒 → 普通 error（Asynq 指数退避重试）
//	SMTP auth fail → PermanentError（避免凭据错空转，直达 dead）
//	收件人格式非法 → PermanentError（业务输入错，Domain 层 ValidateEmailPayload 已拦截）
//	模板不存在/渲染失败 → PermanentError（业务输入错）
//	SMTP 对端拒绝邮件 → 普通 error（Asynq 重试）
type EmailHandler struct {
	sender   port.SMTPSender
	bizIdemp port.BusinessIdempotency
	idempTTL time.Duration // 业务幂等窗口，默认 24h，由 config.Email.IdempotencyTTL 注入
	logger   port.Logger
}

// NewEmailHandler 创建 EmailHandler — Composition Root 装配时调用。
func NewEmailHandler(
	sender port.SMTPSender,
	bizIdemp port.BusinessIdempotency,
	idempTTL time.Duration,
	logger port.Logger,
) *EmailHandler {
	return &EmailHandler{
		sender:   sender,
		bizIdemp: bizIdemp,
		idempTTL: idempTTL,
		logger:   logger,
	}
}

// Handle 符合 task.TaskHandler 签名 — 业务幂等 → payload 校验 → SMTP 发送 → 错误分类。
func (h *EmailHandler) Handle(ctx context.Context, envelope task.Envelope) error {
	// 1. Unmarshal payload
	var payload task.EmailPayload
	if err := json.Unmarshal(envelope.Data, &payload); err != nil {
		return task.NewPermanent(fmt.Errorf("email:send decode payload: %w", err))
	}

	// 2. 先校验 payload — Domain 层 Registry.ValidatePayload 在 Gateway 投递时已校验；
	//    Handler 二次校验是防御性编程 — 万一 Worker 直接构造任务跳过了 Gateway。
	//    必须在幂等检查之前，避免无效 payload 占用幂等键。
	if err := task.ValidateEmailPayload(envelope.Data); err != nil {
		// ValidateEmailPayload 已经返回 PermanentError
		return err
	}

	// 3. 业务幂等检查 — business_id 重复消费直接跳过（SetNX 返回 false 说明已处理过）
	// Redis 故障 → 返回普通 error 让 Asynq 重试（避免幂等标记丢失）
	saved, err := h.bizIdemp.Mark(ctx, payload.BusinessID, h.idempTTL)
	if err != nil {
		h.logger.Warn("email:send business idempotency check failed",
			port.F("business_id", payload.BusinessID),
			port.F("error", err),
		)
		return fmt.Errorf("email:send idempotency mark failed: %w", err)
	}
	if !saved {
		h.logger.Info("email:send duplicate skipped (business_id already processed)",
			port.F("business_id", payload.BusinessID),
			port.F("correlation_id", envelope.CorrelationID),
		)
		return nil
	}

	// 4. SMTP 发送
	h.logger.Info("email:send start",
		port.F("business_id", payload.BusinessID),
		port.F("template_id", payload.TemplateID),
		port.F("to_count", len(payload.To)),
		port.F("correlation_id", envelope.CorrelationID),
	)
	if err := h.sender.SendTemplate(ctx, payload.To, payload.TemplateID, payload.Vars); err != nil {
		return h.classifyError(err, payload.TemplateID)
	}

	h.logger.Info("email:send success",
		port.F("business_id", payload.BusinessID),
		port.F("template_id", payload.TemplateID),
		port.F("correlation_id", envelope.CorrelationID),
	)
	return nil
}

// classifyError 根据 SMTP 错误性质分类为 PermanentError 或可恢复 error。
// - auth fail → PermanentError（凭据错不应靠重试解决）
// - 模板错误 → PermanentError（业务输入错）
// - DNS/网络错误 → 普通 error（可恢复）
// - 其他对端拒信 → 普通 error（可恢复）
func (h *EmailHandler) classifyError(err error, templateID string) error {
	msg := strings.ToLower(err.Error())

	// SMTP 认证失败 → PermanentError
	if strings.Contains(msg, "auth") || strings.Contains(msg, "authentication") {
		return task.NewPermanent(fmt.Errorf("email:send smtp auth failed (permanent): %w", err))
	}

	// 模板加载/渲染失败 → PermanentError
	if strings.Contains(msg, "template") || strings.Contains(msg, "parsefiles") || strings.Contains(msg, "execute") {
		return task.NewPermanent(fmt.Errorf("email:send template %q error (permanent): %w", templateID, err))
	}

	// 网络/DNS 错误 → 普通 error（Asynq 重试）
	var netErr net.Error
	if errors.As(err, &netErr) {
		return fmt.Errorf("email:send network error: %w", err)
	}

	// 默认：可恢复错误
	return fmt.Errorf("email:send smtp send failed: %w", err)
}
