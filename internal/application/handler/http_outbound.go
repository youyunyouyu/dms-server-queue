// Package handler 按任务类型提供业务处理器。
// 本包属于 Application 层：只依赖 Domain（task）与端口接口，不能 import Asynq/Gin/go-redis/net/http 等具体框架。
// Handler 在 Composition Root（cmd/dms-queue/main.go）装配时通过 Registry.RegisterHandler 注入到对应任务类型定义。
package handler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
	"time"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/domain/task"
)

// HTTPPostHandler 是 http:post 的业务处理器：参数校验 → SSRF 防护 → 幂等 → HTTP POST → 错误分类。
//
// 错误分类（对齐 PermanentError 定义）：
//
//	SSRF 命中（scheme/localhost/IP 黑名单）→ PermanentError（安全风险，必须阻断）
//	HTTP 4xx（408/429 除外）→ PermanentError（对端明确拒绝，重试无意义）
//	HTTP 5xx / 408 / 429 → 普通 error（Asynq 指数退避重试）
//	DNS/TLS/连接超时 → 普通 error（可恢复）
type HTTPPostHandler struct {
	httpClient        port.HTTPClient
	bizIdemp          port.BusinessIdempotency
	idempTTL          time.Duration
	allowedURLSchemes []string
	ssrfBlacklist     []string
	logger            port.Logger
}

// NewHTTPPostHandler 创建 HTTPPostHandler — Composition Root 装配时调用。
func NewHTTPPostHandler(
	httpClient port.HTTPClient,
	bizIdemp port.BusinessIdempotency,
	idempTTL time.Duration,
	allowedURLSchemes []string,
	ssrfBlacklist []string,
	logger port.Logger,
) *HTTPPostHandler {
	return &HTTPPostHandler{
		httpClient:        httpClient,
		bizIdemp:          bizIdemp,
		idempTTL:          idempTTL,
		allowedURLSchemes: allowedURLSchemes,
		ssrfBlacklist:     ssrfBlacklist,
		logger:            logger,
	}
}

// Handle 符合 task.TaskHandler 签名 — 参数校验 → SSRF → 幂等 → HTTP POST → 错误分类。
func (h *HTTPPostHandler) Handle(ctx context.Context, envelope task.Envelope) error {
	// 1. Unmarshal payload
	var payload task.HTTPPayload
	if err := json.Unmarshal(envelope.Data, &payload); err != nil {
		return task.NewPermanent(fmt.Errorf("http:post decode payload: %w", err))
	}

	// 2. 参数校验（Domain 层）— 必须在 SSRF 和幂等之前
	if err := task.ValidateHTTPPayload(envelope.Data); err != nil {
		return err // 已包装 PermanentError
	}

	// 3. SSRF 防护（Domain 层 SSRFCheck）— 安全校验永远最先执行
	//    返回 PermanentError（命中黑名单/非法 scheme）或普通 error（DNS 解析失败 → 可恢复）
	if err := task.SSRFCheck(payload.URL, h.allowedURLSchemes, h.ssrfBlacklist); err != nil {
		return err
	}

	// 4. 业务幂等检查 — business_id 重复消费直接跳过
	saved, err := h.bizIdemp.Mark(ctx, payload.BusinessID, h.idempTTL)
	if err != nil {
		h.logger.Warn("http:post business idempotency check failed",
			port.F("business_id", payload.BusinessID),
			port.F("error", err),
		)
		return fmt.Errorf("http:post idempotency mark failed: %w", err)
	}
	if !saved {
		h.logger.Info("http:post duplicate skipped (business_id already processed)",
			port.F("business_id", payload.BusinessID),
			port.F("correlation_id", envelope.CorrelationID),
		)
		return nil
	}

	// 5. HTTP POST
	bodyBytes, _ := json.Marshal(payload.Body) // body 为 nil 时 Marshal 返回 null JSON
	h.logger.Info("http:post start",
		port.F("business_id", payload.BusinessID),
		port.F("url", sanitizeURL(payload.URL)),
		port.F("headers_count", len(payload.Headers)),
		port.F("correlation_id", envelope.CorrelationID),
	)

	result, err := h.httpClient.Post(ctx, payload.URL, bodyBytes, sanitizeHeaders(payload.Headers))
	if err != nil {
		return h.classifyNetworkError(err)
	}

	// 6. 按状态码分类
	if result.StatusCode >= 400 {
		return h.classifyHTTPError(result.StatusCode, payload.URL)
	}

	h.logger.Info("http:post success",
		port.F("business_id", payload.BusinessID),
		port.F("status_code", result.StatusCode),
		port.F("correlation_id", envelope.CorrelationID),
	)
	return nil
}

// classifyHTTPError 根据 HTTP 状态码判断 PermanentError（4xx 非 408/429）或可恢复 error（5xx/408/429）。
func (h *HTTPPostHandler) classifyHTTPError(statusCode int, url string) error {
	if statusCode == 408 || statusCode == 429 {
		return fmt.Errorf("http:post to %s returned %d (retryable)", sanitizeURL(url), statusCode)
	}
	if statusCode >= 400 && statusCode < 500 {
		return task.NewPermanent(fmt.Errorf("http:post to %s returned %d (permanent)", sanitizeURL(url), statusCode))
	}
	return fmt.Errorf("http:post to %s returned %d (retryable)", sanitizeURL(url), statusCode)
}

// classifyNetworkError 将网络错误分类为可恢复。
func (h *HTTPPostHandler) classifyNetworkError(err error) error {
	var netErr net.Error
	if errors.As(err, &netErr) {
		return fmt.Errorf("http:post network error: %w", err)
	}
	return fmt.Errorf("http:post request failed: %w", err)
}

// sanitizeURL 脱敏 URL 中的敏感 query 参数（token/secret/key/access_token/api_key）。
// 用 net/url 解析后逐参数替换，避免正则或字符串替换的边界问题。
func sanitizeURL(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil {
		// URL 解析失败 — 原样返回（SSRFCheck 会在更早阶段拒绝非法 URL）
		return rawURL
	}

	sensitiveParams := map[string]bool{
		"token":        true,
		"secret":       true,
		"key":          true,
		"access_token": true,
		"api_key":      true,
	}

	q := u.Query()
	for key := range q {
		if sensitiveParams[strings.ToLower(key)] {
			q.Set(key, "***")
		}
	}
	u.RawQuery = q.Encode()
	return u.String()
}

// sanitizeHeaders 脱敏敏感 headers（Authorization/Cookie/X-API-Key）。
func sanitizeHeaders(headers map[string]string) map[string]string {
	if headers == nil {
		return nil
	}
	sanitized := make(map[string]string, len(headers))
	for k, v := range headers {
		switch strings.ToLower(k) {
		case "authorization", "cookie", "x-api-key":
			sanitized[k] = "***"
		default:
			sanitized[k] = v
		}
	}
	return sanitized
}
