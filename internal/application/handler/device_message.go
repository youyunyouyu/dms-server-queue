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
	"time"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/domain/task"
)

// PHPSuccessResponse 是 PHP 内部 API 成功时的响应体。
// code=0 表示成功，data.event_id 回显处理的事件 ID。
type PHPSuccessResponse struct {
	Code int    `json:"code"`
	Msg  string `json:"message"`
	Data struct {
		EventID   string `json:"event_id"`
		Processed bool   `json:"processed"`
	} `json:"data"`
}

// DeviceMessageHandler 是 device:message 的业务处理器。
// 流程：解码 → 校验 → 幂等 → PHP API 调用 → 错误分类。
//
// 安全约束：
//   - PHP endpoint/path 完全来自配置，不从 payload 读取（SSRF 防护）
//   - event_id 作为幂等键，防止重复业务处理
//
// 错误分类：
//   - PHP 返回 code!=0 （业务拒绝）→ PermanentError（跳过重试）
//   - HTTP 4xx （对端拒绝，408/429 除外）→ PermanentError
//   - HTTP 5xx / 408 / 429 → 普通 error（Asynq 指数退避重试）
//   - DNS/TLS/连接超时 → 普通 error（可恢复）
type DeviceMessageHandler struct {
	httpClient  port.HTTPClient
	bizIdemp    port.BusinessIdempotency
	idempTTL    time.Duration
	phpEndpoint string
	phpPath     string
	logger      port.Logger
}

// NewDeviceMessageHandler 创建 DeviceMessageHandler — Composition Root 装配时调用。
func NewDeviceMessageHandler(
	httpClient port.HTTPClient,
	bizIdemp port.BusinessIdempotency,
	idempTTL time.Duration,
	phpEndpoint string,
	phpPath string,
	logger port.Logger,
) *DeviceMessageHandler {
	return &DeviceMessageHandler{
		httpClient:  httpClient,
		bizIdemp:    bizIdemp,
		idempTTL:    idempTTL,
		phpEndpoint: phpEndpoint,
		phpPath:     phpPath,
		logger:      logger,
	}
}

// Handle 符合 task.TaskHandler 签名 — 解码 → 校验 → 幂等 → PHP API 调用 → 错误分类。
func (h *DeviceMessageHandler) Handle(ctx context.Context, envelope task.Envelope) error {
	// 1. 解码 Payload
	var payload task.DeviceMessagePayload
	if err := json.Unmarshal(envelope.Data, &payload); err != nil {
		return task.NewPermanent(fmt.Errorf("device:message decode payload: %w", err))
	}

	// 2. 参数校验（Domain 层 ValidateDeviceMessagePayload）
	if err := task.ValidateDeviceMessagePayload(envelope.Data); err != nil {
		return err // 已包装 PermanentError
	}

	// 3. 业务幂等检查 — event_id 去重，已处理则跳过
	saved, err := h.bizIdemp.Mark(ctx, payload.EventID, h.idempTTL)
	if err != nil {
		h.logger.Warn("device:message business idempotency check failed",
			port.F("event_id", payload.EventID),
			port.F("error", err),
		)
		return fmt.Errorf("device:message idempotency mark failed: %w", err)
	}
	if !saved {
		h.logger.Info("device:message duplicate skipped (event_id already processed)",
			port.F("event_id", payload.EventID),
			port.F("device_id", payload.DeviceID),
			port.F("producer_id", envelope.ProducerID),
			port.F("correlation_id", envelope.CorrelationID),
		)
		return nil
	}

	// 4. 构造 PHP 请求体并调用
	phpBodyBytes, err := h.buildPHPRequestBody(payload)
	if err != nil {
		return task.NewPermanent(fmt.Errorf("device:message build php request body: %w", err))
	}

	phpURL := h.phpEndpoint + h.phpPath

	h.logger.Info("device:message calling php api",
		port.F("event_id", payload.EventID),
		port.F("device_id", payload.DeviceID),
		port.F("connection_id", payload.ConnectionID),
		port.F("message_type", payload.MessageType),
		port.F("producer_id", envelope.ProducerID),
		port.F("correlation_id", envelope.CorrelationID),
		port.F("php_url", phpURL),
		port.F("stage", "call_php"),
	)

	result, err := h.httpClient.Post(ctx, phpURL, phpBodyBytes, nil)
	if err != nil {
		return h.classifyNetworkError(err)
	}

	// 5. HTTP 状态码分类
	if result.StatusCode >= 400 {
		return h.classifyHTTPError(result.StatusCode, phpURL)
	}

	// 6. 解析 PHP 业务响应
	var phpResp PHPSuccessResponse
	if len(result.Body) > 0 {
		if err := json.Unmarshal(result.Body, &phpResp); err != nil {
			// PHP 返回了非 JSON 响应体，按可恢复错误处理（可能是临时故障）
			h.logger.Warn("device:message php response decode failed",
				port.F("event_id", payload.EventID),
				port.F("status_code", result.StatusCode),
				port.F("body_preview", truncateBody(string(result.Body), 200)),
			)
			return fmt.Errorf("device:message php response decode failed: %w", err)
		}
	}

	// 业务 code!=0 → 永久业务错误（PHP 明确拒绝，重试无意义）
	if phpResp.Code != 0 {
		h.logger.Warn("device:message php business error",
			port.F("event_id", payload.EventID),
			port.F("device_id", payload.DeviceID),
			port.F("php_code", phpResp.Code),
			port.F("php_message", phpResp.Msg),
		)
		return task.NewPermanent(fmt.Errorf("device:message php business error code=%d msg=%s", phpResp.Code, phpResp.Msg))
	}

	h.logger.Info("device:message success",
		port.F("event_id", payload.EventID),
		port.F("device_id", payload.DeviceID),
		port.F("message_type", payload.MessageType),
		port.F("producer_id", envelope.ProducerID),
		port.F("correlation_id", envelope.CorrelationID),
		port.F("stage", "completed"),
		port.F("status", "success"),
	)
	return nil
}

// buildPHPRequestBody 构造成 PHP 内部 API 期望的 JSON 请求体。
func (h *DeviceMessageHandler) buildPHPRequestBody(payload task.DeviceMessagePayload) ([]byte, error) {
	reqBody := struct {
		EventID      string          `json:"event_id"`
		DeviceID     string          `json:"device_id"`
		ConnectionID string          `json:"connection_id"`
		MessageType  int             `json:"message_type"`
		Payload      json.RawMessage `json:"payload"`
	}{
		EventID:      payload.EventID,
		DeviceID:     payload.DeviceID,
		ConnectionID: payload.ConnectionID,
		MessageType:  payload.MessageType,
		Payload:      payload.Payload,
	}
	return json.Marshal(reqBody)
}

// classifyHTTPError 根据 HTTP 状态码判断 PermanentError（4xx 非 408/429）或可恢复 error（5xx/408/429）。
func (h *DeviceMessageHandler) classifyHTTPError(statusCode int, url string) error {
	if statusCode == 408 || statusCode == 429 {
		return fmt.Errorf("device:message php api %s returned %d (retryable)", url, statusCode)
	}
	if statusCode >= 400 && statusCode < 500 {
		return task.NewPermanent(fmt.Errorf("device:message php api %s returned %d (permanent)", url, statusCode))
	}
	return fmt.Errorf("device:message php api %s returned %d (retryable)", url, statusCode)
}

// classifyNetworkError 将网络错误分类为可恢复。
func (h *DeviceMessageHandler) classifyNetworkError(err error) error {
	var netErr net.Error
	if errors.As(err, &netErr) {
		return fmt.Errorf("device:message network error: %w", err)
	}
	return fmt.Errorf("device:message php api request failed: %w", err)
}

// truncateBody 截断响应体预览到指定长度，避免日志输出过长。
func truncateBody(body string, maxLen int) string {
	if len(body) <= maxLen {
		return body
	}
	return body[:maxLen] + "..."
}
