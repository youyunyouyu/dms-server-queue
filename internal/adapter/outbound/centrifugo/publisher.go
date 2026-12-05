// Package centrifugooutbound 实现 Centrifugo HTTP API Publish 出站适配器。
// 属于六边形架构的 Outbound Adapter，实现 port.CentrifugoPublisher 端口。
package centrifugooutbound

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"dms-server-queue/internal/application/port"
)

// publisherBody 是 Centrifugo /api/publish 期望的请求体格式。
type publisherBody struct {
	Channel string          `json:"channel"`
	Data    json.RawMessage `json:"data"`
}

// Publisher 用 net/http 实现 Centrifugo HTTP API /api/publish。
// HTTPEndpoint 和 APIKey 完全来自配置——不从消息 payload 读取（SSRF 防护）。
type Publisher struct {
	httpClient   *http.Client
	httpEndpoint string // Centrifugo HTTP API 基础地址，如 "http://centrifugo:8000"
	apiKey       string // Admin API Key，敏感值，绝不进入日志
}

// NewPublisher 创建 Publisher。
// httpEndpoint 为 Centrifugo HTTP API 基础地址（不含 /api/publish 后缀）；
// apiKey 为 Admin API Key（敏感值）；timeout 为 HTTP 请求超时。
func NewPublisher(httpEndpoint, apiKey string, timeout time.Duration) *Publisher {
	return &Publisher{
		httpClient: &http.Client{
			Timeout: timeout,
		},
		httpEndpoint: strings.TrimRight(httpEndpoint, "/"),
		apiKey:       apiKey,
	}
}

// Publish 实现 port.CentrifugoPublisher。
// POST {http_endpoint}/api/publish，Header 带 X-API-Key 和 Content-Type: application/json。
// 响应码非 200-299 返回 error（含状态码和响应体预览）。
func (p *Publisher) Publish(ctx context.Context, channel string, data []byte) error {
	body := publisherBody{
		Channel: channel,
		Data:    data,
	}
	bodyBytes, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("centrifugo publish marshal body: %w", err)
	}

	reqURL := p.httpEndpoint + "/api/publish"

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, reqURL, bytes.NewReader(bodyBytes))
	if err != nil {
		return fmt.Errorf("centrifugo publish build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-API-Key", p.apiKey)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("centrifugo publish request failed: %w", err)
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	// 非 2xx → 返回 error，带响应体预览帮助排查
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("centrifugo publish returned %d: %s", resp.StatusCode, truncateBody(string(respBody), 200))
}

// 确保 Publisher 实现了 port.CentrifugoPublisher。
var _ port.CentrifugoPublisher = (*Publisher)(nil)

// truncateBody 截断响应体预览到指定长度。
func truncateBody(body string, maxLen int) string {
	if len(body) <= maxLen {
		return body
	}
	return body[:maxLen] + "..."
}
