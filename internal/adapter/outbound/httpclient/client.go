package httpclient

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
)

// maxResponseBodyBytes 截断响应体到 1MB，避免对端返回超大 payload 耗尽内存。
const maxResponseBodyBytes = 1 * 1024 * 1024

// Client 是 HTTPClient 端口的 net/http 适配器实现。
// 从 config.HTTPOutbound.Timeout 构造 http.Client；Post 发 POST 请求，截断响应体。
//
// SSRF 防护不在此实现 — Handler 在调用端口前先用 Domain.SSRFCheck 拦截。
type Client struct {
	http *http.Client
}

// NewClient 创建 HTTP 出站适配器；timeout 默认 30s（由 config.HTTPOutbound.Timeout 传入）。
func NewClient(timeout time.Duration) *Client {
	return &Client{
		http: &http.Client{
			Timeout: timeout,
		},
	}
}

// Post 向 url 发起 POST 请求；body 为 JSON 序列化结果，headers 原样传递。
// 返回 HTTPPostResult（状态码 + 截断后的响应体）和 error。
//
// 适配器只返回 error，不做 PermanentError 分类 — Handler 负责根据状态码决定：
// - 4xx（408/429 除外）→ Handler 转 PermanentError
// - 5xx / 408 / 429 → Handler 转可恢复 error（Asynq 重试）
func (c *Client) Post(ctx context.Context, url string, body []byte, headers map[string]string) (port.HTTPPostResult, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return port.HTTPPostResult{}, fmt.Errorf("http:post build request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	for key, value := range headers {
		req.Header.Set(key, value)
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return port.HTTPPostResult{}, fmt.Errorf("http:post do request: %w", err)
	}
	defer resp.Body.Close()

	// 截断响应体
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBodyBytes))
	if err != nil {
		return port.HTTPPostResult{}, fmt.Errorf("http:post read response body: %w", err)
	}

	return port.HTTPPostResult{
		StatusCode: resp.StatusCode,
		Body:       respBody,
	}, nil
}

// 编译期检查：Client 实现 port.HTTPClient
var _ port.HTTPClient = (*Client)(nil)

// 确保 config package 被引用（NewClient 签名用 timeout 而非 config struct，
// 但这里明确保留对 config 包的编译期依赖）
var _ = config.HTTPOutboundConfig{}
