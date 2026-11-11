// Package port 定义 application 层需要的外部能力端口接口；Domain 不知道这些端口的具体实现。
package port

import (
	"context"
	"time"
)

// SMTPSender 是 email:send Handler 需要的 SMTP 出站端口。
// 适配器层用 net/smtp 实现；Handler 调此端口发送模板邮件，凭据由 config.Email 提供（不进 payload）。
type SMTPSender interface {
	// SendTemplate 渲染 templateID 对应模板（模板目录由 config.Email.TemplateDir 提供），
	// 向 to 列表中每个收件人独立发送一封。vars 用于模板变量替换。
	// 返回 error：网络/认证失败 → Handler 转可恢复重试；收件人格式非法/模板不存在 → Handler 转 PermanentError。
	SendTemplate(ctx context.Context, to []string, templateID string, vars map[string]any) error
}

// HTTPPostResult 是 HTTPClient.Post 的结果：HTTP 状态码 + 响应体（截断到 MaxBodyBytes）。
type HTTPPostResult struct {
	StatusCode int
	Body       []byte
}

// HTTPClient 是 http:post Handler 需要的 HTTP 出站端口。
// 适配器层用 net/http 实现（timeout 由 config.HTTPOutbound.Timeout 提供）。
type HTTPClient interface {
	// Post 向 url 发起 POST 请求，body 为 JSON 序列化结果，headers 原样传递。
	// 返回 error：DNS/TLS/连接超时 → Handler 转可恢复重试；4xx（408/429 除外）→ Handler 转 PermanentError。
	// SSRF 校验不在端口实现里 — Handler 在调用端口前先用 Domain 层 SSRFCheck 拦截。
	Post(ctx context.Context, url string, body []byte, headers map[string]string) (HTTPPostResult, error)
}

// BusinessIdempotency 是业务幂等端口 — 同 business_id 重复消费时 Handler 只执行一次。
// Gateway 的 IdempotencyStore 是另一个端口（producer+task_type+key 维度）；
// BusinessIdempotency 只关心 business_id 维度。
type BusinessIdempotency interface {
	// Mark 尝试写入 business_id 键，成功返回 true（首次消费）；已存在返回 false（重复消费）。
	// TTL 由调用方提供（config.Email.IdempotencyTTL / config.HTTPOutbound.IdempotencyTTL）。
	// error 只用于 Redis 故障（Handler 转可恢复重试）。
	Mark(ctx context.Context, businessKey string, ttl time.Duration) (bool, error)
}
