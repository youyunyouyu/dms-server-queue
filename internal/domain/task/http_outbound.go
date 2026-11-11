package task

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
)

// TypeEmailSend 是电子邮件出站任务的稳定类型名。
const TypeEmailSend Type = "email:send"

// TypeHTTPPost 是 HTTP 回调出站任务的稳定类型名。
const TypeHTTPPost Type = "http:post"

// EmailPayload 是 email:send 任务的 data schema；Handler 消费时先 Unmarshal 再校验必填字段。
//
// Must not contain: SMTP 凭据（username/password）、密码/token/证件号等敏感值。
type EmailPayload struct {
	BusinessID string         `json:"business_id"`
	To         []string       `json:"to"`
	TemplateID string         `json:"template_id"`
	Vars       map[string]any `json:"vars,omitempty"`
}

// ValidateEmailPayload 校验 email:send 任务的载荷；Gateway 投递时由 Registry.ValidatePayload 调用。
// 业务错误返回 PermanentError（SkipRetry 直达 dead），不做可恢复分类。
func ValidateEmailPayload(data json.RawMessage) error {
	var p EmailPayload
	if err := json.Unmarshal(data, &p); err != nil {
		return NewPermanent(fmt.Errorf("%w: email:send payload must be valid JSON: %w", ErrInvalidPayload, err))
	}
	if strings.TrimSpace(p.BusinessID) == "" {
		return NewPermanent(fmt.Errorf("%w: email:send business_id is required", ErrInvalidPayload))
	}
	if len(p.To) == 0 {
		return NewPermanent(fmt.Errorf("%w: email:send to must not be empty", ErrInvalidPayload))
	}
	for i, addr := range p.To {
		if !isValidEmailAddress(addr) {
			return NewPermanent(fmt.Errorf("%w: email:send to[%d] %q is not a valid email address", ErrInvalidPayload, i, addr))
		}
	}
	if strings.TrimSpace(p.TemplateID) == "" {
		return NewPermanent(fmt.Errorf("%w: email:send template_id is required", ErrInvalidPayload))
	}
	return nil
}

// isValidEmailAddress 做保守的邮箱格式校验 — 不为 RFC 5322 完备实现，
// 只覆盖"本地@域"基本形态：本地部分至少 1 字符、含 @、域含点。
func isValidEmailAddress(addr string) bool {
	a := strings.TrimSpace(addr)
	if a == "" || strings.ContainsAny(a, " \t\n\r") {
		return false
	}
	at := strings.LastIndex(a, "@")
	if at <= 0 || at == len(a)-1 {
		return false
	}
	local := a[:at]
	domain := a[at+1:]
	if local == "" {
		return false
	}
	if !strings.Contains(domain, ".") {
		return false
	}
	return true
}

// HTTPPayload 是 http:post 任务的 data schema。
//
// Must not contain: Authorization/Cookie 之外的敏感值（token/password 入 headers 但 Handler 层负责日志脱敏）；
// url 必须 http:// 或 https://；业务幂等由 Handler + BusinessIdempotency 端口处理。
type HTTPPayload struct {
	BusinessID string            `json:"business_id"`
	URL        string            `json:"url"`
	Body       map[string]any    `json:"body,omitempty"`
	Headers    map[string]string `json:"headers,omitempty"`
}

// ValidateHTTPPayload 校验 http:post 任务的载荷；Gateway 投递时由 Registry.ValidatePayload 调用。
// 业务错误返回 PermanentError（SkipRetry 直达 dead）。
// Scheme 白名单 + SSRF 黑名单校验只在 Handler 层执行（因为需要 DNS 解析，开销大）；
// 此处只做轻量格式校验。
func ValidateHTTPPayload(data json.RawMessage) error {
	var p HTTPPayload
	if err := json.Unmarshal(data, &p); err != nil {
		return NewPermanent(fmt.Errorf("%w: http:post payload must be valid JSON: %w", ErrInvalidPayload, err))
	}
	if strings.TrimSpace(p.BusinessID) == "" {
		return NewPermanent(fmt.Errorf("%w: http:post business_id is required", ErrInvalidPayload))
	}
	if strings.TrimSpace(p.URL) == "" {
		return NewPermanent(fmt.Errorf("%w: http:post url is required", ErrInvalidPayload))
	}
	if len(p.URL) > 2048 {
		return NewPermanent(fmt.Errorf("%w: http:post url exceeds 2048 bytes, got %d", ErrInvalidPayload, len(p.URL)))
	}
	return nil
}

// SSRF 黑名单 — PRD §11 明确禁止的内网段与 loopback。
// 同时覆盖 IPv4 与 IPv6；Handler 调用 SSRFCheck 时会 DNS 解析 host 并对所有返回 IP 逐一匹配。
var defaultSSRFBlacklist = []string{
	// IPv4
	"127.0.0.0/8",
	"10.0.0.0/8",
	"172.16.0.0/12",
	"192.168.0.0/16",
	"169.254.0.0/16",
	"0.0.0.0/8",
	// IPv6
	"::1/128",
	"fc00::/7",  // ULA
	"fe80::/10", // link-local
	"::/128",    // unspecified
}

// SSRFCheck 校验 http:post 目标 URL 是否通过 scheme 白名单 + SSRF 黑名单。
// schemes 为空时取默认 http+https；blacklist 为空时使用 defaultSSRFBlacklist。
//
// 返回 PermanentError 表示命中 SSRF（安全风险，必须阻断、不重试）；
// 返回普通 error 表示 DNS 解析失败（可恢复，Handler 可转为可重试）。
func SSRFCheck(rawURL string, schemes []string, blacklist []string) error {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return NewPermanent(fmt.Errorf("http:post url parse failed: %w", err))
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme == "" {
		return NewPermanent(errors.New("http:post url missing scheme"))
	}
	allowed := schemes
	if len(allowed) == 0 {
		allowed = []string{"http", "https"}
	}
	if !contains(allowed, scheme) {
		return NewPermanent(fmt.Errorf("http:post url scheme %q not allowed (allowed: %s)", scheme, strings.Join(allowed, ",")))
	}

	host := u.Hostname()
	if host == "" {
		return NewPermanent(errors.New("http:post url missing host"))
	}

	// 显式拒绝 localhost（即使 host 里写的是 localhost 字符串，DNS 解析后会回落到 127.0.0.1；
	// 这里加一层提前拒绝，避免 DNS lookup 开销）。
	if isLocalhost(host) {
		return NewPermanent(fmt.Errorf("http:post url host %q is on SSRF blacklist (localhost)", host))
	}

	// DNS 解析 host，逐一检查 IP 是否命中黑名单。
	// Go 1.27 的 net.LookupIP 是单参数版本（内部使用默认 context）。
	ips, err := net.LookupIP(host)
	if err != nil {
		// DNS 解析失败由 Handler 层转为可恢复 error（指数退避重试）；此处返回普通 error。
		return fmt.Errorf("http:post DNS lookup for %q failed: %w", host, err)
	}

	effectiveBlacklist := blacklist
	if len(effectiveBlacklist) == 0 {
		effectiveBlacklist = defaultSSRFBlacklist
	}

	for _, ip := range ips {
		if ipHitBlacklist(ip, effectiveBlacklist) {
			return NewPermanent(fmt.Errorf("http:post url %q resolves to %s which is on SSRF blacklist", rawURL, ip))
		}
	}
	return nil
}

// contains 判断字符串切片是否包含指定值。
func contains(slice []string, value string) bool {
	for _, s := range slice {
		if s == value {
			return true
		}
	}
	return false
}

// isLocalhost 判断 host 字符串是否为 localhost 系列别名（小写比较）。
func isLocalhost(host string) bool {
	h := strings.ToLower(host)
	switch h {
	case "localhost", "localhost.localdomain", "ip6-localhost", "ip6-loopback":
		return true
	}
	return false
}

// ipHitBlacklist 判断 ip 是否命中 blacklist（CIDR 格式或纯 IP）。
func ipHitBlacklist(ip net.IP, blacklist []string) bool {
	for _, entry := range blacklist {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		if !strings.Contains(entry, "/") {
			// 纯 IP 匹配
			if parsed := net.ParseIP(entry); parsed != nil && parsed.Equal(ip) {
				return true
			}
			continue
		}
		// CIDR 匹配
		_, cidr, err := net.ParseCIDR(entry)
		if err != nil {
			continue
		}
		if cidr.Contains(ip) {
			return true
		}
	}
	return false
}
