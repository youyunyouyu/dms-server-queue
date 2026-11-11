package task

import (
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
)

// =============================================================================
// ValidateEmailPayload 测试
// =============================================================================

func TestValidateEmailPayload(t *testing.T) {
	tests := []struct {
		name    string
		payload EmailPayload
		wantErr bool
	}{
		{
			name:    "正常 payload 通过",
			payload: EmailPayload{BusinessID: "biz-001", To: []string{"a@b.com"}, TemplateID: "welcome"},
			wantErr: false,
		},
		{
			name:    "business_id 为空",
			payload: EmailPayload{To: []string{"a@b.com"}, TemplateID: "welcome"},
			wantErr: true,
		},
		{
			name:    "to 为空列表",
			payload: EmailPayload{BusinessID: "biz", To: []string{}, TemplateID: "welcome"},
			wantErr: true,
		},
		{
			name:    "to 含空字符串",
			payload: EmailPayload{BusinessID: "biz", To: []string{""}, TemplateID: "welcome"},
			wantErr: true,
		},
		{
			name:    "邮箱无 @",
			payload: EmailPayload{BusinessID: "biz", To: []string{"not-an-email"}, TemplateID: "welcome"},
			wantErr: true,
		},
		{
			name:    "邮箱 @ 后无域",
			payload: EmailPayload{BusinessID: "biz", To: []string{"a@"}, TemplateID: "welcome"},
			wantErr: true,
		},
		{
			name:    "邮箱无点",
			payload: EmailPayload{BusinessID: "biz", To: []string{"a@localhost"}, TemplateID: "welcome"},
			wantErr: true,
		},
		{
			name:    "邮箱本地部分空",
			payload: EmailPayload{BusinessID: "biz", To: []string{"@b.com"}, TemplateID: "welcome"},
			wantErr: true,
		},
		{
			name:    "邮箱含空格",
			payload: EmailPayload{BusinessID: "biz", To: []string{"a b@c.com"}, TemplateID: "welcome"},
			wantErr: true,
		},
		{
			name:    "template_id 为空",
			payload: EmailPayload{BusinessID: "biz", To: []string{"a@b.com"}},
			wantErr: true,
		},
		{
			name:    "多个收件人都合法",
			payload: EmailPayload{BusinessID: "biz", To: []string{"a@b.com", "c@d.com", "e@f.org"}, TemplateID: "t"},
			wantErr: false,
		},
		{
			name:    "vars 可选",
			payload: EmailPayload{BusinessID: "biz", To: []string{"a@b.com"}, TemplateID: "t", Vars: map[string]any{"name": "x"}},
			wantErr: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, _ := json.Marshal(tc.payload)
			err := ValidateEmailPayload(data)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ValidateEmailPayload() error = %v, wantErr %v", err, tc.wantErr)
			}
			if err != nil && !errors.Is(err, ErrPermanentTaskFailure) {
				t.Fatalf("ValidateEmailPayload() error = %v, want PermanentError", err)
			}
		})
	}
}

func TestValidateEmailPayloadInvalidJSON(t *testing.T) {
	err := ValidateEmailPayload(json.RawMessage("not-json"))
	if err == nil {
		t.Fatal("ValidateEmailPayload() error = nil, want error")
	}
	if !errors.Is(err, ErrPermanentTaskFailure) {
		t.Fatalf("ValidateEmailPayload() error = %v, want PermanentError", err)
	}
}

// =============================================================================
// ValidateHTTPPayload 测试
// =============================================================================

func TestValidateHTTPPayload(t *testing.T) {
	tests := []struct {
		name    string
		payload HTTPPayload
		wantErr bool
	}{
		{
			name:    "正常 payload 通过",
			payload: HTTPPayload{BusinessID: "biz-001", URL: "https://example.com/callback"},
			wantErr: false,
		},
		{
			name:    "business_id 为空",
			payload: HTTPPayload{URL: "https://example.com/callback"},
			wantErr: true,
		},
		{
			name:    "URL 为空",
			payload: HTTPPayload{BusinessID: "biz"},
			wantErr: true,
		},
		{
			name:    "URL 超长 >2048 字节",
			payload: HTTPPayload{BusinessID: "biz", URL: "https://example.com/" + strings.Repeat("a", 2100)},
			wantErr: true,
		},
		{
			name:    "body 可选",
			payload: HTTPPayload{BusinessID: "biz", URL: "https://x.com", Body: map[string]any{"k": "v"}},
			wantErr: false,
		},
		{
			name:    "headers 可选",
			payload: HTTPPayload{BusinessID: "biz", URL: "https://x.com", Headers: map[string]string{"X-Custom": "y"}},
			wantErr: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			data, _ := json.Marshal(tc.payload)
			err := ValidateHTTPPayload(data)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ValidateHTTPPayload() error = %v, wantErr %v", err, tc.wantErr)
			}
			if err != nil && !errors.Is(err, ErrPermanentTaskFailure) {
				t.Fatalf("ValidateHTTPPayload() error = %v, want PermanentError", err)
			}
		})
	}
}

func TestValidateHTTPPayloadInvalidJSON(t *testing.T) {
	err := ValidateHTTPPayload(json.RawMessage("not-json"))
	if err == nil {
		t.Fatal("ValidateHTTPPayload() error = nil, want error")
	}
	if !errors.Is(err, ErrPermanentTaskFailure) {
		t.Fatalf("ValidateHTTPPayload() error = %v, want PermanentError", err)
	}
}

// =============================================================================
// SSRFCheck 测试
// =============================================================================

func TestSSRFCheckSchemeWhitelist(t *testing.T) {
	tests := []struct {
		name      string
		url       string
		schemes   []string
		blacklist []string
	}{
		{name: "ftp scheme 被拒绝", url: "ftp://example.com/file", schemes: nil, blacklist: nil},
		{name: "file scheme 被拒绝", url: "file:///etc/passwd", schemes: nil, blacklist: nil},
		{name: "自定义白名单不含 http", url: "http://example.com/", schemes: []string{"https"}, blacklist: nil},
		{name: "无 scheme", url: "example.com/path", schemes: nil, blacklist: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := SSRFCheck(tc.url, tc.schemes, tc.blacklist)
			if err == nil {
				t.Fatal("SSRFCheck() error = nil, want error")
			}
			// scheme 问题属于永久错误
			if !errors.Is(err, ErrPermanentTaskFailure) {
				t.Fatalf("SSRFCheck() error = %v, want PermanentError", err)
			}
		})
	}
}

func TestSSRFCheckLocalhostRejected(t *testing.T) {
	// localhost 字符串别名直接在 isLocalhost 层拦截
	tests := []string{
		"http://localhost/admin",
		"https://localhost.localdomain/x",
	}

	for _, u := range tests {
		t.Run(u, func(t *testing.T) {
			err := SSRFCheck(u, nil, nil)
			if err == nil {
				t.Fatalf("SSRFCheck(%q) error = nil, want PermanentError", u)
			}
			if !errors.Is(err, ErrPermanentTaskFailure) {
				t.Fatalf("SSRFCheck(%q) error = %v, want PermanentError", u, err)
			}
			if !strings.Contains(err.Error(), "localhost") {
				t.Fatalf("SSRFCheck(%q) error = %q, want mention 'localhost'", u, err.Error())
			}
		})
	}
}

func TestSSRFCheckIPBlacklist(t *testing.T) {
	// 用 IP 形式的 URL — DNS 解析会直接返回该 IP，不依赖外网
	tests := []struct {
		name string
		url  string
	}{
		{name: "127.0.0.1 loopback", url: "http://127.0.0.1/admin"},
		{name: "10.x.x.x 私网", url: "http://10.0.0.1/internal"},
		{name: "172.16.x.x 私网", url: "http://172.16.0.1/internal"},
		{name: "192.168.x.x 私网", url: "http://192.168.1.1/internal"},
		{name: "169.254.x.x link-local", url: "http://169.254.169.254/latest/meta-data"},
		{name: "0.0.0.0", url: "http://0.0.0.0/admin"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := SSRFCheck(tc.url, nil, nil)
			if err == nil {
				t.Fatalf("SSRFCheck(%q) error = nil, want PermanentError", tc.url)
			}
			if !errors.Is(err, ErrPermanentTaskFailure) {
				t.Fatalf("SSRFCheck(%q) error = %v, want PermanentError", tc.url, err)
			}
		})
	}
}

func TestSSRFCheckIPv6Blacklist(t *testing.T) {
	tests := []struct {
		name string
		ip   string
	}{
		{name: "::1 loopback", ip: "::1"},
		{name: ":: unspecified", ip: "::"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// SSRFCheck 里 isLocalhost 不识别 IPv6 loopback 字符串（"::1" 不在 switch 里），
			// 所以走到 DNS 解析 → 返回 IP → 命中 IPv6 黑名单。
			u := "http://[" + tc.ip + "]/admin"
			err := SSRFCheck(u, nil, nil)
			if err == nil {
				t.Fatalf("SSRFCheck(%q) error = nil, want PermanentError", u)
			}
			if !errors.Is(err, ErrPermanentTaskFailure) {
				t.Fatalf("SSRFCheck(%q) error = %v, want PermanentError", u, err)
			}
		})
	}
}

func TestSSRFCheckCustomBlacklist(t *testing.T) {
	// 自定义黑名单覆盖默认值
	customBlacklist := []string{"203.0.113.0/24"} // RFC 5737 TEST-NET-3
	err := SSRFCheck("http://203.0.113.50/evil", nil, customBlacklist)
	if err == nil {
		t.Fatal("SSRFCheck() error = nil, want PermanentError for custom blacklist hit")
	}
	if !errors.Is(err, ErrPermanentTaskFailure) {
		t.Fatalf("SSRFCheck() error = %v, want PermanentError", err)
	}
}

func TestSSRFCheckValidIPPasses(t *testing.T) {
	// 66.249.66.1 — Google 公网 IP（不在黑名单里）
	// DNS 解析直接返回该 IP
	err := SSRFCheck("https://66.249.66.1/search", nil, nil)
	if err != nil {
		// 在 offline / 严格网络限制环境中 DNS 可能失败 — 但 IP 形式的 net.LookupIP 应该直接返回
		t.Fatalf("SSRFCheck() error = %v, want nil for public IP", err)
	}
}

func TestSSRFCheckURLParseError(t *testing.T) {
	// url.Parse 对某些畸形字符串仍返回对象但可能 host 为空
	err := SSRFCheck("://missing-scheme", nil, nil)
	if err == nil {
		t.Fatal("SSRFCheck() error = nil, want PermanentError")
	}
}

// =============================================================================
// 辅助函数测试
// =============================================================================

func TestIsLocalhost(t *testing.T) {
	tests := []struct {
		host string
		want bool
	}{
		{"localhost", true},
		{"LOCALHOST", true},
		{"localhost.localdomain", true},
		{"ip6-localhost", true},
		{"ip6-loopback", true},
		{"127.0.0.1", false}, // isLocalhost 只识别字符串别名，不识别 IP 形式
		{"example.com", false},
		{"", false},
	}

	for _, tc := range tests {
		t.Run(tc.host, func(t *testing.T) {
			if got := isLocalhost(tc.host); got != tc.want {
				t.Fatalf("isLocalhost(%q) = %v, want %v", tc.host, got, tc.want)
			}
		})
	}
}

func TestIpHitBlacklist(t *testing.T) {
	tests := []struct {
		name      string
		ip        string
		blacklist []string
		want      bool
	}{
		{"命中 CIDR 127.0.0.0/8", "127.0.0.1", []string{"127.0.0.0/8"}, true},
		{"命中 CIDR 10.0.0.0/8", "10.1.2.3", []string{"10.0.0.0/8"}, true},
		{"不命中", "8.8.8.8", []string{"127.0.0.0/8"}, false},
		{"纯 IP 匹配", "1.2.3.4", []string{"1.2.3.4"}, true},
		{"无效 CIDR 忽略", "8.8.8.8", []string{"not-a-cidr"}, false},
		{"空黑名单不命中", "127.0.0.1", []string{}, false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ip := net.ParseIP(tc.ip)
			if ip == nil {
				t.Fatalf("ParseIP(%q) returned nil", tc.ip)
			}
			if got := ipHitBlacklist(ip, tc.blacklist); got != tc.want {
				t.Fatalf("ipHitBlacklist(%q, %v) = %v, want %v", tc.ip, tc.blacklist, got, tc.want)
			}
		})
	}
}

func TestContains(t *testing.T) {
	if contains([]string{"a", "b", "c"}, "b") != true {
		t.Fatal("contains() = false, want true")
	}
	if contains([]string{"a", "b"}, "x") != false {
		t.Fatal("contains() = true, want false")
	}
	if contains(nil, "a") != false {
		t.Fatal("contains(nil, ...) = true, want false")
	}
}
