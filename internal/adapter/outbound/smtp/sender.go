package smtp

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"html/template"
	"net"
	"net/smtp"
	"path/filepath"
	"strings"
	"time"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
)

// Client 是 SMTPSender 端口的 net/smtp 适配器实现。
// 从 config.Email 读取连接参数与模板目录，SendTemplate 负责模板加载渲染 + SMTP 发送。
//
// 错误分类策略：适配器只返回 error（不包装 PermanentError），Handler 根据错误类型决定分类。
// - net.Dial timeout / EOF / connection reset → 普通 error（Handler 转可恢复重试）
// - smtp.Auth fail → 普通 error（Handler 当前倾向转 PermanentError，避免空转）
// - smtp.SendMail 对端拒绝 → 普通 error（Handler 转可恢复）
// - 模板文件不存在 / 渲染失败 → 普通 error（Handler 转 PermanentError，因为是业务输入错）
type Client struct {
	host        string
	port        int
	username    string
	password    string
	fromAddr    string
	templateDir string
	timeout     time.Duration
	// ssl 为 true 时使用隐式 TLS（SMTPS，典型 465）；否则明文连接后按需 STARTTLS（典型 587）。
	ssl bool
}

// NewClient 创建 SMTP 适配器实例；凭据不进入进程日志，由 Handler 层负责脱敏。
func NewClient(cfg config.EmailConfig) *Client {
	return &Client{
		host:        cfg.Host,
		port:        cfg.Port,
		username:    cfg.Username,
		password:    cfg.Password,
		fromAddr:    cfg.FromAddr,
		templateDir: cfg.TemplateDir,
		timeout:     10 * time.Second, // SMTP 连接超时固定 10s；EmailConfig 没有暴露 timeout
		ssl:         cfg.SSL,
	}
}

// SendTemplate 渲染 templateID 对应 HTML 模板并向 to 列表中每个收件人独立发送一封邮件。
// vars 用于模板变量替换。适配器只负责发送，收件人格式校验在 Domain 层 ValidateEmailPayload 已完成。
func (c *Client) SendTemplate(ctx context.Context, to []string, templateID string, vars map[string]any) error {
	// 1. 加载并渲染模板（模板不存在是业务输入错，Handler 会转 PermanentError）
	tmplPath := filepath.Join(c.templateDir, templateID+".html")
	tmpl, err := template.ParseFiles(tmplPath)
	if err != nil {
		return fmt.Errorf("smtp: load template %q: %w", templateID, err)
	}

	var body bytes.Buffer
	if err := tmpl.Execute(&body, vars); err != nil {
		return fmt.Errorf("smtp: render template %q: %w", templateID, err)
	}

	// 2. 为每个收件人独立发送（一封邮件一个 Rcpt）
	var firstErr error
	for _, recipient := range to {
		if err := c.sendOne(ctx, recipient, body.Bytes()); err != nil {
			// 聚合多个收件人的错误：返回第一个错误，Handler 会决定是否重试
			if firstErr == nil {
				firstErr = fmt.Errorf("smtp: send to %q: %w", recipient, err)
			}
		}
	}
	return firstErr
}

// sendOne 向单个收件人发送一封 HTML 邮件；使用 net/smtp.SendMail 简化实现。
func (c *Client) sendOne(ctx context.Context, to string, htmlBody []byte) error {
	// 组装邮件 headers + body
	msg := c.buildMessage(to, htmlBody)

	addr := net.JoinHostPort(c.host, fmt.Sprintf("%d", c.port))

	// 用 context 控制超时：SendMail 不接受 ctx，所以用 Dialer。
	conn, err := c.dial(ctx, addr)
	if err != nil {
		return fmt.Errorf("dial %s: %w", addr, err)
	}
	defer conn.Close()

	client, err := smtp.NewClient(conn, c.host)
	if err != nil {
		return fmt.Errorf("smtp new client: %w", err)
	}
	defer client.Quit() //nolint:errcheck

	// 明文连接才需要 STARTTLS 升级；SSL 模式下连接建立时已经是 TLS，不能再次升级。
	if !c.ssl {
		if ok, _ := client.Extension("STARTTLS"); ok {
			if err := client.StartTLS(&tls.Config{ServerName: c.host, MinVersion: tls.VersionTLS12}); err != nil {
				return fmt.Errorf("smtp starttls: %w", err)
			}
		}
	}

	// AUTH — 只在配置了 username 时使用
	if c.username != "" {
		auth := smtp.PlainAuth("", c.username, c.password, c.host)
		if err := client.Auth(auth); err != nil {
			return fmt.Errorf("smtp auth: %w", err)
		}
	}

	// MAIL FROM
	if err := client.Mail(c.fromAddr); err != nil {
		return fmt.Errorf("smtp mail from: %w", err)
	}
	// RCPT TO
	if err := client.Rcpt(to); err != nil {
		return fmt.Errorf("smtp rcpt to %q: %w", to, err)
	}
	// DATA
	wc, err := client.Data()
	if err != nil {
		return fmt.Errorf("smtp data: %w", err)
	}
	if _, err := wc.Write(msg); err != nil {
		return fmt.Errorf("smtp write message: %w", err)
	}
	if err := wc.Close(); err != nil {
		return fmt.Errorf("smtp close data: %w", err)
	}

	// RSET 让连接可复用（虽然每次发送新连接）
	_ = client.Reset()
	return nil
}

// dial 建立到 SMTP 服务器的 TCP 连接。
// ssl 为 true 时使用隐式 TLS（SMTPS，典型端口 465）：握手在建立连接时完成；
// ssl 为 false 时先建立明文连接，由 sendOne 在服务器声明支持时再 STARTTLS（典型端口 587）。
func (c *Client) dial(ctx context.Context, addr string) (net.Conn, error) {
	dialer := &net.Dialer{Timeout: c.timeout}
	if !c.ssl {
		return dialer.DialContext(ctx, "tcp", addr)
	}

	tlsDialer := &tls.Dialer{
		NetDialer: dialer,
		Config:    &tls.Config{ServerName: c.host, MinVersion: tls.VersionTLS12},
	}
	return tlsDialer.DialContext(ctx, "tcp", addr)
}

// buildMessage 组装 RFC 2822 邮件：headers + HTML body。
func (c *Client) buildMessage(to string, htmlBody []byte) []byte {
	var buf bytes.Buffer
	buf.WriteString(fmt.Sprintf("From: %s\r\n", c.fromAddr))
	buf.WriteString(fmt.Sprintf("To: %s\r\n", to))
	buf.WriteString("Content-Type: text/html; charset=\"UTF-8\"\r\n")
	buf.WriteString("MIME-Version: 1.0\r\n")
	buf.WriteString(fmt.Sprintf("Date: %s\r\n", time.Now().Format(time.RFC822Z)))
	buf.WriteString("Subject: \r\n")
	buf.WriteString("\r\n")
	buf.Write(htmlBody)
	return buf.Bytes()
}

// 编译期检查：Client 实现 port.SMTPSender
var _ port.SMTPSender = (*Client)(nil)

// IsAuthError 判断 err 是否为 SMTP 认证失败 — Handler 据此决定转 PermanentError 还是可恢复。
func IsAuthError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "auth") ||
		strings.Contains(msg, "authentication") ||
		strings.Contains(msg, "auth failed") ||
		strings.Contains(msg, "invalid credentials")
}

// IsTemplateError 判断 err 是否为模板加载/渲染失败 — Handler 转 PermanentError。
func IsTemplateError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "template") ||
		strings.Contains(msg, "parsefiles") ||
		strings.Contains(msg, "execute") ||
		errors.Is(err, context.DeadlineExceeded) == false && strings.Contains(msg, "no such file")
}
