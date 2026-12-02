package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"
)

// mysqlSection 是任务历史旁路库的测试基线；整节移除用于验证「缺失即禁用历史」。
const mysqlSection = `mysql:
  host: mysql.example.internal
  port: 3306
  database: dms_queue
  username: dms_queue
  password: change-me
  max_open_conns: 10
  max_idle_conns: 5
  conn_max_lifetime: 1h
  write_timeout: 2s
  retention: 2160h
  cleanup_interval: 24h
  cleanup_batch_size: 1000
`

// centrifugoSection 是 Centrifugo Consumer 的测试基线；覆盖自动订阅频道列表与重连配置。
const centrifugoSection = `centrifugo:
  enabled: true
  endpoint: "ws://centrifugo.example.internal:8000/connection/websocket"
  channels:
    - "$device:events"
  token: "secret-connection-token"
  reconnect:
    enabled: true
    initial_delay: 1s
    max_delay: 30s
`

// validYAML 是测试基线配置，各用例只替换需要验证的字段。
// email 和 http_outbound 节是 Epic 4 新增的出站配置，parseEmailConfig 要求 host + from_addr 必填。
// mysql 节是任务历史旁路配置，缺失时历史禁用但不影响 Load。
const validYAML = `app:
  name: dms-server-queue
  environment: test
  log_level: info
redis:
  addr: 127.0.0.1:6379
  username: ""
  password: secret
  db: 5
gateway:
  listen_addr: 127.0.0.1:8080
  max_payload_bytes: 1048576
  auth:
    producers:
      - id: php-dms-server
        key_sha256: 1052530431d0d8b11a30423283e093fe532f1500e1131663d67941b9861137c4
        active: true
worker:
  concurrency: 10
  shutdown_timeout: 30s
  default_queue: default
queues:
  critical: 6
  default: 3
  low: 1
email:
  host: smtp.example.internal
  port: 587
  username: ""
  password: ""
  from_addr: noreply@example.internal
  template_dir: templates/email
  idempotency_ttl: 24h
  ssl: false
http_outbound:
  timeout: 30s
  allowed_schemes:
    - http
    - https
  ssrf_blacklist: []
  idempotency_ttl: 24h
` + mysqlSection

// writeConfig 把 YAML 内容写入临时文件并返回路径。
func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config file: %v", err)
	}
	return path
}

func TestLoadFromFile(t *testing.T) {
	cfg, err := Load(writeConfig(t, validYAML))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.Redis.Addr != "127.0.0.1:6379" {
		t.Fatalf("Redis.Addr = %q, want 127.0.0.1:6379", cfg.Redis.Addr)
	}
	if cfg.Redis.DB != 5 {
		t.Fatalf("Redis.DB = %d, want 5", cfg.Redis.DB)
	}
	if cfg.Redis.Password != "secret" {
		t.Fatalf("Redis.Password = %q, want secret", cfg.Redis.Password)
	}
	if cfg.Gateway.ListenAddr != "127.0.0.1:8080" {
		t.Fatalf("Gateway.ListenAddr = %q, want 127.0.0.1:8080", cfg.Gateway.ListenAddr)
	}
	if cfg.Concurrency != 10 {
		t.Fatalf("Concurrency = %d, want 10", cfg.Concurrency)
	}
	if cfg.ShutdownTimeout != 30*time.Second {
		t.Fatalf("ShutdownTimeout = %v, want 30s", cfg.ShutdownTimeout)
	}
	if cfg.DefaultQueue != "default" {
		t.Fatalf("DefaultQueue = %q, want default", cfg.DefaultQueue)
	}
	if cfg.LogLevel != zapcore.InfoLevel {
		t.Fatalf("LogLevel = %v, want info", cfg.LogLevel)
	}
	if len(cfg.Queues) != 3 || cfg.Queues["critical"] != 6 {
		t.Fatalf("Queues = %v, want critical=6 default=3 low=1", cfg.Queues)
	}
	if len(cfg.Gateway.Auth.Producers) != 1 {
		t.Fatalf("Gateway.Auth.Producers len = %d, want 1", len(cfg.Gateway.Auth.Producers))
	}
	producer := cfg.Gateway.Auth.Producers[0]
	if producer.ID != "php-dms-server" || !producer.Active {
		t.Fatalf("producer = %+v, want id=php-dms-server active=true", producer)
	}
	if cfg.Gateway.MaxPayloadBytes != 1048576 {
		t.Fatalf("Gateway.MaxPayloadBytes = %d, want 1048576", cfg.Gateway.MaxPayloadBytes)
	}
	if cfg.Gateway.RateLimit.RPS != 100 || cfg.Gateway.RateLimit.Burst != 100 {
		t.Fatalf("Gateway.RateLimit = %+v, want rps=100 burst=100", cfg.Gateway.RateLimit)
	}
	if cfg.Gateway.Idempotency.TTL != 5*time.Minute {
		t.Fatalf("Gateway.Idempotency.TTL = %v, want default 5m", cfg.Gateway.Idempotency.TTL)
	}
	if !cfg.MySQL.Enabled {
		t.Fatal("MySQL.Enabled = false, want true when mysql section is present")
	}
	if cfg.MySQL.Host != "mysql.example.internal" || cfg.MySQL.Port != 3306 || cfg.MySQL.Database != "dms_queue" {
		t.Fatalf("MySQL = %+v, want host=mysql.example.internal port=3306 database=dms_queue", cfg.MySQL)
	}
	if cfg.MySQL.Username != "dms_queue" || cfg.MySQL.Password != "change-me" {
		t.Fatalf("MySQL credentials = %q/%q, want dms_queue/change-me", cfg.MySQL.Username, cfg.MySQL.Password)
	}
	if cfg.MySQL.MaxOpenConns != 10 || cfg.MySQL.MaxIdleConns != 5 {
		t.Fatalf("MySQL pool = %d/%d, want 10/5", cfg.MySQL.MaxOpenConns, cfg.MySQL.MaxIdleConns)
	}
	if cfg.MySQL.ConnMaxLifetime != time.Hour || cfg.MySQL.WriteTimeout != 2*time.Second {
		t.Fatalf("MySQL durations = %v/%v, want 1h/2s", cfg.MySQL.ConnMaxLifetime, cfg.MySQL.WriteTimeout)
	}
	if cfg.MySQL.Retention != 2160*time.Hour {
		t.Fatalf("MySQL.Retention = %v, want 2160h", cfg.MySQL.Retention)
	}
	if cfg.MySQL.CleanupInterval != 24*time.Hour {
		t.Fatalf("MySQL.CleanupInterval = %v, want 24h", cfg.MySQL.CleanupInterval)
	}
	if cfg.MySQL.CleanupBatchSize != 1000 {
		t.Fatalf("MySQL.CleanupBatchSize = %d, want 1000", cfg.MySQL.CleanupBatchSize)
	}
}

func TestLoadAppliesDefaults(t *testing.T) {
	content := strings.Replace(validYAML, "  log_level: info\n", "", 1)
	content = strings.Replace(content, "  shutdown_timeout: 30s\n", "", 1)
	content = strings.Replace(content, "  default_queue: default\n", "", 1)
	content = strings.Replace(content, "  listen_addr: 127.0.0.1:8080\n", "", 1)

	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.LogLevel != zapcore.InfoLevel {
		t.Fatalf("LogLevel = %v, want info", cfg.LogLevel)
	}
	if cfg.ShutdownTimeout != 30*time.Second {
		t.Fatalf("ShutdownTimeout = %v, want 30s", cfg.ShutdownTimeout)
	}
	if cfg.DefaultQueue != "default" {
		t.Fatalf("DefaultQueue = %q, want default", cfg.DefaultQueue)
	}
	if cfg.Gateway.ListenAddr != "127.0.0.1:8080" {
		t.Fatalf("Gateway.ListenAddr = %q, want default 127.0.0.1:8080", cfg.Gateway.ListenAddr)
	}
	if cfg.Gateway.RateLimit.RPS != 100 || cfg.Gateway.RateLimit.Burst != 100 {
		t.Fatalf("Gateway.RateLimit = %+v, want defaults rps=100 burst=100", cfg.Gateway.RateLimit)
	}
	if cfg.Gateway.Idempotency.TTL != 5*time.Minute {
		t.Fatalf("Gateway.Idempotency.TTL = %v, want default 5m", cfg.Gateway.Idempotency.TTL)
	}
}

// TestLoadRateLimit 覆盖自定义配额与 burst 缺省回落到 rps。
func TestLoadRateLimit(t *testing.T) {
	tests := []struct {
		name      string
		block     string
		wantRPS   int
		wantBurst int
	}{
		{name: "默认值", block: "", wantRPS: 100, wantBurst: 100},
		{name: "自定义 rps 与 burst", block: "  rate_limit:\n    rps: 20\n    burst: 40\n", wantRPS: 20, wantBurst: 40},
		{name: "仅配置 rps 时 burst 等于 rps", block: "  rate_limit:\n    rps: 20\n", wantRPS: 20, wantBurst: 20},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			content := strings.Replace(validYAML, "gateway:\n", "gateway:\n"+testCase.block, 1)
			cfg, err := Load(writeConfig(t, content))
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Gateway.RateLimit.RPS != testCase.wantRPS || cfg.Gateway.RateLimit.Burst != testCase.wantBurst {
				t.Fatalf("Gateway.RateLimit = %+v, want rps=%d burst=%d", cfg.Gateway.RateLimit, testCase.wantRPS, testCase.wantBurst)
			}
		})
	}
}

// TestLoadIdempotencyTTL 覆盖默认窗口与自定义窗口。
func TestLoadIdempotencyTTL(t *testing.T) {
	tests := []struct {
		name    string
		block   string
		wantTTL time.Duration
	}{
		{name: "默认 5m", block: "", wantTTL: 5 * time.Minute},
		{name: "自定义 2m", block: "  idempotency:\n    ttl: 2m\n", wantTTL: 2 * time.Minute},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			content := strings.Replace(validYAML, "gateway:\n", "gateway:\n"+testCase.block, 1)
			cfg, err := Load(writeConfig(t, content))
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Gateway.Idempotency.TTL != testCase.wantTTL {
				t.Fatalf("Gateway.Idempotency.TTL = %v, want %v", cfg.Gateway.Idempotency.TTL, testCase.wantTTL)
			}
		})
	}
}

// TestLoadRejectsInvalidIdempotencyTTL 确保非法窗口在启动阶段被拒绝。
func TestLoadRejectsInvalidIdempotencyTTL(t *testing.T) {
	blocks := []string{
		"  idempotency:\n    ttl: not-a-duration\n",
		"  idempotency:\n    ttl: -1m\n",
	}

	for _, block := range blocks {
		content := strings.Replace(validYAML, "gateway:\n", "gateway:\n"+block, 1)
		_, err := Load(writeConfig(t, content))
		if err == nil {
			t.Fatalf("Load() error = nil, want error for block %q", block)
		}
		if !strings.Contains(err.Error(), "gateway.idempotency.ttl") {
			t.Fatalf("Load() error = %q, want it to mention gateway.idempotency.ttl", err)
		}
	}
}

// TestLoadRejectsNegativeRateLimit 确保负数配额在启动阶段被拒绝。
func TestLoadRejectsNegativeRateLimit(t *testing.T) {
	blocks := []string{
		"  rate_limit:\n    rps: -1\n",
		"  rate_limit:\n    burst: -1\n",
	}

	for _, block := range blocks {
		content := strings.Replace(validYAML, "gateway:\n", "gateway:\n"+block, 1)
		_, err := Load(writeConfig(t, content))
		if err == nil {
			t.Fatalf("Load() error = nil, want error for block %q", block)
		}
		if !strings.Contains(err.Error(), "gateway.rate_limit") {
			t.Fatalf("Load() error = %q, want it to mention gateway.rate_limit", err)
		}
	}
}

func TestLoadMissingFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "not-exist.yaml")

	_, err := Load(path)
	if err == nil {
		t.Fatal("Load() error = nil, want error")
	}
	if !strings.Contains(err.Error(), "open config file") || !strings.Contains(err.Error(), path) {
		t.Fatalf("Load() error = %q, want it to contain the config path", err)
	}
}

func TestLoadRejectsUnknownField(t *testing.T) {
	content := validYAML + "extra: true\n"

	_, err := Load(writeConfig(t, content))
	if err == nil {
		t.Fatal("Load() error = nil, want error for unknown field")
	}
	if !strings.Contains(err.Error(), "parse config file") {
		t.Fatalf("Load() error = %q, want a parse error", err)
	}
}

func TestLoadInvalidValues(t *testing.T) {
	tests := []struct {
		name    string
		old     string
		new     string
		wantKey string
	}{
		{name: "empty redis addr", old: "addr: 127.0.0.1:6379", new: `addr: ""`, wantKey: "redis.addr"},
		{name: "redis db out of range", old: "db: 5", new: "db: 16", wantKey: "redis.db"},
		{name: "concurrency zero", old: "concurrency: 10", new: "concurrency: 0", wantKey: "worker.concurrency"},
		{name: "invalid shutdown duration", old: "shutdown_timeout: 30s", new: "shutdown_timeout: 30", wantKey: "worker.shutdown_timeout"},
		{name: "zero shutdown duration", old: "shutdown_timeout: 30s", new: "shutdown_timeout: 0s", wantKey: "worker.shutdown_timeout"},
		{name: "log level trace", old: "log_level: info", new: "log_level: trace", wantKey: "app.log_level"},
		{name: "unknown default queue", old: "default_queue: default", new: "default_queue: unknown", wantKey: "worker.default_queue"},
		{name: "zero queue weight", old: "default: 3", new: "default: 0", wantKey: "queues.default"},
		{name: "empty queues", old: "queues:\n  critical: 6\n  default: 3\n  low: 1\n", new: "queues: {}\n", wantKey: "queues"},
		{name: "listen addr without port", old: "listen_addr: 127.0.0.1:8080", new: `listen_addr: "8080"`, wantKey: "gateway.listen_addr"},
		{name: "listen addr port out of range", old: "listen_addr: 127.0.0.1:8080", new: "listen_addr: 127.0.0.1:70000", wantKey: "gateway.listen_addr"},
		{name: "listen addr non-numeric port", old: "listen_addr: 127.0.0.1:8080", new: "listen_addr: 127.0.0.1:http", wantKey: "gateway.listen_addr"},
		{name: "empty producer id", old: "id: php-dms-server", new: `id: ""`, wantKey: "producers[0].id"},
		{name: "producer key too short", old: "key_sha256: 1052530431d0d8b11a30423283e093fe532f1500e1131663d67941b9861137c4", new: "key_sha256: deadbeef", wantKey: "key_sha256"},
		{name: "producer key uppercase", old: "key_sha256: 1052530431d0d8b11a30423283e093fe532f1500e1131663d67941b9861137c4", new: "key_sha256: 1052530431D0D8B11A30423283E093FE532F1500E1131663D67941B9861137C4", wantKey: "key_sha256"},
		{name: "no active producer", old: "active: true", new: "active: false", wantKey: "at least one active"},
		{name: "mysql missing host", old: "  host: mysql.example.internal", new: `  host: ""`, wantKey: "mysql.host"},
		{name: "mysql missing database", old: "  database: dms_queue", new: `  database: ""`, wantKey: "mysql.database"},
		{name: "mysql missing username", old: "  username: dms_queue", new: `  username: ""`, wantKey: "mysql.username"},
		{name: "mysql port out of range", old: "  port: 3306", new: "  port: 70000", wantKey: "mysql.port"},
		{name: "mysql negative max open conns", old: "  max_open_conns: 10", new: "  max_open_conns: -1", wantKey: "mysql.max_open_conns"},
		{name: "mysql negative max idle conns", old: "  max_idle_conns: 5", new: "  max_idle_conns: -1", wantKey: "mysql.max_idle_conns"},
		{name: "mysql invalid conn max lifetime", old: "  conn_max_lifetime: 1h", new: "  conn_max_lifetime: 1", wantKey: "mysql.conn_max_lifetime"},
		{name: "mysql zero conn max lifetime", old: "  conn_max_lifetime: 1h", new: "  conn_max_lifetime: 0s", wantKey: "mysql.conn_max_lifetime"},
		{name: "mysql invalid write timeout", old: "  write_timeout: 2s", new: "  write_timeout: quickly", wantKey: "mysql.write_timeout"},
		{name: "mysql zero write timeout", old: "  write_timeout: 2s", new: "  write_timeout: 0s", wantKey: "mysql.write_timeout"},
		{name: "mysql invalid retention", old: "  retention: 2160h", new: "  retention: 90", wantKey: "mysql.retention"},
		{name: "mysql zero retention", old: "  retention: 2160h", new: "  retention: 0s", wantKey: "mysql.retention"},
		{name: "mysql invalid cleanup interval", old: "  cleanup_interval: 24h", new: "  cleanup_interval: daily", wantKey: "mysql.cleanup_interval"},
		{name: "mysql zero cleanup interval", old: "  cleanup_interval: 24h", new: "  cleanup_interval: 0s", wantKey: "mysql.cleanup_interval"},
		{name: "mysql negative cleanup batch size", old: "  cleanup_batch_size: 1000", new: "  cleanup_batch_size: -1", wantKey: "mysql.cleanup_batch_size"},
		{name: "mysql zero cleanup batch size", old: "  cleanup_batch_size: 1000", new: "  cleanup_batch_size: 0", wantKey: "mysql.cleanup_batch_size"},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			content := strings.Replace(validYAML, testCase.old, testCase.new, 1)

			_, err := Load(writeConfig(t, content))
			if err == nil {
				t.Fatalf("Load() error = nil, want error containing %s", testCase.wantKey)
			}
			if !strings.Contains(err.Error(), testCase.wantKey) {
				t.Fatalf("Load() error = %q, want it to contain %q", err, testCase.wantKey)
			}
		})
	}
}

// TestLoadRejectsDuplicateProducerKey 确保重复 key_sha256 在启动阶段即被拒绝。
func TestLoadRejectsDuplicateProducerKey(t *testing.T) {
	content := strings.Replace(validYAML, `    producers:
      - id: php-dms-server
        key_sha256: 1052530431d0d8b11a30423283e093fe532f1500e1131663d67941b9861137c4
        active: true
`, `    producers:
      - id: php-dms-server
        key_sha256: 1052530431d0d8b11a30423283e093fe532f1500e1131663d67941b9861137c4
        active: true
      - id: another-producer
        key_sha256: 1052530431d0d8b11a30423283e093fe532f1500e1131663d67941b9861137c4
        active: true
`, 1)

	_, err := Load(writeConfig(t, content))
	if err == nil {
		t.Fatal("Load() error = nil, want error for duplicate key_sha256")
	}
	if !strings.Contains(err.Error(), "key_sha256") || !strings.Contains(err.Error(), "unique") {
		t.Fatalf("Load() error = %q, want it to mention duplicate key_sha256", err)
	}
}

// TestLoadExampleConfig 确保仓库内的配置模板始终可被加载。
func TestLoadExampleConfig(t *testing.T) {
	if _, err := Load(filepath.Join("..", "..", "configs", "config.example.yaml")); err != nil {
		t.Fatalf("Load(config.example.yaml) error = %v", err)
	}
}

// TestLoadEmailSSL 确保 email.ssl 能正确解析，区分隐式 TLS（465）与 STARTTLS（587）。
func TestLoadEmailSSL(t *testing.T) {
	cases := []struct {
		name    string
		sslLine string
		want    bool
	}{
		{name: "ssl true", sslLine: "  ssl: true\n", want: true},
		{name: "ssl false", sslLine: "  ssl: false\n", want: false},
		{name: "ssl omitted", sslLine: "", want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			content := strings.Replace(validYAML, "  ssl: false\n", tc.sslLine, 1)

			cfg, err := Load(writeConfig(t, content))
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Email.SSL != tc.want {
				t.Fatalf("Email.SSL = %v, want %v", cfg.Email.SSL, tc.want)
			}
		})
	}
}

// TestLoadMySQLDefaults 确保 mysql 节省略可选字段时回落到文档化默认值。
func TestLoadMySQLDefaults(t *testing.T) {
	content := validYAML
	for _, line := range []string{
		"  port: 3306\n",
		"  max_open_conns: 10\n",
		"  max_idle_conns: 5\n",
		"  conn_max_lifetime: 1h\n",
		"  write_timeout: 2s\n",
		"  retention: 2160h\n",
		"  cleanup_interval: 24h\n",
		"  cleanup_batch_size: 1000\n",
	} {
		content = strings.Replace(content, line, "", 1)
	}

	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !cfg.MySQL.Enabled {
		t.Fatal("MySQL.Enabled = false, want true")
	}
	if cfg.MySQL.Port != 3306 {
		t.Fatalf("MySQL.Port = %d, want default 3306", cfg.MySQL.Port)
	}
	if cfg.MySQL.MaxOpenConns != 10 || cfg.MySQL.MaxIdleConns != 5 {
		t.Fatalf("MySQL pool = %d/%d, want defaults 10/5", cfg.MySQL.MaxOpenConns, cfg.MySQL.MaxIdleConns)
	}
	if cfg.MySQL.ConnMaxLifetime != time.Hour {
		t.Fatalf("MySQL.ConnMaxLifetime = %v, want default 1h", cfg.MySQL.ConnMaxLifetime)
	}
	if cfg.MySQL.WriteTimeout != 2*time.Second {
		t.Fatalf("MySQL.WriteTimeout = %v, want default 2s", cfg.MySQL.WriteTimeout)
	}
	if cfg.MySQL.Retention != 2160*time.Hour {
		t.Fatalf("MySQL.Retention = %v, want default 2160h", cfg.MySQL.Retention)
	}
	if cfg.MySQL.CleanupInterval != 24*time.Hour {
		t.Fatalf("MySQL.CleanupInterval = %v, want default 24h", cfg.MySQL.CleanupInterval)
	}
	if cfg.MySQL.CleanupBatchSize != 1000 {
		t.Fatalf("MySQL.CleanupBatchSize = %d, want default 1000", cfg.MySQL.CleanupBatchSize)
	}
}

// TestLoadWithoutMySQLSectionDisablesHistory 确保「整节缺失」不是配置错误：
// 历史写入禁用（Enabled=false），进程仍可正常启动。
func TestLoadWithoutMySQLSectionDisablesHistory(t *testing.T) {
	content := strings.Replace(validYAML, mysqlSection, "", 1)

	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load() error = %v, want nil when mysql section is absent", err)
	}
	if cfg.MySQL.Enabled {
		t.Fatal("MySQL.Enabled = true, want false when mysql section is absent")
	}
	if cfg.MySQL.Host != "" || cfg.MySQL.Port != 0 {
		t.Fatalf("MySQL = %+v, want zero value when section is absent", cfg.MySQL)
	}
}

// TestLoadMySQLCleanupValues 覆盖历史保留窗口、清理间隔与批量大小的自定义值。
func TestLoadMySQLCleanupValues(t *testing.T) {
	content := validYAML
	content = strings.Replace(content, "  retention: 2160h\n", "  retention: 168h\n", 1)
	content = strings.Replace(content, "  cleanup_interval: 24h\n", "  cleanup_interval: 6h\n", 1)
	content = strings.Replace(content, "  cleanup_batch_size: 1000\n", "  cleanup_batch_size: 200\n", 1)

	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.MySQL.Retention != 168*time.Hour {
		t.Fatalf("MySQL.Retention = %v, want 168h", cfg.MySQL.Retention)
	}
	if cfg.MySQL.CleanupInterval != 6*time.Hour {
		t.Fatalf("MySQL.CleanupInterval = %v, want 6h", cfg.MySQL.CleanupInterval)
	}
	if cfg.MySQL.CleanupBatchSize != 200 {
		t.Fatalf("MySQL.CleanupBatchSize = %d, want 200", cfg.MySQL.CleanupBatchSize)
	}
}

// TestLoadCentrifugoChannelsDefault 确保 channels 省略时回退默认汇总频道。
func TestLoadCentrifugoChannelsDefault(t *testing.T) {
	content := validYAML + `
centrifugo:
  enabled: true
  endpoint: "ws://centrifugo.example.internal:8000/connection/websocket"
  token: "tok"
`

	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if !cfg.Centrifugo.Enabled {
		t.Fatal("Centrifugo.Enabled = false, want true")
	}
	if len(cfg.Centrifugo.Channels) != 1 || cfg.Centrifugo.Channels[0] != "$device:events" {
		t.Fatalf("Centrifugo.Channels = %v, want [\"$device:events\"]", cfg.Centrifugo.Channels)
	}
}

// TestLoadCentrifugoChannelsCustomAndDedup 确保自定义频道列表去空串、去重并保持顺序。
func TestLoadCentrifugoChannelsCustomAndDedup(t *testing.T) {
	content := validYAML + `
centrifugo:
  enabled: true
  endpoint: "ws://centrifugo.example.internal:8000/connection/websocket"
  channels:
    - "  "
    - "$device:events"
    - "$device:events"
    - "$device:status"
  token: "tok"
`

	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	want := []string{"$device:events", "$device:status"}
	if len(cfg.Centrifugo.Channels) != len(want) {
		t.Fatalf("Centrifugo.Channels = %v, want %v", cfg.Centrifugo.Channels, want)
	}
	for i, ch := range want {
		if cfg.Centrifugo.Channels[i] != ch {
			t.Fatalf("Centrifugo.Channels[%d] = %q, want %q (full=%v)", i, cfg.Centrifugo.Channels[i], ch, cfg.Centrifugo.Channels)
		}
	}
}

// TestLoadCentrifugoDisabled 确保 enabled=false 时 Consumer 禁用且不校验 endpoint。
func TestLoadCentrifugoDisabled(t *testing.T) {
	content := validYAML + `
centrifugo:
  enabled: false
`

	cfg, err := Load(writeConfig(t, content))
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.Centrifugo.Enabled {
		t.Fatal("Centrifugo.Enabled = true, want false")
	}
}

// TestLoadCentrifugoMissingEndpoint 确保启用时 endpoint 必填。
func TestLoadCentrifugoMissingEndpoint(t *testing.T) {
	content := validYAML + `
centrifugo:
  enabled: true
  token: "tok"
`

	_, err := Load(writeConfig(t, content))
	if err == nil {
		t.Fatal("Load() error = nil, want error for missing endpoint")
	}
	if !strings.Contains(err.Error(), "centrifugo.endpoint") {
		t.Fatalf("Load() error = %q, want it to mention centrifugo.endpoint", err)
	}
}

// TestLoadCentrifugoRejectsLegacyFields 锁定破坏性配置变更：旧的 channel / subscription_token
// 字段在严格模式下必须被拒绝，促使部署配置迁移到 channels + 连接令牌自动订阅。
func TestLoadCentrifugoRejectsLegacyFields(t *testing.T) {
	legacyBlocks := []string{
		"  channel: \"$device:events\"\n",
		"  subscription_token: \"sub\"\n",
	}

	for _, block := range legacyBlocks {
		content := validYAML + "\ncentrifugo:\n  enabled: true\n  endpoint: \"ws://x\"\n  token: \"tok\"\n" + block

		_, err := Load(writeConfig(t, content))
		if err == nil {
			t.Fatalf("Load() error = nil, want error for legacy block %q", block)
		}
	}
}
