package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap/zapcore"
)

// validYAML 是测试基线配置，各用例只替换需要验证的字段。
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
worker:
  concurrency: 10
  shutdown_timeout: 30s
  default_queue: default
queues:
  critical: 6
  default: 3
  low: 1
`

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
}

func TestLoadAppliesDefaults(t *testing.T) {
	content := strings.Replace(validYAML, "  log_level: info\n", "", 1)
	content = strings.Replace(content, "  shutdown_timeout: 30s\n", "", 1)
	content = strings.Replace(content, "  default_queue: default\n", "", 1)
	content = strings.Replace(content, "gateway:\n  listen_addr: 127.0.0.1:8080\n", "", 1)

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

// TestLoadExampleConfig 确保仓库内的配置模板始终可被加载。
func TestLoadExampleConfig(t *testing.T) {
	if _, err := Load(filepath.Join("..", "..", "configs", "config.example.yaml")); err != nil {
		t.Fatalf("Load(config.example.yaml) error = %v", err)
	}
}
