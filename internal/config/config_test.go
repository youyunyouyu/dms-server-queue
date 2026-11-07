package config

import "testing"

func TestLoadDefaults(t *testing.T) {
	t.Setenv("REDIS_ADDR", "")
	t.Setenv("REDIS_DB", "")
	t.Setenv("WORKER_CONCURRENCY", "")
	t.Setenv("LOG_LEVEL", "")
	cfg, err := Load()
	if err != nil { t.Fatal(err) }
	if cfg.Redis.DB != 5 { t.Fatalf("DB = %d, want 5", cfg.Redis.DB) }
	if cfg.Concurrency != 10 { t.Fatalf("Concurrency = %d, want 10", cfg.Concurrency) }
	if cfg.Redis.Addr != "host.docker.internal:6379" { t.Fatalf("Redis address = %q", cfg.Redis.Addr) }
}
