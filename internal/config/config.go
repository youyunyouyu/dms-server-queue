package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/hibiken/asynq"
)

type Config struct {
	Redis           asynq.RedisClientOpt
	Concurrency     int
	Queues          map[string]int
	DefaultQueue    string
	PingMaxRetry    int
	ShutdownTimeout time.Duration
	LogLevel        slog.Level
}

func Load() (Config, error) {
	db, err := intEnv("REDIS_DB", 5)
	if err != nil {
		return Config{}, err
	}
	concurrency, err := intEnv("WORKER_CONCURRENCY", 10)
	if err != nil {
		return Config{}, err
	}
	retries, err := intEnv("PING_MAX_RETRY", 5)
	if err != nil {
		return Config{}, err
	}
	if db < 0 || db > 15 {
		return Config{}, fmt.Errorf("REDIS_DB must be between 0 and 15 for standalone Redis, got %d", db)
	}
	if concurrency < 1 {
		return Config{}, fmt.Errorf("WORKER_CONCURRENCY must be >= 1")
	}

	level := slog.LevelInfo
	switch strings.ToLower(env("LOG_LEVEL", "info")) {
	case "debug":
		level = slog.LevelDebug
	case "info":
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		return Config{}, fmt.Errorf("unsupported LOG_LEVEL %q", os.Getenv("LOG_LEVEL"))
	}

	return Config{
		Redis: asynq.RedisClientOpt{
			Addr:     env("REDIS_ADDR", "host.docker.internal:6379"),
			Username: os.Getenv("REDIS_USERNAME"),
			Password: os.Getenv("REDIS_PASSWORD"),
			DB:       db,
		},
		Concurrency:     concurrency,
		Queues:          map[string]int{"critical": 6, "default": 3, "low": 1},
		DefaultQueue:    env("DEFAULT_QUEUE", "default"),
		PingMaxRetry:    retries,
		ShutdownTimeout: 25 * time.Second,
		LogLevel:        level,
	}, nil
}

func env(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}

func intEnv(key string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer: %w", key, err)
	}
	return n, nil
}
