package config

import (
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/hibiken/asynq"
	"go.uber.org/zap/zapcore"
	"gopkg.in/yaml.v3"
)

// DefaultPath 是进程默认读取的配置文件路径，相对于启动时的工作目录。
const DefaultPath = "configs/config.yaml"

// 默认值遵循项目已确认的基线：优雅关闭 30s、默认队列 default、日志级别 info。
const (
	defaultQueue      = "default"
	defaultShutdown   = 30 * time.Second
	defaultLogLevel   = "info"
	defaultListenAddr = "127.0.0.1:8080"
)

// GatewayConfig 是 gateway 子命令的 HTTP 监听配置。
type GatewayConfig struct {
	ListenAddr string
}

// Config 是进程启动所需的强类型配置。
type Config struct {
	Redis           asynq.RedisClientOpt
	Gateway         GatewayConfig
	Concurrency     int
	Queues          map[string]int
	DefaultQueue    string
	ShutdownTimeout time.Duration
	LogLevel        zapcore.Level
}

// fileConfig 与 configs/config.yaml 的结构一一对应，只负责承载原始值。
type fileConfig struct {
	App struct {
		Name        string `yaml:"name"`
		Environment string `yaml:"environment"`
		LogLevel    string `yaml:"log_level"`
	} `yaml:"app"`
	Redis struct {
		Addr     string `yaml:"addr"`
		Username string `yaml:"username"`
		Password string `yaml:"password"`
		DB       int    `yaml:"db"`
	} `yaml:"redis"`
	Gateway struct {
		ListenAddr string `yaml:"listen_addr"`
	} `yaml:"gateway"`
	Worker struct {
		Concurrency     int    `yaml:"concurrency"`
		ShutdownTimeout string `yaml:"shutdown_timeout"`
		DefaultQueue    string `yaml:"default_queue"`
	} `yaml:"worker"`
	Queues map[string]int `yaml:"queues"`
}

// Load 读取并校验 YAML 配置文件；路径为空时使用 DefaultPath。
func Load(path string) (Config, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		path = DefaultPath
	}

	file, err := os.Open(path)
	if err != nil {
		return Config{}, fmt.Errorf("open config file %s: %w", path, err)
	}
	defer func() {
		_ = file.Close()
	}()

	var raw fileConfig
	decoder := yaml.NewDecoder(file)
	// 未知字段直接报错，避免拼写错误被静默忽略。
	decoder.KnownFields(true)
	if err := decoder.Decode(&raw); err != nil {
		return Config{}, fmt.Errorf("parse config file %s: %w", path, err)
	}

	return raw.toConfig()
}

// toConfig 把文件原始值转换为强类型配置并集中校验，错误信息必须包含配置项路径。
func (raw fileConfig) toConfig() (Config, error) {
	addr := strings.TrimSpace(raw.Redis.Addr)
	if addr == "" {
		return Config{}, fmt.Errorf("redis.addr must not be empty")
	}
	if raw.Redis.DB < 0 || raw.Redis.DB > 15 {
		return Config{}, fmt.Errorf("redis.db must be between 0 and 15 for standalone Redis, got %d", raw.Redis.DB)
	}

	concurrency := raw.Worker.Concurrency
	if concurrency < 1 {
		return Config{}, fmt.Errorf("worker.concurrency must be >= 1, got %d", concurrency)
	}

	shutdown, err := parseDuration(raw.Worker.ShutdownTimeout)
	if err != nil {
		return Config{}, err
	}

	level, err := parseLogLevel(raw.App.LogLevel)
	if err != nil {
		return Config{}, err
	}

	queues, err := parseQueues(raw.Queues)
	if err != nil {
		return Config{}, err
	}

	listenAddr, err := parseListenAddr(raw.Gateway.ListenAddr)
	if err != nil {
		return Config{}, err
	}

	defaultQueueName := strings.TrimSpace(raw.Worker.DefaultQueue)
	if defaultQueueName == "" {
		defaultQueueName = defaultQueue
	}
	if _, ok := queues[defaultQueueName]; !ok {
		return Config{}, fmt.Errorf("worker.default_queue %q must be one of the configured queues", defaultQueueName)
	}

	return Config{
		Redis: asynq.RedisClientOpt{
			Addr:     addr,
			Username: strings.TrimSpace(raw.Redis.Username),
			Password: raw.Redis.Password,
			DB:       raw.Redis.DB,
		},
		Gateway: GatewayConfig{
			ListenAddr: listenAddr,
		},
		Concurrency:     concurrency,
		Queues:          queues,
		DefaultQueue:    defaultQueueName,
		ShutdownTimeout: shutdown,
		LogLevel:        level,
	}, nil
}

// parseListenAddr 校验 gateway.listen_addr 是否为合法的 host:port；为空时使用默认值。
func parseListenAddr(raw string) (string, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return defaultListenAddr, nil
	}

	host, port, err := net.SplitHostPort(value)
	if err != nil {
		return "", fmt.Errorf("gateway.listen_addr must be in host:port form such as 127.0.0.1:8080: %w", err)
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil || portNumber < 1 || portNumber > 65535 {
		return "", fmt.Errorf("gateway.listen_addr port must be between 1 and 65535, got %q", port)
	}

	return net.JoinHostPort(host, port), nil
}

// parseDuration 解析 worker.shutdown_timeout；为空时使用基线默认值。
func parseDuration(raw string) (time.Duration, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return defaultShutdown, nil
	}

	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("worker.shutdown_timeout must be a valid duration such as 30s: %w", err)
	}
	if duration <= 0 {
		return 0, fmt.Errorf("worker.shutdown_timeout must be positive, got %q", value)
	}
	return duration, nil
}

// parseLogLevel 只接受项目约定的四个级别，避免把不支持的级别静默降级。
func parseLogLevel(raw string) (zapcore.Level, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		value = defaultLogLevel
	}

	switch strings.ToLower(value) {
	case "debug":
		return zapcore.DebugLevel, nil
	case "info":
		return zapcore.InfoLevel, nil
	case "warn", "warning":
		return zapcore.WarnLevel, nil
	case "error":
		return zapcore.ErrorLevel, nil
	default:
		return 0, fmt.Errorf("app.log_level must be one of debug, info, warn, error, got %q", value)
	}
}

// parseQueues 校验队列名称和权重，Asynq 要求每个队列权重必须大于 0。
func parseQueues(raw map[string]int) (map[string]int, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("queues must define at least one queue")
	}

	queues := make(map[string]int, len(raw))
	for name, weight := range raw {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" {
			return nil, fmt.Errorf("queues must not contain an empty queue name")
		}
		if weight < 1 {
			return nil, fmt.Errorf("queues.%s weight must be >= 1, got %d", trimmed, weight)
		}
		queues[trimmed] = weight
	}
	return queues, nil
}
