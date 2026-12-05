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

// 默认值遵循项目已确认的基线：优雅关闭 30s、默认队列 default、日志级别 info、payload 上限 1MB、限流 100 rps。
const (
	defaultQueue           = "default"
	defaultShutdown        = 30 * time.Second
	defaultLogLevel        = "info"
	defaultListenAddr      = "127.0.0.1:8080"
	defaultMaxPayloadBytes = 1048576 // 1 MiB
	defaultRateLimitRPS    = 100
	defaultIdempotencyTTL  = 5 * time.Minute
)

// GatewayConfig 是 gateway 子命令的 HTTP 监听、认证与限流配置。
type GatewayConfig struct {
	ListenAddr      string
	Auth            GatewayAuthConfig
	MaxPayloadBytes int
	RateLimit       GatewayRateLimitConfig
	Idempotency     GatewayIdempotencyConfig
}

// GatewayIdempotencyConfig 描述幂等窗口；同一 producer + task_type + key 在 TTL 内返回首次结果。
type GatewayIdempotencyConfig struct {
	TTL time.Duration
}

// GatewayRateLimitConfig 描述每个 producer 独立的进程内令牌桶配额。
// RPS 为令牌补充速率，Burst 为桶容量；多副本部署时每个副本各自限流（epic 已接受的局限）。
type GatewayRateLimitConfig struct {
	RPS   int
	Burst int
}

// GatewayAuthConfig 描述 Producer 认证配置；Key 只存 SHA-256 哈希，不存明文。
type GatewayAuthConfig struct {
	Producers []ProducerConfig
}

// ProducerConfig 是一个生产者的认证条目；v1 不支持热更新，吊销需重启。
type ProducerConfig struct {
	ID        string
	KeySHA256 string
	Active    bool
}

// Config 是进程启动所需的强类型配置。
type Config struct {
	Redis           asynq.RedisClientOpt
	Gateway         GatewayConfig
	Email           EmailConfig
	HTTPOutbound    HTTPOutboundConfig
	MySQL           MySQLConfig
	Centrifugo      CentrifugoConfig
	DeviceMessage   DeviceMessageConfig
	Concurrency     int
	Queues          map[string]int
	DefaultQueue    string
	ShutdownTimeout time.Duration
	LogLevel        zapcore.Level
}

// EmailConfig 描述 email:send 任务的 SMTP 出站与模板目录配置。
// 凭据只在进程内使用，不写进任务 payload；模板文件从 template_dir 加载。
type EmailConfig struct {
	Host           string
	Port           int
	Username       string
	Password       string // 敏感值，绝不进入日志或任务 payload
	FromAddr       string
	TemplateDir    string
	IdempotencyTTL time.Duration
	// SSL 为 true 时使用隐式 TLS（SMTPS，典型端口 465）；false 时按需 STARTTLS（典型端口 587）。
	SSL bool
}

// HTTPOutboundConfig 描述 http:post 任务的 HTTP 出站与 SSRF 防护配置。
// AllowedSchemes 默认 http 和 https；SSRF 黑名单在代码中固化，配置文件允许覆盖。
type HTTPOutboundConfig struct {
	Timeout        time.Duration
	AllowedSchemes []string
	SSRFBlacklist  []string
	IdempotencyTTL time.Duration
}

// 默认值（SMTP 端口 587、出站超时 30s、幂等 TTL 24h、允许协议 http+https）。
const (
	defaultEmailPort           = 587
	defaultHTTPOutboundTimeout = 30 * time.Second
	defaultHTTPOutboundSchemes = "http,https"
	defaultOutboundIdempTTL    = 24 * time.Hour
)

// MySQLConfig 描述任务历史旁路库（queue_task_history）的连接与连接池配置。
// Enabled 为 false 表示配置文件中没有 mysql 节：历史写入禁用，进程仍正常启动。
// Password 属于敏感值，只从 configs/config.yaml 或 Secret 只读挂载读取，禁止进入日志。
// Retention/CleanupInterval/CleanupBatchSize 控制历史保留窗口与每日批量清理策略。
type MySQLConfig struct {
	Enabled          bool
	Host             string
	Port             int
	Database         string
	Username         string
	Password         string
	MaxOpenConns     int
	MaxIdleConns     int
	ConnMaxLifetime  time.Duration
	WriteTimeout     time.Duration
	Retention        time.Duration
	CleanupInterval  time.Duration
	CleanupBatchSize int
}

// CentrifugoConfig 描述 Centrifugo Consumer 配置。
// Enabled 为 false 时 Consumer 不启动，Gateway/Worker 正常运行。
// Token 是连接令牌（敏感值），其中携带的 channels claim 由 Centrifugo 在连接认证后
// 自动完成订阅；Consumer 不再主动订阅，也不再使用单独的订阅令牌。
// Channels 是 Consumer 期望被自动订阅的频道列表，用于 Ready 判定与 Token/配置漂移告警，
// 应与连接令牌中的 channels 保持一致；空列表默认 ["$device:events"]。
// Reconnect 控制指数退避重连：InitialDelay 起步，最大 MaxDelay。
// Publish 是 Centrifugo HTTP API Publish 配置，用于 direct 模式下推送 PHP 处理结果。
type CentrifugoConfig struct {
	Enabled   bool
	Endpoint  string
	Channels  []string
	Token     string // 连接令牌，敏感值，绝不进入日志
	Reconnect ReconnectConfig
	Publish   CentrifugoPublishConfig // Centrifugo HTTP API Publish（direct 模式需要）
}

// ReconnectConfig 控制 Consumer 断开重连的指数退避参数。
type ReconnectConfig struct {
	Enabled      bool
	InitialDelay time.Duration
	MaxDelay     time.Duration
}

// CentrifugoPublishConfig 描述 Centrifugo HTTP API Publish 配置。
// HTTPEndpoint 是 Centrifugo HTTP API 基础地址（如 "http://centrifugo:8000"），
// APIKey 是 Admin API Key（敏感值，绝不进入日志）。
// 整节缺失或所有字段为空时 Publish 保持零值——Consumer 启动时检查 Direct 模式下的完整性。
type CentrifugoPublishConfig struct {
	HTTPEndpoint string
	APIKey       string // Admin API Key，敏感值，绝不进入日志
	Timeout      time.Duration
}

// DeviceMessageConfig 描述 device:message 任务的 PHP 内部 API 调用与幂等配置。
// PHP Endpoint + Path 固定来自配置，不从 payload 读取（SSRF 防护）。
// Mode 控制 Consumer 处理方式："queue"（默认，投 Asynq 由 Worker 消费）或 "direct"
// （Consumer 直接同步调 PHP API 后推送 Centrifugo，跳过 Asynq）。
// DirectConcurrency 限制 direct 模式下同时运行的 goroutine 数量（PHP 调用有 I/O，
// 并发过高会压垮 PHP 或 Consumer；过低则吞吐不足），默认 100。
//
// direct 模式推送频道名按 Envelope.ConnectionID 动态拼接：
// "$connection:{connection_id}:response"——每条连接有独立响应频道，无需配置。
type DeviceMessageConfig struct {
	PHPEndpoint       string
	PHPPath           string
	PHPTTimeout       time.Duration
	BizIdempotencyTTL time.Duration
	Mode              string // "queue" (默认) | "direct"
	DirectConcurrency int    // direct 模式下的最大并发 goroutine 数，默认 100
}

// 任务历史库默认值：端口 3306、连接池 10/5、连接寿命 1h、单次写入超时 2s；
// 历史保留 90 天（2160h）、每 24h 清理一次、单批最多 1000 行。
const (
	defaultMySQLPort             = 3306
	defaultMySQLMaxOpenConns     = 10
	defaultMySQLMaxIdleConns     = 5
	defaultMySQLConnMaxLifetime  = time.Hour
	defaultMySQLWriteTimeout     = 2 * time.Second
	defaultMySQLRetention        = 90 * 24 * time.Hour
	defaultMySQLCleanupInterval  = 24 * time.Hour
	defaultMySQLCleanupBatchSize = 1000
)

// Centrifugo Consumer 默认值：初始重连延迟 1s、最大重连延迟 30s；Publish timeout 5s。
const (
	defaultCentrifugoReconnectInitialDelay = 1 * time.Second
	defaultCentrifugoReconnectMaxDelay     = 30 * time.Second
	defaultCentrifugoChannel               = "$device:events"
	defaultCentrifugoPublishTimeout        = 5 * time.Second
)

// device:message 默认值：PHP 调用超时 10s、业务幂等 TTL 24h；mode 默认 queue；
// direct 模式最大并发 goroutine 数默认 100。
// direct 模式推送频道按 connection_id 动态拼接 "$connection:{id}:response"，无需配置。
const (
	defaultDeviceMessagePHPTTimeout       = 10 * time.Second
	defaultDeviceMessageBizIdempTTL       = 24 * time.Hour
	defaultDeviceMessagePHPPath           = "/internal/device/messages"
	defaultDeviceMessageMode              = "queue"
	defaultDeviceMessageDirectConcurrency = 100
)

// mysqlFileConfig 对应 configs/config.yaml 的 mysql 节。
// 使用指针承载，用于区分「整节缺失」（禁用历史）与「节存在但字段缺失」（启动校验失败）。
type mysqlFileConfig struct {
	Host            string `yaml:"host"`
	Port            int    `yaml:"port"`
	Database        string `yaml:"database"`
	Username        string `yaml:"username"`
	Password        string `yaml:"password"`
	MaxOpenConns    int    `yaml:"max_open_conns"`
	MaxIdleConns    int    `yaml:"max_idle_conns"`
	ConnMaxLifetime string `yaml:"conn_max_lifetime"`
	WriteTimeout    string `yaml:"write_timeout"`
	Retention       string `yaml:"retention"`
	CleanupInterval string `yaml:"cleanup_interval"`
	// CleanupBatchSize 用指针承载：nil 表示未配置（取默认 1000），显式 0/负数属于非法配置。
	CleanupBatchSize *int `yaml:"cleanup_batch_size"`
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
		ListenAddr      string `yaml:"listen_addr"`
		MaxPayloadBytes int    `yaml:"max_payload_bytes"`
		Auth            struct {
			Producers []struct {
				ID        string `yaml:"id"`
				KeySHA256 string `yaml:"key_sha256"`
				Active    bool   `yaml:"active"`
			} `yaml:"producers"`
		} `yaml:"auth"`
		RateLimit struct {
			RPS   int `yaml:"rps"`
			Burst int `yaml:"burst"`
		} `yaml:"rate_limit"`
		Idempotency struct {
			TTL string `yaml:"ttl"`
		} `yaml:"idempotency"`
	} `yaml:"gateway"`
	Worker struct {
		Concurrency     int    `yaml:"concurrency"`
		ShutdownTimeout string `yaml:"shutdown_timeout"`
		DefaultQueue    string `yaml:"default_queue"`
	} `yaml:"worker"`
	Queues map[string]int `yaml:"queues"`
	Email  struct {
		Host           string `yaml:"host"`
		Port           int    `yaml:"port"`
		Username       string `yaml:"username"`
		Password       string `yaml:"password"`
		FromAddr       string `yaml:"from_addr"`
		TemplateDir    string `yaml:"template_dir"`
		IdempotencyTTL string `yaml:"idempotency_ttl"`
		SSL            bool   `yaml:"ssl"`
	} `yaml:"email"`
	HTTPOutbound struct {
		Timeout        string   `yaml:"timeout"`
		AllowedSchemes []string `yaml:"allowed_schemes"`
		SSRFBlacklist  []string `yaml:"ssrf_blacklist"`
		IdempotencyTTL string   `yaml:"idempotency_ttl"`
	} `yaml:"http_outbound"`
	MySQL *mysqlFileConfig `yaml:"mysql"`
	// Centrifugo 节 — Centrifugo Consumer 配置；整节缺失时 Enabled=false，Consumer 不启动。
	Centrifugo *centrifugoFileConfig `yaml:"centrifugo"`
	// DeviceMessage 节 — device:message 任务的 PHP API 调用配置。
	DeviceMessage *deviceMessageFileConfig `yaml:"device_message"`
}

// centrifugoFileConfig 对应 configs/config.yaml 的 centrifugo 节。
// 使用指针承载：整节缺失 → Enabled=false；节存在但字段缺失按默认值填充。
type centrifugoFileConfig struct {
	Enabled   bool     `yaml:"enabled"`
	Endpoint  string   `yaml:"endpoint"`
	Channels  []string `yaml:"channels"`
	Token     string   `yaml:"token"`
	Reconnect struct {
		Enabled      bool   `yaml:"enabled"`
		InitialDelay string `yaml:"initial_delay"`
		MaxDelay     string `yaml:"max_delay"`
	} `yaml:"reconnect"`
	// Publish 是 Centrifugo HTTP API Publish 配置（direct 模式需要）。
	Publish struct {
		HTTPEndpoint string `yaml:"http_endpoint"`
		APIKey       string `yaml:"api_key"`
		Timeout      string `yaml:"timeout"`
	} `yaml:"publish"`
}

// deviceMessageFileConfig 对应 configs/config.yaml 的 device_message 节。
// 使用指针承载：整节缺失时仍构造默认值（PHPEndpoint 为空 → Handler 装配时告警）。
// direct 模式推送频道按 connection_id 动态拼接 "$connection:{id}:response"，不在此配置。
type deviceMessageFileConfig struct {
	PHPEndpoint       string `yaml:"php_endpoint"`
	PHPPath           string `yaml:"php_path"`
	PHPTTimeout       string `yaml:"php_timeout"`
	BizIdempotencyTTL string `yaml:"biz_idempotency_ttl"`
	Mode              string `yaml:"mode"`
	DirectConcurrency int    `yaml:"direct_concurrency"` // direct 模式最大并发 goroutine 数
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

	producers, err := parseProducers(raw.Gateway.Auth.Producers)
	if err != nil {
		return Config{}, err
	}

	maxPayloadBytes := raw.Gateway.MaxPayloadBytes
	if maxPayloadBytes == 0 {
		maxPayloadBytes = defaultMaxPayloadBytes
	}
	if maxPayloadBytes < 1 {
		return Config{}, fmt.Errorf("gateway.max_payload_bytes must be >= 1, got %d", maxPayloadBytes)
	}

	rateLimit, err := parseRateLimit(raw.Gateway.RateLimit.RPS, raw.Gateway.RateLimit.Burst)
	if err != nil {
		return Config{}, err
	}

	idempotencyTTL, err := parseIdempotencyTTL(raw.Gateway.Idempotency.TTL)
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

	email, err := parseEmailConfig(raw.Email)
	if err != nil {
		return Config{}, err
	}

	httpOutbound, err := parseHTTPOutboundConfig(raw.HTTPOutbound)
	if err != nil {
		return Config{}, err
	}

	mysqlConfig, err := parseMySQLConfig(raw.MySQL)
	if err != nil {
		return Config{}, err
	}

	centrifugoConfig, err := parseCentrifugoConfig(raw.Centrifugo)
	if err != nil {
		return Config{}, err
	}

	deviceMessageConfig, err := parseDeviceMessageConfig(raw.DeviceMessage)
	if err != nil {
		return Config{}, err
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
			Auth: GatewayAuthConfig{
				Producers: producers,
			},
			MaxPayloadBytes: maxPayloadBytes,
			RateLimit:       rateLimit,
			Idempotency: GatewayIdempotencyConfig{
				TTL: idempotencyTTL,
			},
		},
		Email:           email,
		HTTPOutbound:    httpOutbound,
		MySQL:           mysqlConfig,
		Centrifugo:      centrifugoConfig,
		DeviceMessage:   deviceMessageConfig,
		Concurrency:     concurrency,
		Queues:          queues,
		DefaultQueue:    defaultQueueName,
		ShutdownTimeout: shutdown,
		LogLevel:        level,
	}, nil
}

// parseRateLimit 校验 gateway.rate_limit：rps 为 0 时取默认 100，burst 为 0 时取 rps；负值直接拒绝。
func parseRateLimit(rawRPS, rawBurst int) (GatewayRateLimitConfig, error) {
	rps := rawRPS
	if rps == 0 {
		rps = defaultRateLimitRPS
	}
	if rps < 0 {
		return GatewayRateLimitConfig{}, fmt.Errorf("gateway.rate_limit.rps must be >= 1, got %d", rawRPS)
	}

	burst := rawBurst
	if burst == 0 {
		burst = rps
	}
	if burst < 0 {
		return GatewayRateLimitConfig{}, fmt.Errorf("gateway.rate_limit.burst must be >= 1, got %d", rawBurst)
	}

	return GatewayRateLimitConfig{RPS: rps, Burst: burst}, nil
}

// parseIdempotencyTTL 校验 gateway.idempotency.ttl；为空时使用默认 5m，非正数直接拒绝。
func parseIdempotencyTTL(raw string) (time.Duration, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return defaultIdempotencyTTL, nil
	}

	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("gateway.idempotency.ttl must be a valid duration such as 5m: %w", err)
	}
	if duration <= 0 {
		return 0, fmt.Errorf("gateway.idempotency.ttl must be positive, got %q", value)
	}
	return duration, nil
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

// parseProducers 校验 gateway.auth.producers：id 非空且唯一、key_sha256 为 64 位小写十六进制且唯一、至少一个 active。
//
// Key 只存 SHA-256 哈希，这里只校验格式与唯一性，不校验与任何明文的对应关系。
// key_sha256 重复会让认证无法确定绑定关系（同一 Key 对应多个 producer），因此启动即拒绝。
func parseProducers(raw []struct {
	ID        string `yaml:"id"`
	KeySHA256 string `yaml:"key_sha256"`
	Active    bool   `yaml:"active"`
}) ([]ProducerConfig, error) {
	producers := make([]ProducerConfig, 0, len(raw))
	seenIDs := make(map[string]struct{}, len(raw))
	seenKeyHashes := make(map[string]struct{}, len(raw))
	hasActive := false

	for i, p := range raw {
		id := strings.TrimSpace(p.ID)
		if id == "" {
			return nil, fmt.Errorf("gateway.auth.producers[%d].id must not be empty", i)
		}
		if _, exists := seenIDs[id]; exists {
			return nil, fmt.Errorf("gateway.auth.producers id %q must be unique", id)
		}
		seenIDs[id] = struct{}{}

		keyHash := strings.TrimSpace(p.KeySHA256)
		if !isValidSHA256Hex(keyHash) {
			return nil, fmt.Errorf("gateway.auth.producers[%d].key_sha256 must be a 64-character lowercase hex string", i)
		}
		if _, exists := seenKeyHashes[keyHash]; exists {
			return nil, fmt.Errorf("gateway.auth.producers[%d].key_sha256 must be unique", i)
		}
		seenKeyHashes[keyHash] = struct{}{}

		if p.Active {
			hasActive = true
		}

		producers = append(producers, ProducerConfig{
			ID:        id,
			KeySHA256: keyHash,
			Active:    p.Active,
		})
	}

	if !hasActive {
		return nil, fmt.Errorf("gateway.auth.producers must define at least one active producer")
	}

	return producers, nil
}

// isValidSHA256Hex 判断字符串是否为 64 个小写十六进制字符。
func isValidSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// parseEmailConfig 校验 email 节的 SMTP 与模板目录配置。
// Host/FromAddr 非空必填；Port 为 0 时取默认 587；IdempotencyTTL 为空取默认 24h；
// Username+Password 同时缺失时标记为未配置（适配器侧需判断）；TemplateDir 仅检查非空（实际存在性交给 Handler 运行时报 PermanentError）。
// SSL 为 true 表示隐式 TLS（SMTPS，典型 465），false 表示明文连接后按需 STARTTLS（典型 587）。
func parseEmailConfig(raw struct {
	Host           string `yaml:"host"`
	Port           int    `yaml:"port"`
	Username       string `yaml:"username"`
	Password       string `yaml:"password"`
	FromAddr       string `yaml:"from_addr"`
	TemplateDir    string `yaml:"template_dir"`
	IdempotencyTTL string `yaml:"idempotency_ttl"`
	SSL            bool   `yaml:"ssl"`
}) (EmailConfig, error) {
	host := strings.TrimSpace(raw.Host)
	if host == "" {
		return EmailConfig{}, fmt.Errorf("email.host must not be empty")
	}
	fromAddr := strings.TrimSpace(raw.FromAddr)
	if fromAddr == "" {
		return EmailConfig{}, fmt.Errorf("email.from_addr must not be empty")
	}

	port := raw.Port
	if port == 0 {
		port = defaultEmailPort
	}
	if port < 1 || port > 65535 {
		return EmailConfig{}, fmt.Errorf("email.port must be between 1 and 65535, got %d", raw.Port)
	}

	idempTTL, err := parseOutboundIdempotencyTTL(raw.IdempotencyTTL)
	if err != nil {
		return EmailConfig{}, err
	}

	return EmailConfig{
		Host:           host,
		Port:           port,
		Username:       raw.Username,
		Password:       raw.Password, // 敏感值，原样传递，日志层负责脱敏
		FromAddr:       fromAddr,
		TemplateDir:    strings.TrimSpace(raw.TemplateDir),
		IdempotencyTTL: idempTTL,
		SSL:            raw.SSL,
	}, nil
}

// parseHTTPOutboundConfig 校验 http_outbound 节的出站与 SSRF 防护配置。
// Timeout 为空取默认 30s；AllowedSchemes 为空取 http+https 默认；IdempotencyTTL 为空取默认 24h；
// SSRFBlacklist 允许空（Domain 层用代码固化默认黑名单，配置文件用于扩展覆盖）。
func parseHTTPOutboundConfig(raw struct {
	Timeout        string   `yaml:"timeout"`
	AllowedSchemes []string `yaml:"allowed_schemes"`
	SSRFBlacklist  []string `yaml:"ssrf_blacklist"`
	IdempotencyTTL string   `yaml:"idempotency_ttl"`
}) (HTTPOutboundConfig, error) {
	timeout := defaultHTTPOutboundTimeout
	if raw.Timeout != "" {
		parsed, err := time.ParseDuration(strings.TrimSpace(raw.Timeout))
		if err != nil {
			return HTTPOutboundConfig{}, fmt.Errorf("http_outbound.timeout must be a valid duration such as 30s: %w", err)
		}
		if parsed <= 0 {
			return HTTPOutboundConfig{}, fmt.Errorf("http_outbound.timeout must be positive, got %q", raw.Timeout)
		}
		timeout = parsed
	}

	schemes := raw.AllowedSchemes
	if len(schemes) == 0 {
		schemes = []string{"http", "https"}
	} else {
		for i, s := range schemes {
			schemes[i] = strings.ToLower(strings.TrimSpace(s))
		}
		// 至少一个 scheme
		if len(schemes) == 0 {
			return HTTPOutboundConfig{}, fmt.Errorf("http_outbound.allowed_schemes must define at least one scheme")
		}
	}

	idempTTL, err := parseOutboundIdempotencyTTL(raw.IdempotencyTTL)
	if err != nil {
		return HTTPOutboundConfig{}, err
	}

	return HTTPOutboundConfig{
		Timeout:        timeout,
		AllowedSchemes: schemes,
		SSRFBlacklist:  raw.SSRFBlacklist,
		IdempotencyTTL: idempTTL,
	}, nil
}

// parseOutboundIdempotencyTTL 是 email 与 http_outbound 共用的幂等 TTL 解析器。
// 空值取默认 24h；非正数或格式非法返回错误。
func parseOutboundIdempotencyTTL(raw string) (time.Duration, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return defaultOutboundIdempTTL, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("idempotency_ttl must be a valid duration such as 24h: %w", err)
	}
	if duration <= 0 {
		return 0, fmt.Errorf("idempotency_ttl must be positive, got %q", value)
	}
	return duration, nil
}

// parseMySQLConfig 校验 mysql 节并应用默认值。
// 整节缺失（raw == nil）时返回 Enabled=false 且不做任何字段校验，由 Composition Root 输出一次 WARN。
// 节存在时 host/database/username 必填；port 与池大小、时长非法时启动失败。
func parseMySQLConfig(raw *mysqlFileConfig) (MySQLConfig, error) {
	if raw == nil {
		return MySQLConfig{Enabled: false}, nil
	}

	host := strings.TrimSpace(raw.Host)
	if host == "" {
		return MySQLConfig{}, fmt.Errorf("mysql.host must not be empty")
	}
	database := strings.TrimSpace(raw.Database)
	if database == "" {
		return MySQLConfig{}, fmt.Errorf("mysql.database must not be empty")
	}
	username := strings.TrimSpace(raw.Username)
	if username == "" {
		return MySQLConfig{}, fmt.Errorf("mysql.username must not be empty")
	}

	port := raw.Port
	if port == 0 {
		port = defaultMySQLPort
	}
	if port < 1 || port > 65535 {
		return MySQLConfig{}, fmt.Errorf("mysql.port must be between 1 and 65535, got %d", raw.Port)
	}

	maxOpenConns := raw.MaxOpenConns
	if maxOpenConns == 0 {
		maxOpenConns = defaultMySQLMaxOpenConns
	}
	if maxOpenConns < 0 {
		return MySQLConfig{}, fmt.Errorf("mysql.max_open_conns must be >= 1, got %d", raw.MaxOpenConns)
	}

	maxIdleConns := raw.MaxIdleConns
	if maxIdleConns == 0 {
		maxIdleConns = defaultMySQLMaxIdleConns
	}
	if maxIdleConns < 0 {
		return MySQLConfig{}, fmt.Errorf("mysql.max_idle_conns must be >= 0, got %d", raw.MaxIdleConns)
	}

	connMaxLifetime, err := parseMySQLDuration(raw.ConnMaxLifetime, defaultMySQLConnMaxLifetime, "mysql.conn_max_lifetime")
	if err != nil {
		return MySQLConfig{}, err
	}

	writeTimeout, err := parseMySQLDuration(raw.WriteTimeout, defaultMySQLWriteTimeout, "mysql.write_timeout")
	if err != nil {
		return MySQLConfig{}, err
	}

	retention, err := parseMySQLDuration(raw.Retention, defaultMySQLRetention, "mysql.retention")
	if err != nil {
		return MySQLConfig{}, err
	}

	cleanupInterval, err := parseMySQLDuration(raw.CleanupInterval, defaultMySQLCleanupInterval, "mysql.cleanup_interval")
	if err != nil {
		return MySQLConfig{}, err
	}

	cleanupBatchSize := defaultMySQLCleanupBatchSize
	if raw.CleanupBatchSize != nil {
		cleanupBatchSize = *raw.CleanupBatchSize
	}
	if cleanupBatchSize < 1 {
		return MySQLConfig{}, fmt.Errorf("mysql.cleanup_batch_size must be >= 1, got %d", cleanupBatchSize)
	}

	return MySQLConfig{
		Enabled:          true,
		Host:             host,
		Port:             port,
		Database:         database,
		Username:         username,
		Password:         raw.Password, // 敏感值，原样传递，日志层负责脱敏
		MaxOpenConns:     maxOpenConns,
		MaxIdleConns:     maxIdleConns,
		ConnMaxLifetime:  connMaxLifetime,
		WriteTimeout:     writeTimeout,
		Retention:        retention,
		CleanupInterval:  cleanupInterval,
		CleanupBatchSize: cleanupBatchSize,
	}, nil
}

// parseMySQLDuration 解析 mysql 节中的时长配置；空值取默认值，非法或非正数返回错误。
func parseMySQLDuration(raw string, defaultValue time.Duration, key string) (time.Duration, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return defaultValue, nil
	}
	duration, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("%s must be a valid duration such as 1h: %w", key, err)
	}
	if duration <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %q", key, value)
	}
	return duration, nil
}

// parseCentrifugoConfig 校验 centrifugo 节并应用默认值。
// 整节缺失（raw == nil）时返回 Enabled=false 的零值，Consumer 不启动。
// 节存在且 enabled=true 时，endpoint 必填；channels 空取默认 ["$device:events"]，
// 非空时去空串、去重；reconnect 子节空时默认启用重连并应用初始/最大延迟。
func parseCentrifugoConfig(raw *centrifugoFileConfig) (CentrifugoConfig, error) {
	if raw == nil {
		return CentrifugoConfig{
			Enabled: false,
		}, nil
	}

	enabled := raw.Enabled
	if !enabled {
		// 节存在但 enabled=false → 禁用，不校验 endpoint/channels
		return CentrifugoConfig{
			Enabled:   false,
			Reconnect: ReconnectConfig{Enabled: true, InitialDelay: defaultCentrifugoReconnectInitialDelay, MaxDelay: defaultCentrifugoReconnectMaxDelay},
		}, nil
	}

	endpoint := strings.TrimSpace(raw.Endpoint)
	if endpoint == "" {
		return CentrifugoConfig{}, fmt.Errorf("centrifugo.endpoint must not be empty when centrifugo.enabled=true")
	}

	channels := normalizeChannels(raw.Channels)

	token := raw.Token

	// 重连配置：空时默认启用 + 默认延迟
	reconnectEnabled := raw.Reconnect.Enabled || (strings.TrimSpace(raw.Reconnect.InitialDelay) == "" && strings.TrimSpace(raw.Reconnect.MaxDelay) == "")
	initialDelay := defaultCentrifugoReconnectInitialDelay
	maxDelay := defaultCentrifugoReconnectMaxDelay

	if strings.TrimSpace(raw.Reconnect.InitialDelay) != "" {
		parsed, err := time.ParseDuration(strings.TrimSpace(raw.Reconnect.InitialDelay))
		if err != nil {
			return CentrifugoConfig{}, fmt.Errorf("centrifugo.reconnect.initial_delay must be a valid duration such as 1s: %w", err)
		}
		if parsed <= 0 {
			return CentrifugoConfig{}, fmt.Errorf("centrifugo.reconnect.initial_delay must be positive, got %q", raw.Reconnect.InitialDelay)
		}
		initialDelay = parsed
	}

	if strings.TrimSpace(raw.Reconnect.MaxDelay) != "" {
		parsed, err := time.ParseDuration(strings.TrimSpace(raw.Reconnect.MaxDelay))
		if err != nil {
			return CentrifugoConfig{}, fmt.Errorf("centrifugo.reconnect.max_delay must be a valid duration such as 30s: %w", err)
		}
		if parsed <= 0 {
			return CentrifugoConfig{}, fmt.Errorf("centrifugo.reconnect.max_delay must be positive, got %q", raw.Reconnect.MaxDelay)
		}
		maxDelay = parsed
	}

	if maxDelay < initialDelay {
		return CentrifugoConfig{}, fmt.Errorf("centrifugo.reconnect.max_delay must be >= initial_delay, got max=%v initial=%v", maxDelay, initialDelay)
	}

	// Publish 子节：整节缺失或全部为空时保持零值（direct 模式启动时检查）。
	publish, err := parseCentrifugoPublishConfig(raw.Publish)
	if err != nil {
		return CentrifugoConfig{}, err
	}

	return CentrifugoConfig{
		Enabled:  true,
		Endpoint: endpoint,
		Channels: channels,
		Token:    token, // 连接令牌，敏感值，日志层负责脱敏
		Reconnect: ReconnectConfig{
			Enabled:      reconnectEnabled,
			InitialDelay: initialDelay,
			MaxDelay:     maxDelay,
		},
		Publish: publish,
	}, nil
}

// parseCentrifugoPublishConfig 校验 centrifugo.publish 子节并应用默认值。
// 整节缺失或所有字段为空时返回零值结构（HTTPEndpoint 为空 → direct 模式启动时检查）。
// Timeout 默认 5s。
func parseCentrifugoPublishConfig(raw struct {
	HTTPEndpoint string `yaml:"http_endpoint"`
	APIKey       string `yaml:"api_key"`
	Timeout      string `yaml:"timeout"`
}) (CentrifugoPublishConfig, error) {
	cfg := CentrifugoPublishConfig{
		Timeout: defaultCentrifugoPublishTimeout,
	}

	endpoint := strings.TrimSpace(raw.HTTPEndpoint)
	apiKey := raw.APIKey

	// 全部为空 → 返回零值（调用方按 direct 模式检查）
	if endpoint == "" && apiKey == "" {
		return cfg, nil
	}

	// 部分配置 → 校验完整性
	if endpoint == "" {
		return CentrifugoPublishConfig{}, fmt.Errorf("centrifugo.publish.http_endpoint must not be empty when publish.api_key is set")
	}
	if apiKey == "" {
		return CentrifugoPublishConfig{}, fmt.Errorf("centrifugo.publish.api_key must not be empty when publish.http_endpoint is set")
	}

	cfg.HTTPEndpoint = endpoint
	cfg.APIKey = apiKey

	timeoutStr := strings.TrimSpace(raw.Timeout)
	if timeoutStr != "" {
		timeout, err := time.ParseDuration(timeoutStr)
		if err != nil {
			return CentrifugoPublishConfig{}, fmt.Errorf("centrifugo.publish.timeout must be a valid duration such as 5s: %w", err)
		}
		if timeout <= 0 {
			return CentrifugoPublishConfig{}, fmt.Errorf("centrifugo.publish.timeout must be positive, got %q", timeoutStr)
		}
		cfg.Timeout = timeout
	}

	return cfg, nil
}

// normalizeChannels 规整 centrifugo.channels 列表：去空串、去重；结果为空时回退默认汇总频道。
func normalizeChannels(raw []string) []string {
	seen := make(map[string]struct{}, len(raw))
	result := make([]string, 0, len(raw))
	for _, ch := range raw {
		trimmed := strings.TrimSpace(ch)
		if trimmed == "" {
			continue
		}
		if _, ok := seen[trimmed]; ok {
			continue
		}
		seen[trimmed] = struct{}{}
		result = append(result, trimmed)
	}
	if len(result) == 0 {
		return []string{defaultCentrifugoChannel}
	}
	return result
}

// parseDeviceMessageConfig 校验 device_message 节并应用默认值。
// 整节缺失或 PHPEndpoint 为空时仍返回零值结构（Handler 装配时检查并告警）。
// PHPTTimeout 默认 10s，PHPPath 默认 /internal/device/messages，BizIdempotencyTTL 默认 24h。
// Mode 默认 "queue"，仅接受 "queue" 或 "direct"；非法值启动失败。
// DirectConcurrency 默认 100。
// direct 模式推送频道按 connection_id 动态拼接 "$connection:{id}:response"，不在此配置。
func parseDeviceMessageConfig(raw *deviceMessageFileConfig) (DeviceMessageConfig, error) {
	cfg := DeviceMessageConfig{
		PHPEndpoint:       "",
		PHPPath:           defaultDeviceMessagePHPPath,
		PHPTTimeout:       defaultDeviceMessagePHPTTimeout,
		BizIdempotencyTTL: defaultDeviceMessageBizIdempTTL,
		Mode:              defaultDeviceMessageMode,
		DirectConcurrency: defaultDeviceMessageDirectConcurrency,
	}

	if raw == nil {
		return cfg, nil
	}

	cfg.PHPEndpoint = strings.TrimSpace(raw.PHPEndpoint)

	path := strings.TrimSpace(raw.PHPPath)
	if path != "" {
		cfg.PHPPath = path
	}

	timeoutStr := strings.TrimSpace(raw.PHPTTimeout)
	if timeoutStr != "" {
		timeout, err := time.ParseDuration(timeoutStr)
		if err != nil {
			return DeviceMessageConfig{}, fmt.Errorf("device_message.php_timeout must be a valid duration such as 10s: %w", err)
		}
		if timeout <= 0 {
			return DeviceMessageConfig{}, fmt.Errorf("device_message.php_timeout must be positive, got %q", timeoutStr)
		}
		cfg.PHPTTimeout = timeout
	}

	idempTTLStr := strings.TrimSpace(raw.BizIdempotencyTTL)
	if idempTTLStr != "" {
		idempTTL, err := time.ParseDuration(idempTTLStr)
		if err != nil {
			return DeviceMessageConfig{}, fmt.Errorf("device_message.biz_idempotency_ttl must be a valid duration such as 24h: %w", err)
		}
		if idempTTL <= 0 {
			return DeviceMessageConfig{}, fmt.Errorf("device_message.biz_idempotency_ttl must be positive, got %q", idempTTLStr)
		}
		cfg.BizIdempotencyTTL = idempTTL
	}

	// Mode 校验：仅接受 "queue" 或 "direct"
	mode := strings.TrimSpace(strings.ToLower(raw.Mode))
	if mode != "" {
		if mode != "queue" && mode != "direct" {
			return DeviceMessageConfig{}, fmt.Errorf("device_message.mode must be either \"queue\" or \"direct\", got %q", raw.Mode)
		}
		cfg.Mode = mode
	}

	// DirectConcurrency：direct 模式最大并发 goroutine 数，默认 100。
	// queue 模式不使用该值，但仍解析以便 direct 模式切换时无需重启修改配置。
	directConcurrency := raw.DirectConcurrency
	if directConcurrency <= 0 {
		directConcurrency = defaultDeviceMessageDirectConcurrency
	}
	if directConcurrency > 10000 {
		return DeviceMessageConfig{}, fmt.Errorf("device_message.direct_concurrency must be <= 10000, got %d", directConcurrency)
	}
	cfg.DirectConcurrency = directConcurrency

	return cfg, nil
}
