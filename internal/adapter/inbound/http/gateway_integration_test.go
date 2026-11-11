//go:build integration

package httpadapter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	workeradapter "dms-server-queue/internal/adapter/inbound/worker"
	asynqadapter "dms-server-queue/internal/adapter/outbound/asynq"
	redisadapter "dms-server-queue/internal/adapter/outbound/redis"
	apphandler "dms-server-queue/internal/application/handler"
	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/application/usecase"
	"dms-server-queue/internal/config"
	"dms-server-queue/internal/domain/task"
)

const (
	// integrationRedisAddrEnv 允许 CI 服务容器或无 Docker 的环境复用一次性 Redis，与基线一致。
	integrationRedisAddrEnv = "DMS_QUEUE_TEST_REDIS_ADDR"
	// integrationRedisImage 与既有验收环境保持一致，避免引入第二套 Redis 版本约定。
	integrationRedisImage = "redis:7-alpine"
	// integrationTimeout 是等待任务执行与异步状态变更的上限。
	integrationTimeout = 15 * time.Second

	// integrationProducerID 与 integrationAPIKey 模拟真实 Producer 的认证与绑定关系。
	integrationProducerID = "php-dms-server"
	integrationAPIKey     = "integration-test-key"
	// integrationMaxPayloadBytes 与生产默认一致（1 MiB），个别用例会单独调小。
	integrationMaxPayloadBytes = 1048576
	// integrationUnreachableAddr 指向本机关闭端口，用于验证 Redis 不可达时的 503 契约。
	integrationUnreachableAddr = "127.0.0.1:63979"
)

// integrationRedisAddr 由 TestMain 初始化，指向一次性 Redis 实例。
var integrationRedisAddr string

// TestMain 默认启动一次性 Redis，测试结束后回收；设置地址环境变量时直接复用外部实例。
func TestMain(m *testing.M) {
	if addr := strings.TrimSpace(os.Getenv(integrationRedisAddrEnv)); addr != "" {
		integrationRedisAddr = addr
		log.Printf("gateway integration tests use external redis at %s", integrationRedisAddr)
		os.Exit(m.Run())
	}

	ctx := context.Background()
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        integrationRedisImage,
			ExposedPorts: []string{"6379/tcp"},
			WaitingFor:   wait.ForListeningPort("6379/tcp").WithStartupTimeout(90 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		log.Fatalf("start redis test container（无 Docker 时可设置 %s 复用一次性 Redis）: %v", integrationRedisAddrEnv, err)
	}

	host, err := container.Host(ctx)
	if err != nil {
		integrationTerminateContainer(container)
		log.Fatalf("resolve redis container host: %v", err)
	}
	port, err := container.MappedPort(ctx, "6379/tcp")
	if err != nil {
		integrationTerminateContainer(container)
		log.Fatalf("resolve redis container port: %v", err)
	}
	integrationRedisAddr = net.JoinHostPort(host, port.Port())
	log.Printf("gateway integration redis ready at %s", integrationRedisAddr)

	code := m.Run()

	integrationTerminateContainer(container)
	os.Exit(code)
}

// integrationTerminateContainer 释放一次性 Redis；失败只记录，避免掩盖测试结果。
func integrationTerminateContainer(container testcontainers.Container) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := container.Terminate(ctx); err != nil {
		log.Printf("terminate redis test container: %v", err)
	}
}

// integrationProducerHash 计算测试 API Key 的 SHA-256，配置只接受哈希而非明文。
func integrationProducerHash() string {
	sum := sha256.Sum256([]byte(integrationAPIKey))
	return hex.EncodeToString(sum[:])
}

// integrationConfig 构造指向一次性 Redis 的强类型配置；ttl 决定幂等窗口。
func integrationConfig(ttl time.Duration) config.Config {
	return config.Config{
		Redis: asynq.RedisClientOpt{Addr: integrationRedisAddr},
		Gateway: config.GatewayConfig{
			ListenAddr: "127.0.0.1:0",
			Auth: config.GatewayAuthConfig{
				Producers: []config.ProducerConfig{
					{ID: integrationProducerID, KeySHA256: integrationProducerHash(), Active: true},
				},
			},
			MaxPayloadBytes: integrationMaxPayloadBytes,
			RateLimit:       config.GatewayRateLimitConfig{RPS: 100, Burst: 100},
			Idempotency:     config.GatewayIdempotencyConfig{TTL: ttl},
		},
		Concurrency:     1,
		Queues:          map[string]int{task.QueueDefault: 1},
		DefaultQueue:    task.QueueDefault,
		ShutdownTimeout: 5 * time.Second,
	}
}

// integrationGateway 持有真实依赖装配的 HTTP 服务与可观测资源。
type integrationGateway struct {
	server *httptest.Server
	redis  *redis.Client
	logger *integrationLogger
}

// newIntegrationGateway 按 Composition Root 的方式装配：共享 Redis 客户端、Asynq 发布端口、
// 幂等存储与用例，再交给 Gin 路由。pinger 为 nil 时使用真实 Redis 探测。
func newIntegrationGateway(t *testing.T, cfg config.Config, pinger Pinger) *integrationGateway {
	t.Helper()

	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, apphandler.PingHandler)
	redisClient := redisadapter.NewClient(cfg.Redis.Addr, cfg.Redis.Username, cfg.Redis.Password, cfg.Redis.DB)
	publisher := asynqadapter.NewClient(cfg.Redis, registry)
	idempotencyStore := redisadapter.NewIdempotencyStore(redisClient, cfg.Gateway.Idempotency.TTL)
	enqueueTask := usecase.NewEnqueueTask(publisher, registry, idempotencyStore)
	if pinger == nil {
		pinger = NewRedisPinger(redisClient)
	}

	logger := &integrationLogger{}
	server := httptest.NewServer(NewServer(
		pinger,
		logger,
		enqueueTask,
		cfg.Gateway.Auth.Producers,
		cfg.Gateway.MaxPayloadBytes,
		cfg.Gateway.RateLimit,
	))

	t.Cleanup(func() {
		server.Close()
		if err := publisher.Close(); err != nil {
			t.Logf("close asynq client: %v", err)
		}
		if err := redisClient.Close(); err != nil {
			t.Logf("close redis client: %v", err)
		}
	})

	return &integrationGateway{server: server, redis: redisClient, logger: logger}
}

// integrationHTTPResponse 是测试侧的响应快照，便于同时断言状态码、响应头与原始响应体。
type integrationHTTPResponse struct {
	status int
	body   []byte
	header http.Header
}

// postTask 调用 POST /v1/tasks；apiKey 或 producerID 为空时不发送对应请求头，
// 用于构造缺失凭据的认证失败场景。
func integrationPost(t *testing.T, server *httptest.Server, body, apiKey, producerID string) integrationHTTPResponse {
	t.Helper()

	req, err := http.NewRequest(http.MethodPost, server.URL+"/v1/tasks", strings.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}
	if producerID != "" {
		req.Header.Set("X-Producer-Id", producerID)
	}

	client := &http.Client{Timeout: integrationTimeout}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("do request: %v", err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Errorf("close response body: %v", err)
		}
	}()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return integrationHTTPResponse{status: resp.StatusCode, body: data, header: resp.Header.Clone()}
}

// integrationRecord 保存一次日志调用，便于按消息与字段断言。
type integrationRecord struct {
	msg    string
	fields map[string]any
}

// integrationLogger 是并发安全的日志端口测试替身；网关与 Worker 共用同一实例。
type integrationLogger struct {
	mu      sync.Mutex
	records []integrationRecord
}

func (l *integrationLogger) Debug(string, ...port.Field) {}

func (l *integrationLogger) Info(msg string, fields ...port.Field) {
	l.append(msg, fields)
}

func (l *integrationLogger) Warn(msg string, fields ...port.Field) {
	l.append(msg, fields)
}

func (l *integrationLogger) Error(msg string, fields ...port.Field) {
	l.append(msg, fields)
}

func (l *integrationLogger) append(msg string, fields []port.Field) {
	values := make(map[string]any, len(fields))
	for _, field := range fields {
		values[field.Key] = field.Value
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, integrationRecord{msg: msg, fields: values})
}

// waitFor 轮询等待指定消息出现，超时输出已捕获的日志消息便于定位。
func (l *integrationLogger) waitFor(t *testing.T, msg string, match func(map[string]any) bool, timeout time.Duration) map[string]any {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		if fields, ok := l.lookup(msg, match); ok {
			return fields
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %q log; captured messages: %s", timeout, msg, l.messages())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (l *integrationLogger) lookup(msg string, match func(map[string]any) bool) (map[string]any, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, record := range l.records {
		if record.msg == msg && (match == nil || match(record.fields)) {
			return record.fields, true
		}
	}
	return nil, false
}

func (l *integrationLogger) messages() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	messages := make([]string, 0, len(l.records))
	for _, record := range l.records {
		messages = append(messages, record.msg)
	}
	return strings.Join(messages, "; ")
}

// integrationQuietAsynqLogger 丢弃 Asynq 内部日志，避免集成测试输出被调度细节淹没。
type integrationQuietAsynqLogger struct{}

func (integrationQuietAsynqLogger) Debug(...interface{}) {}
func (integrationQuietAsynqLogger) Info(...interface{})  {}
func (integrationQuietAsynqLogger) Warn(...interface{})  {}
func (integrationQuietAsynqLogger) Error(...interface{}) {}
func (integrationQuietAsynqLogger) Fatal(...interface{}) {}

// integrationStaticPinger 固定返回成功，用于隔离「Redis 不可达只影响发布路径」的场景。
type integrationStaticPinger struct{}

func (integrationStaticPinger) Ping(context.Context) error { return nil }

// startIntegrationWorker 启动真实 Worker，并返回幂等的停止函数。
func startIntegrationWorker(t *testing.T, cfg config.Config, logger *integrationLogger) func() error {
	t.Helper()

	registry := task.NewRegistry()
	registry.RegisterHandler(task.TypeSystemPing, apphandler.PingHandler)
	worker := workeradapter.New(cfg, logger, integrationQuietAsynqLogger{}, registry, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx)
	}()

	var once sync.Once
	var runErr error
	stop := func() error {
		once.Do(func() {
			cancel()
			runErr = <-done
		})
		return runErr
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("worker.Run() = %v, want nil", err)
		}
	})

	logger.waitFor(t, "worker started", nil, 10*time.Second)
	return stop
}

// integrationQueuePending 读取队列当前 pending 数量，用于证明幂等重复没有新增任务。
func integrationQueuePending(t *testing.T, cfg config.Config, queue string) int {
	t.Helper()

	inspector := asynq.NewInspector(cfg.Redis)
	defer func() {
		if err := inspector.Close(); err != nil {
			t.Errorf("close asynq inspector: %v", err)
		}
	}()

	info, err := inspector.GetQueueInfo(queue)
	if err != nil {
		t.Fatalf("get queue info %s: %v", queue, err)
	}
	return info.Pending
}

// TestGatewayPostExecutesTaskAgainstRedis 验证 Gateway → 真实 Redis → Worker 的完整链路：
// 202 响应的 task_id 与 Worker 完成日志一致，信封字段原样贯通。
func TestGatewayPostExecutesTaskAgainstRedis(t *testing.T) {
	cfg := integrationConfig(5 * time.Minute)
	gateway := newIntegrationGateway(t, cfg, nil)
	stop := startIntegrationWorker(t, cfg, gateway.logger)

	const correlationID = "gateway-integration-roundtrip"
	body := `{"task_type":"system:ping","correlation_id":"` + correlationID + `","data":{"message":"hello from gateway integration"}}`

	resp := integrationPost(t, gateway.server, body, integrationAPIKey, integrationProducerID)
	if resp.status != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body = %s", resp.status, resp.body)
	}

	var out taskResponse
	if err := json.Unmarshal(resp.body, &out); err != nil {
		t.Fatalf("unmarshal task response: %v", err)
	}
	if out.TaskID == "" {
		t.Fatalf("task_id is empty; body = %s", resp.body)
	}
	if out.Queue != task.QueueDefault {
		t.Fatalf("queue = %q, want %q", out.Queue, task.QueueDefault)
	}
	if out.TaskType != string(task.TypeSystemPing) {
		t.Fatalf("task_type = %q, want %q", out.TaskType, task.TypeSystemPing)
	}
	if out.ProducerID != integrationProducerID {
		t.Fatalf("producer_id = %q, want %q", out.ProducerID, integrationProducerID)
	}

	fields := gateway.logger.waitFor(t, "task completed", func(fields map[string]any) bool {
		return fields["task_id"] == out.TaskID
	}, integrationTimeout)
	if fields["task_type"] != string(task.TypeSystemPing) {
		t.Fatalf("worker task_type = %v, want %q", fields["task_type"], task.TypeSystemPing)
	}
	if fields["queue"] != task.QueueDefault {
		t.Fatalf("worker queue = %v, want %q", fields["queue"], task.QueueDefault)
	}
	if fields["producer_id"] != integrationProducerID {
		t.Fatalf("worker producer_id = %v, want %q", fields["producer_id"], integrationProducerID)
	}
	if fields["correlation_id"] != correlationID {
		t.Fatalf("worker correlation_id = %v, want %q", fields["correlation_id"], correlationID)
	}

	if err := stop(); err != nil {
		t.Fatalf("worker.Run() error = %v, want nil", err)
	}
}

// TestGatewayIdempotentDuplicateAgainstRedis 验证带幂等键的重复投递只入队一条，
// 且两次响应体逐字节一致（同一 task_id/queue/task_type/producer_id）。
func TestGatewayIdempotentDuplicateAgainstRedis(t *testing.T) {
	cfg := integrationConfig(5 * time.Minute)
	gateway := newIntegrationGateway(t, cfg, nil)

	before := integrationQueuePending(t, cfg, task.QueueDefault)
	body := `{"task_type":"system:ping","idempotency_key":"integration-idem-duplicate","data":{"message":"idempotent"}}`

	first := integrationPost(t, gateway.server, body, integrationAPIKey, integrationProducerID)
	if first.status != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202; body = %s", first.status, first.body)
	}

	second := integrationPost(t, gateway.server, body, integrationAPIKey, integrationProducerID)
	if second.status != http.StatusAccepted {
		t.Fatalf("second status = %d, want 202; body = %s", second.status, second.body)
	}

	if string(first.body) != string(second.body) {
		t.Fatalf("duplicate response body differs:\nfirst  = %s\nsecond = %s", first.body, second.body)
	}

	var firstTask taskResponse
	if err := json.Unmarshal(first.body, &firstTask); err != nil {
		t.Fatalf("unmarshal first response: %v", err)
	}
	if firstTask.TaskID == "" {
		t.Fatalf("task_id is empty; body = %s", first.body)
	}

	after := integrationQueuePending(t, cfg, task.QueueDefault)
	if after-before != 1 {
		t.Fatalf("pending delta = %d, want 1 (duplicate must not enqueue again)", after-before)
	}
}

// TestGatewayIdempotencyExpiresAfterTTLAgainstRedis 验证 TTL 到期后同一幂等键可再次入队：
// 幂等记录消失后投递得到新的 task_id，队列新增第二条任务。
func TestGatewayIdempotencyExpiresAfterTTLAgainstRedis(t *testing.T) {
	const ttl = time.Second
	cfg := integrationConfig(ttl)
	gateway := newIntegrationGateway(t, cfg, nil)

	before := integrationQueuePending(t, cfg, task.QueueDefault)
	body := `{"task_type":"system:ping","idempotency_key":"integration-idem-ttl","data":{"message":"ttl"}}`

	first := integrationPost(t, gateway.server, body, integrationAPIKey, integrationProducerID)
	if first.status != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202; body = %s", first.status, first.body)
	}
	var firstTask taskResponse
	if err := json.Unmarshal(first.body, &firstTask); err != nil {
		t.Fatalf("unmarshal first response: %v", err)
	}

	recordKey := "dmsq:idem:" + integrationProducerID + ":" + string(task.TypeSystemPing) + ":integration-idem-ttl"
	waitForRedisKeyAbsent(t, gateway.redis, recordKey, 5*time.Second)

	second := integrationPost(t, gateway.server, body, integrationAPIKey, integrationProducerID)
	if second.status != http.StatusAccepted {
		t.Fatalf("second status = %d, want 202; body = %s", second.status, second.body)
	}
	var secondTask taskResponse
	if err := json.Unmarshal(second.body, &secondTask); err != nil {
		t.Fatalf("unmarshal second response: %v", err)
	}
	if secondTask.TaskID == firstTask.TaskID {
		t.Fatalf("task_id = %q after TTL expiry, want a new task_id", secondTask.TaskID)
	}

	after := integrationQueuePending(t, cfg, task.QueueDefault)
	if after-before != 2 {
		t.Fatalf("pending delta = %d, want 2 after TTL expiry", after-before)
	}
}

// waitForRedisKeyAbsent 轮询等待幂等记录被 TTL 清除，避免依赖固定 sleep 造成脆弱测试。
func waitForRedisKeyAbsent(t *testing.T, client *redis.Client, key string, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		exists, err := client.Exists(ctx, key).Result()
		cancel()
		if err != nil {
			t.Fatalf("check idempotency key %s: %v", key, err)
		}
		if exists == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for idempotency key %s to expire", key)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestGatewayRateLimitAgainstRedis 验证超限返回 429 RATE_LIMITED 且带正整数 Retry-After。
func TestGatewayRateLimitAgainstRedis(t *testing.T) {
	cfg := integrationConfig(5 * time.Minute)
	cfg.Gateway.RateLimit = config.GatewayRateLimitConfig{RPS: 1, Burst: 1}
	gateway := newIntegrationGateway(t, cfg, nil)

	body := `{"task_type":"system:ping","data":{"message":"rate limit"}}`

	first := integrationPost(t, gateway.server, body, integrationAPIKey, integrationProducerID)
	if first.status != http.StatusAccepted {
		t.Fatalf("first status = %d, want 202; body = %s", first.status, first.body)
	}

	second := integrationPost(t, gateway.server, body, integrationAPIKey, integrationProducerID)
	if second.status != http.StatusTooManyRequests {
		t.Fatalf("second status = %d, want 429; body = %s", second.status, second.body)
	}

	var errBody errorResponse
	if err := json.Unmarshal(second.body, &errBody); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if errBody.Code != codeRateLimited {
		t.Fatalf("code = %q, want %q", errBody.Code, codeRateLimited)
	}
	if errBody.RequestID == "" {
		t.Fatalf("request_id is empty in 429 body: %s", second.body)
	}

	retryAfter := second.header.Get("Retry-After")
	seconds, err := strconv.Atoi(retryAfter)
	if err != nil || seconds < 1 {
		t.Fatalf("Retry-After = %q, want positive integer seconds", retryAfter)
	}
}

// TestGatewayPayloadTooLargeAgainstRedis 验证超过 max_payload_bytes 返回 413 PAYLOAD_TOO_LARGE。
func TestGatewayPayloadTooLargeAgainstRedis(t *testing.T) {
	cfg := integrationConfig(5 * time.Minute)
	cfg.Gateway.MaxPayloadBytes = 32
	gateway := newIntegrationGateway(t, cfg, nil)

	body := `{"task_type":"system:ping","data":{"message":"this payload is definitely longer than thirty-two bytes"}}`
	resp := integrationPost(t, gateway.server, body, integrationAPIKey, integrationProducerID)
	if resp.status != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413; body = %s", resp.status, resp.body)
	}

	var errBody errorResponse
	if err := json.Unmarshal(resp.body, &errBody); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if errBody.Code != codePayloadTooLarge {
		t.Fatalf("code = %q, want %q", errBody.Code, codePayloadTooLarge)
	}
}

// TestGatewayAuthFailuresAgainstRedis 验证缺失/未知 Key 返回 401 AUTH_FAILED，
// Key 与 producer 绑定不一致返回 403 PRODUCER_MISMATCH。
func TestGatewayAuthFailuresAgainstRedis(t *testing.T) {
	cfg := integrationConfig(5 * time.Minute)
	gateway := newIntegrationGateway(t, cfg, nil)
	body := `{"task_type":"system:ping","data":{"message":"auth"}}`

	cases := []struct {
		name       string
		apiKey     string
		producerID string
		status     int
		code       string
	}{
		{name: "missing credentials", apiKey: "", producerID: "", status: http.StatusUnauthorized, code: codeAuthFailed},
		{name: "unknown key", apiKey: "unknown-key", producerID: integrationProducerID, status: http.StatusUnauthorized, code: codeAuthFailed},
		{name: "producer mismatch", apiKey: integrationAPIKey, producerID: "another-producer", status: http.StatusForbidden, code: codeProducerMismatch},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp := integrationPost(t, gateway.server, body, tc.apiKey, tc.producerID)
			if resp.status != tc.status {
				t.Fatalf("status = %d, want %d; body = %s", resp.status, tc.status, resp.body)
			}

			var errBody errorResponse
			if err := json.Unmarshal(resp.body, &errBody); err != nil {
				t.Fatalf("unmarshal error body: %v", err)
			}
			if errBody.Code != tc.code {
				t.Fatalf("code = %q, want %q", errBody.Code, tc.code)
			}
		})
	}
}

// TestGatewayRedisUnavailableReturns503 验证发布路径依赖不可用时返回 503 REDIS_UNAVAILABLE。
// 使用关闭端口模拟 Redis 不可达，pinger 固定成功以隔离故障来源。
func TestGatewayRedisUnavailableReturns503(t *testing.T) {
	cfg := integrationConfig(5 * time.Minute)
	cfg.Redis = asynq.RedisClientOpt{
		Addr:         integrationUnreachableAddr,
		DialTimeout:  time.Second,
		ReadTimeout:  time.Second,
		WriteTimeout: time.Second,
	}
	gateway := newIntegrationGateway(t, cfg, integrationStaticPinger{})

	body := `{"task_type":"system:ping","data":{"message":"redis down"}}`
	resp := integrationPost(t, gateway.server, body, integrationAPIKey, integrationProducerID)
	if resp.status != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503; body = %s", resp.status, resp.body)
	}

	var errBody errorResponse
	if err := json.Unmarshal(resp.body, &errBody); err != nil {
		t.Fatalf("unmarshal error body: %v", err)
	}
	if errBody.Code != codeRedisUnavailable {
		t.Fatalf("code = %q, want %q", errBody.Code, codeRedisUnavailable)
	}
}
