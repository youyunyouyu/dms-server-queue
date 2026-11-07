//go:build integration

package worker

import (
	"context"
	"encoding/json"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	asynqadapter "dms-server-queue/internal/adapter/outbound/asynq"
	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
	"dms-server-queue/internal/domain/task"
)

const (
	// integrationRedisAddrEnv 允许 CI 服务容器或无 Docker 的环境复用一次性 Redis。
	integrationRedisAddrEnv = "DMS_QUEUE_TEST_REDIS_ADDR"
	// integrationRedisImage 与既有验收环境保持一致，避免引入第二套 Redis 版本约定。
	integrationRedisImage = "redis:7-alpine"
	// integrationTimeout 是非重试场景的等待上限；重试状态轮询同样使用该值。
	integrationTimeout = 15 * time.Second
)

// integrationRedisAddr 由 TestMain 初始化，指向一次性 Redis 实例。
var integrationRedisAddr string

// TestMain 默认启动一次性 Redis，测试结束后回收；设置地址环境变量时直接复用外部实例。
func TestMain(m *testing.M) {
	if addr := strings.TrimSpace(os.Getenv(integrationRedisAddrEnv)); addr != "" {
		integrationRedisAddr = addr
		log.Printf("integration tests use external redis at %s", integrationRedisAddr)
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
		terminateRedisContainer(container)
		log.Fatalf("resolve redis container host: %v", err)
	}
	port, err := container.MappedPort(ctx, "6379/tcp")
	if err != nil {
		terminateRedisContainer(container)
		log.Fatalf("resolve redis container port: %v", err)
	}
	integrationRedisAddr = net.JoinHostPort(host, port.Port())
	log.Printf("integration redis ready at %s", integrationRedisAddr)

	code := m.Run()

	terminateRedisContainer(container)
	os.Exit(code)
}

// terminateRedisContainer 释放一次性 Redis；失败只记录，避免掩盖测试结果。
func terminateRedisContainer(container testcontainers.Container) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := container.Terminate(ctx); err != nil {
		log.Printf("terminate redis test container: %v", err)
	}
}

// integrationConfig 构造指向一次性 Redis 的强类型配置。
func integrationConfig() config.Config {
	return config.Config{
		Redis:           asynq.RedisClientOpt{Addr: integrationRedisAddr},
		Concurrency:     1,
		Queues:          map[string]int{task.QueueDefault: 1},
		DefaultQueue:    task.QueueDefault,
		ShutdownTimeout: 5 * time.Second,
	}
}

// integrationRecord 保存一次日志调用，便于按消息与字段断言。
type integrationRecord struct {
	msg    string
	fields map[string]any
}

// integrationLogger 是并发安全的日志端口测试替身。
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

// quietAsynqLogger 丢弃 Asynq 内部日志，避免集成测试输出被调度细节淹没。
type quietAsynqLogger struct{}

func (quietAsynqLogger) Debug(...interface{}) {}
func (quietAsynqLogger) Info(...interface{})  {}
func (quietAsynqLogger) Warn(...interface{})  {}
func (quietAsynqLogger) Error(...interface{}) {}
func (quietAsynqLogger) Fatal(...interface{}) {}

// startIntegrationWorker 启动真实 Worker，并返回幂等的停止函数。
func startIntegrationWorker(t *testing.T, cfg config.Config, logger *integrationLogger) func() error {
	t.Helper()

	worker := New(cfg, logger, quietAsynqLogger{}, task.NewRegistry())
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

// TestSystemPingRoundTripAgainstRedis 验证投递适配器到消费适配器的真实 Redis 往返。
func TestSystemPingRoundTripAgainstRedis(t *testing.T) {
	cfg := integrationConfig()
	logger := &integrationLogger{}
	stop := startIntegrationWorker(t, cfg, logger)

	client := asynqadapter.NewClient(cfg.Redis, task.NewRegistry())
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("close asynq client: %v", err)
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	const correlationID = "integration-ping"
	taskID, err := client.EnqueuePing(ctx, cfg.DefaultQueue, correlationID, "hello from integration test")
	if err != nil {
		t.Fatalf("EnqueuePing() error = %v, want nil", err)
	}

	fields := logger.waitFor(t, "task completed", func(fields map[string]any) bool {
		return fields["task_id"] == taskID
	}, integrationTimeout)

	for _, key := range []string{
		"task_id",
		"task_type",
		"queue",
		"producer_id",
		"correlation_id",
		"elapsed_ms",
	} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("log field %q missing from %+v", key, fields)
		}
	}
	if fields["task_type"] != string(task.TypeSystemPing) {
		t.Fatalf("task_type = %v, want %q", fields["task_type"], task.TypeSystemPing)
	}
	if fields["queue"] != cfg.DefaultQueue {
		t.Fatalf("queue = %v, want %q", fields["queue"], cfg.DefaultQueue)
	}
	if fields["producer_id"] != task.DefaultProducerID {
		t.Fatalf("producer_id = %v, want %q", fields["producer_id"], task.DefaultProducerID)
	}
	if fields["correlation_id"] != correlationID {
		t.Fatalf("correlation_id = %v, want %q", fields["correlation_id"], correlationID)
	}

	if err := stop(); err != nil {
		t.Fatalf("worker.Run() error = %v, want nil", err)
	}
	for _, msg := range []string{
		"worker shutting down: stop accepting new tasks",
		"worker waiting for in-flight tasks",
		"worker stopped",
	} {
		logger.waitFor(t, msg, nil, 5*time.Second)
	}
}

// TestFailedTaskRetriedOnceAgainstRedis 验证失败任务进入 retry 后能真实执行一次重试。
func TestFailedTaskRetriedOnceAgainstRedis(t *testing.T) {
	cfg := integrationConfig()
	logger := &integrationLogger{}
	stop := startIntegrationWorker(t, cfg, logger)

	client := asynq.NewClient(cfg.Redis)
	defer func() {
		if err := client.Close(); err != nil {
			t.Errorf("close asynq client: %v", err)
		}
	}()
	inspector := asynq.NewInspector(cfg.Redis)
	defer func() {
		if err := inspector.Close(); err != nil {
			t.Errorf("close asynq inspector: %v", err)
		}
	}()

	// 信封合法但业务载荷类型错误，确保失败发生在 Worker 的 ping 处理器。
	payload, err := json.Marshal(map[string]any{
		"schema_version":  task.SchemaVersion,
		"producer_id":     "integration-test",
		"correlation_id":  "integration-retry",
		"idempotency_key": "",
		"data":            map[string]any{"message": 123},
	})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	info, err := client.Enqueue(
		asynq.NewTask(string(task.TypeSystemPing), payload),
		asynq.Queue(cfg.DefaultQueue),
		asynq.MaxRetry(1),
		asynq.Timeout(10*time.Second),
	)
	if err != nil {
		t.Fatalf("enqueue retry task: %v", err)
	}

	logger.waitFor(t, "task failed", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID && fields["retry_count"] == 0
	}, integrationTimeout)

	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateRetry, integrationTimeout)

	// 不等待默认指数退避，直接把 retry 任务重新调度为 pending，验证第二次执行。
	if err := inspector.RunTask(cfg.DefaultQueue, info.ID); err != nil {
		t.Fatalf("run retry task %s: %v", info.ID, err)
	}

	logger.waitFor(t, "task failed", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID && fields["retry_count"] == 1
	}, integrationTimeout)

	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateArchived, integrationTimeout)

	if err := stop(); err != nil {
		t.Fatalf("worker.Run() error = %v, want nil", err)
	}
}

// waitForTaskState 轮询任务状态，失败时输出最后状态与错误。
func waitForTaskState(t *testing.T, inspector *asynq.Inspector, queue, taskID string, want asynq.TaskState, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastState asynq.TaskState
	var lastErr error
	for {
		info, err := inspector.GetTaskInfo(queue, taskID)
		if err == nil {
			lastErr = nil
			lastState = info.State
			if info.State == want {
				return
			}
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for task %s to reach state %s (last state %s, last error: %v)",
				taskID, want, lastState, lastErr)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
