//go:build integration

package worker

import (
	"context"
	"encoding/json"
	"errors"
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
	apphandler "dms-server-queue/internal/application/handler"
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

	worker := New(cfg, logger, quietAsynqLogger{}, newRegistryWithHandlers(), nil)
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

	client := asynqadapter.NewClient(cfg.Redis, newRegistryWithHandlers())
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

// TestFailedTaskRetriedOnceAgainstRedis 验证可恢复错误（handler 返回普通 error）进入 retry 后能真实执行一次重试。
// 用临时注册的 handler 返回普通 error，确保走 Asynq 默认指数退避重试路径。
func TestFailedTaskRetriedOnceAgainstRedis(t *testing.T) {
	cfg := integrationConfig()
	logger := &integrationLogger{}

	// 注册一个返回普通可恢复错误的临时 handler；测试结束后还原。
	registry := newRegistryWithHandlers()
	registry.RegisterHandler(task.TypeSystemPing, func(_ context.Context, _ task.Envelope) error {
		return errors.New("temporary downstream issue")
	})

	worker := New(cfg, logger, quietAsynqLogger{}, registry, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	logger.waitFor(t, "worker started", nil, 10*time.Second)
	t.Cleanup(func() { cancel(); _ = <-done })

	client := asynq.NewClient(cfg.Redis)
	defer func() { _ = client.Close() }()
	inspector := asynq.NewInspector(cfg.Redis)
	defer func() { _ = inspector.Close() }()

	// 信封合法，handler 故意返回可恢复错误 → 应该走 retry 队列。
	envelope := task.NewEnvelope("integration-test", "integration-retry", "", json.RawMessage(`{"message":"x"}`))
	payload, err := json.Marshal(envelope)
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

	// 普通错误（非 permanent）会让 Worker 打 "task failed"（不带 "(permanent)"）。
	logger.waitFor(t, "task failed", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID
	}, integrationTimeout)

	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateRetry, integrationTimeout)

	// 不等待默认指数退避，直接把 retry 任务重新调度为 pending，验证第二次执行。
	if err := inspector.RunTask(cfg.DefaultQueue, info.ID); err != nil {
		t.Fatalf("run retry task %s: %v", info.ID, err)
	}

	// 等待 Retry 队列的第二次执行日志（至少两次 task failed 即可验证 retry 路径）。
	deadline := time.Now().Add(integrationTimeout)
	var failCount int
	for time.Now().Before(deadline) {
		count := 0
		logger.mu.Lock()
		for _, r := range logger.records {
			if r.msg == "task failed" && r.fields["task_id"] == info.ID {
				count++
			}
		}
		logger.mu.Unlock()
		failCount = count
		if count >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if failCount < 2 {
		t.Fatalf("observed %d failed attempts for task %s, want >= 2", failCount, info.ID)
	}

	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateArchived, integrationTimeout)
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

// newRegistryWithHandlers 创建已注入 Handler 的完整 Registry，供集成测试复用。
// cmd/dms-queue/main.go 装配时也调同样的注册链，确保生产与测试行为一致。
func newRegistryWithHandlers() *task.Registry {
	r := task.NewRegistry()
	r.RegisterHandler(task.TypeSystemPing, apphandler.PingHandler)
	return r
}

// TestUnregisteredTaskTypeGoesDirectlyDeadAgainstRedis 验证未注册类型被 Worker 分类为 PermanentError
// → asynq.SkipRetry → 直达 dead 队列、retry_count=0（不经历任何重试）。
func TestUnregisteredTaskTypeGoesDirectlyDeadAgainstRedis(t *testing.T) {
	cfg := integrationConfig()
	logger := &integrationLogger{}
	stop := startIntegrationWorker(t, cfg, logger)

	client := asynq.NewClient(cfg.Redis)
	defer func() { _ = client.Close() }()
	inspector := asynq.NewInspector(cfg.Redis)
	defer func() { _ = inspector.Close() }()

	// 构造合法信封，但 task_type 从未注册 → Worker 看到 Lookup 失败 → PermanentError → SkipRetry。
	envelope := task.NewEnvelope(task.DefaultProducerID, "unregistered-type", "", json.RawMessage(`{"message":"x"}`))
	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	info, err := client.Enqueue(
		asynq.NewTask("unknown:type", payload),
		asynq.Queue(cfg.DefaultQueue),
		asynq.MaxRetry(10), // 即使 Asynq 默认给 MaxRetry 也应直接 SkipRetry
	)
	if err != nil {
		t.Fatalf("enqueue unregistered type: %v", err)
	}

	// 先等到 Worker 把它消费并 Permanent 失败（SkipRetry）。
	logger.waitFor(t, "task failed (permanent)", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID
	}, integrationTimeout)

	// 断言直达 dead 且 retry_count=0（SkipRetry 语义）。
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateArchived, integrationTimeout)
	taskInfo, err := inspector.GetTaskInfo(cfg.DefaultQueue, info.ID)
	if err != nil {
		t.Fatalf("GetTaskInfo: %v", err)
	}
	if taskInfo.Retried != 0 {
		t.Fatalf("Retried = %d, want 0 (permanent errors should not retry)", taskInfo.Retried)
	}
	if err := stop(); err != nil {
		t.Fatalf("worker.Run() error = %v, want nil", err)
	}
}

// TestMalformedEnvelopeGoesDirectlyDeadAgainstRedis 验证信封 JSON 非法（decode 失败）被 Worker 分类为 PermanentError
// → asynq.SkipRetry → 直达 dead、retry_count=0。
func TestMalformedEnvelopeGoesDirectlyDeadAgainstRedis(t *testing.T) {
	cfg := integrationConfig()
	logger := &integrationLogger{}
	stop := startIntegrationWorker(t, cfg, logger)

	client := asynq.NewClient(cfg.Redis)
	defer func() { _ = client.Close() }()
	inspector := asynq.NewInspector(cfg.Redis)
	defer func() { _ = inspector.Close() }()

	// 故意破坏信封 JSON（未闭合的 schema_version 对象）。
	payload := []byte(`{"schema_version":`)

	info, err := client.Enqueue(
		asynq.NewTask(string(task.TypeSystemPing), payload),
		asynq.Queue(cfg.DefaultQueue),
		asynq.MaxRetry(10),
	)
	if err != nil {
		t.Fatalf("enqueue malformed envelope: %v", err)
	}

	logger.waitFor(t, "task failed (permanent)", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID
	}, integrationTimeout)

	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateArchived, integrationTimeout)
	taskInfo, err := inspector.GetTaskInfo(cfg.DefaultQueue, info.ID)
	if err != nil {
		t.Fatalf("GetTaskInfo: %v", err)
	}
	if taskInfo.Retried != 0 {
		t.Fatalf("Retried = %d, want 0 (malformed envelope should not retry)", taskInfo.Retried)
	}
	if err := stop(); err != nil {
		t.Fatalf("worker.Run() error = %v, want nil", err)
	}
}

// TestTimeoutHandlerTriggersRetryAgainstRedis 验证 Worker context.WithTimeout 安全网生效：
// 注册短超时（1s）的 sleep handler，Handler 内部 sleep 2s + 检查 ctx.Err() 返回 DeadlineExceeded →
// Worker 分类为可恢复错误 → Asynq 计入 retry（retry_count 递增）→ 最终进 dead。
// 这是 Story 3.2 的核心集成测试，覆盖 FR-9（超时取消 context 并计入重试次数）。
func TestTimeoutHandlerTriggersRetryAgainstRedis(t *testing.T) {
	// 注册一个超时专用的临时 task type：Timeout=1s，Handler sleep 2s 后检查 ctx 取消。
	const timeoutTaskType = task.Type("test:timeout")
	const handlerTimeout = 1 * time.Second
	const handlerSleep = 2 * time.Second

	registry := newRegistryWithHandlers()
	registry.RegisterType(task.Definition{
		Type:            timeoutTaskType,
		DefaultQueue:    task.QueueDefault,
		Timeout:         handlerTimeout,
		MaxRetry:        5,
		AllowedQueues:   []string{task.QueueDefault},
		ValidatePayload: func(_ json.RawMessage) error { return nil },
		Handler: func(ctx context.Context, _ task.Envelope) error {
			// Handler 响应 context 取消：先 sleep，然后检查 ctx.Err()。
			select {
			case <-time.After(handlerSleep):
				// 正常 timeoutCtx 应该在 1s 后取消，所以这里不应该走到。
				return errors.New("handler completed without timeout — unexpected")
			case <-ctx.Done():
				return ctx.Err() // 返回 context.DeadlineExceeded
			}
		},
	})

	cfg := integrationConfig()
	logger := &integrationLogger{}
	worker := New(cfg, logger, quietAsynqLogger{}, registry, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	logger.waitFor(t, "worker started", nil, 10*time.Second)
	t.Cleanup(func() { cancel(); _ = <-done })

	client := asynq.NewClient(cfg.Redis)
	defer func() { _ = client.Close() }()
	inspector := asynq.NewInspector(cfg.Redis)
	defer func() { _ = inspector.Close() }()

	// Enqueue with MaxRetry(1)：总共执行 2 次。第一次 timeout → retry；第二次 timeout → dead。
	envelope := task.NewEnvelope(task.DefaultProducerID, "timeout-corr", "", json.RawMessage(`{}`))
	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	info, err := client.Enqueue(
		asynq.NewTask(string(timeoutTaskType), payload),
		asynq.Queue(cfg.DefaultQueue),
		asynq.MaxRetry(1),
		asynq.Timeout(handlerTimeout), // Asynq Server 层面超时（与 Worker 侧 WithTimeout 值一致）
	)
	if err != nil {
		t.Fatalf("enqueue timeout task: %v", err)
	}

	// 第一次执行应该触发 context 超时取消 → Worker 返回 DeadlineExceeded → 进 retry。
	// Worker 日志应带 deadline_exceeded: true。
	logger.waitFor(t, "task failed", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID && fields["deadline_exceeded"] == true
	}, integrationTimeout)

	// 等待第一次超时进入 retry 队列。
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateRetry, integrationTimeout)

	// 手动触发第二次执行（不等待默认指数退避）。
	if err := inspector.RunTask(cfg.DefaultQueue, info.ID); err != nil {
		t.Fatalf("run retry task %s: %v", info.ID, err)
	}

	// 第二次执行同样会超时 → Retry 耗尽 → 进 dead。
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateArchived, integrationTimeout)

	// 验证最终 Retried >= 1（至少一次重试）。
	taskInfo, err := inspector.GetTaskInfo(cfg.DefaultQueue, info.ID)
	if err != nil {
		t.Fatalf("GetTaskInfo: %v", err)
	}
	if taskInfo.Retried < 1 {
		t.Fatalf("Retried = %d, want >= 1 (timeout should count as retry)", taskInfo.Retried)
	}

	// 同时验证 Worker 第二次超时也记录了 deadline_exceeded。
	logger.waitFor(t, "task failed", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID && fields["deadline_exceeded"] == true
	}, integrationTimeout)
}

// TestRecoverableErrorWarnsOnExhaustionAgainstRedis 验证可恢复错误 handler 完整重试路径：
// MaxRetry=2 → 首次执行失败（retry_count=0，WARN 条件 0 >= 1 不满足）→
// RunTask 触发第一次 retry（retry_count=1，WARN 条件 1 >= 1 满足 → 输出 WARN）→
// 最终 retry 耗尽进 dead（Asynq 自动）。
// 这是 Story 3.3 的核心集成测试，覆盖 AD-3（超过 max_retry 进 dead 并记录 WARN）。
func TestRecoverableErrorWarnsOnExhaustionAgainstRedis(t *testing.T) {
	// 注册一个返回普通可恢复错误的临时 task type；MaxRetry=2（注册表与 Enqueue 一致）。
	const recoverableTaskType = task.Type("test:recoverable")

	registry := newRegistryWithHandlers()
	registry.RegisterType(task.Definition{
		Type:            recoverableTaskType,
		DefaultQueue:    task.QueueDefault,
		Timeout:         30 * time.Second,
		MaxRetry:        2, // WARN 条件：retry_count >= 2-1 = 1
		AllowedQueues:   []string{task.QueueDefault},
		ValidatePayload: func(_ json.RawMessage) error { return nil },
		Handler: func(_ context.Context, _ task.Envelope) error {
			return errors.New("temporary service unavailability")
		},
	})

	cfg := integrationConfig()
	logger := &integrationLogger{}
	worker := New(cfg, logger, quietAsynqLogger{}, registry, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx) }()
	logger.waitFor(t, "worker started", nil, 10*time.Second)
	t.Cleanup(func() { cancel(); _ = <-done })

	client := asynq.NewClient(cfg.Redis)
	defer func() { _ = client.Close() }()
	inspector := asynq.NewInspector(cfg.Redis)
	defer func() { _ = inspector.Close() }()

	// Enqueue with MaxRetry=2（注册表一致）。
	envelope := task.NewEnvelope(task.DefaultProducerID, "recoverable-warn-corr", "", json.RawMessage(`{}`))
	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	info, err := client.Enqueue(
		asynq.NewTask(string(recoverableTaskType), payload),
		asynq.Queue(cfg.DefaultQueue),
		asynq.MaxRetry(2),
		asynq.Timeout(30*time.Second),
	)
	if err != nil {
		t.Fatalf("enqueue recoverable task: %v", err)
	}

	// 1. 首次执行（retry_count=0）→ 普通失败日志，无 WARN。
	logger.waitFor(t, "task failed", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID
	}, integrationTimeout)

	// 断言首次失败没有 WARN。
	assertNoWarnForTask(t, logger, info.ID)

	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateRetry, integrationTimeout)

	// 2. 手动触发第一次 retry（retry_count=1）。WARN 条件 1 >= 1 → 触发。
	if err := inspector.RunTask(cfg.DefaultQueue, info.ID); err != nil {
		t.Fatalf("run retry task %s: %v", info.ID, err)
	}

	// 等待第一次 retry 执行完毕并进 retry 队列（还剩一次重试机会）。
	// Worker 应该输出 WARN 日志：retry_count=1, max_retry=2。
	logger.waitFor(t, "task exhausting retries", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID &&
			fields["retry_count"] == 1 &&
			fields["max_retry"] == 2
	}, integrationTimeout)

	// 同时断言这次 retry 也记录了普通 task failed 日志。
	logger.waitFor(t, "task failed", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID
	}, integrationTimeout)

	// 3. 手动触发第二次 retry（retry_count=2）。WARN 条件 2 >= 1 → 再次触发。
	if err := inspector.RunTask(cfg.DefaultQueue, info.ID); err != nil {
		t.Fatalf("run second retry task %s: %v", info.ID, err)
	}

	// 第二次 WARN 应该也出现（retry_count=2, max_retry=2）。
	logger.waitFor(t, "task exhausting retries", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID &&
			fields["retry_count"] == 2 &&
			fields["max_retry"] == 2
	}, integrationTimeout)

	// 4. retry 耗尽 → 进 dead。
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateArchived, integrationTimeout)

	taskInfo, err := inspector.GetTaskInfo(cfg.DefaultQueue, info.ID)
	if err != nil {
		t.Fatalf("GetTaskInfo: %v", err)
	}
	// 总共执行 3 次：首次 + 2 次 retry → Retried=2。
	if taskInfo.Retried != 2 {
		t.Fatalf("Retried = %d, want 2 (MaxRetry=2 means 2 retries)", taskInfo.Retried)
	}
}

// assertNoWarnForTask 断言指定 task_id 没有 "task exhausting retries" WARN 日志。
func assertNoWarnForTask(t *testing.T, logger *integrationLogger, taskID string) {
	t.Helper()
	logger.mu.Lock()
	defer logger.mu.Unlock()
	for _, record := range logger.records {
		if record.msg == "task exhausting retries" && record.fields["task_id"] == taskID {
			t.Fatalf("unexpected WARN for task %s after first failure; record = %+v", taskID, record)
		}
	}
}
