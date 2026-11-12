//go:build integration

package worker

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/hibiken/asynq"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	asynqadapter "dms-server-queue/internal/adapter/outbound/asynq"
	mysqladapter "dms-server-queue/internal/adapter/outbound/mysql"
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

	// integrationMySQLDSNEnv 允许复用外部一次性 MySQL；未设置时尝试 Testcontainers。
	integrationMySQLDSNEnv = "DMS_QUEUE_TEST_MYSQL_DSN"
	// integrationMySQLImage 与历史适配器集成测试保持一致。
	integrationMySQLImage = "mysql:8.4"
	// 一次性容器凭据仅存在于测试进程，不进入仓库配置。
	integrationMySQLUser     = "root"
	integrationMySQLPassword = "integration-secret"
	integrationMySQLDatabase = "dms_queue_test"
)

// integrationRedisAddr 由 TestMain 初始化，指向一次性 Redis 实例。
var integrationRedisAddr string

// 以下变量由 TestMain 初始化；MySQL 不可用时 skipReason 非空，历史相关用例 Skip。
var (
	integrationMySQLConfig     config.MySQLConfig
	integrationMySQLDB         *sql.DB
	integrationMySQLSkipReason string
)

// TestMain 默认启动一次性 Redis，测试结束后回收；设置地址环境变量时直接复用外部实例。
// MySQL 为可选项：未设置 DSN 时尝试 Testcontainers，失败只记录原因，不阻塞非历史用例。
func TestMain(m *testing.M) {
	ctx := context.Background()

	addr := strings.TrimSpace(os.Getenv(integrationRedisAddrEnv))
	if addr != "" {
		integrationRedisAddr = addr
		log.Printf("integration tests use external redis at %s", integrationRedisAddr)
		setupIntegrationMySQL(ctx)
		code := m.Run()
		teardownIntegrationMySQL()
		os.Exit(code)
	}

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

	setupIntegrationMySQL(ctx)

	code := m.Run()

	teardownIntegrationMySQL()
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

// integrationMySQLContainer 仅在 TestMain 启动 Testcontainers 时非空。
var integrationMySQLContainer testcontainers.Container

// setupIntegrationMySQL 准备可选的 MySQL（历史终态验证用）。
// 优先复用 DMS_QUEUE_TEST_MYSQL_DSN；否则尝试 Testcontainers。
// 任何失败都只记录原因并让历史用例 Skip，不影响 Redis 相关用例与 CI。
func setupIntegrationMySQL(ctx context.Context) {
	dsn := strings.TrimSpace(os.Getenv(integrationMySQLDSNEnv))
	if dsn == "" {
		container, containerDSN, err := startIntegrationMySQLContainer(ctx)
		if err != nil {
			// 容器可能已创建但启动/解析端口失败，先回收，避免 Testcontainers 泄漏。
			if container != nil {
				terminateCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
				if terminateErr := container.Terminate(terminateCtx); terminateErr != nil {
					log.Printf("terminate mysql test container: %v", terminateErr)
				}
				cancel()
			}
			integrationMySQLSkipReason = fmt.Sprintf("mysql unavailable（设置 %s 或启动 Docker 后重试）: %v", integrationMySQLDSNEnv, err)
			log.Printf("skip worker history integration tests: %s", integrationMySQLSkipReason)
			return
		}
		integrationMySQLContainer = container
		dsn = containerDSN
	}

	cfg, normalizedDSN, err := integrationMySQLConfigFromDSN(dsn)
	if err != nil {
		integrationMySQLSkipReason = fmt.Sprintf("derive mysql config from DSN: %v", err)
		log.Printf("skip worker history integration tests: %s", integrationMySQLSkipReason)
		teardownIntegrationMySQL()
		return
	}

	db, err := sql.Open("mysql", normalizedDSN)
	if err != nil {
		integrationMySQLSkipReason = fmt.Sprintf("open mysql: %v", err)
		log.Printf("skip worker history integration tests: %s", integrationMySQLSkipReason)
		teardownIntegrationMySQL()
		return
	}
	if err := waitForIntegrationMySQL(db, 120*time.Second); err != nil {
		integrationMySQLSkipReason = fmt.Sprintf("wait for mysql ready: %v", err)
		log.Printf("skip worker history integration tests: %s", integrationMySQLSkipReason)
		_ = db.Close()
		teardownIntegrationMySQL()
		return
	}
	if err := applyIntegrationMigrations(db); err != nil {
		integrationMySQLSkipReason = fmt.Sprintf("apply migrations: %v", err)
		log.Printf("skip worker history integration tests: %s", integrationMySQLSkipReason)
		_ = db.Close()
		teardownIntegrationMySQL()
		return
	}

	integrationMySQLConfig = cfg
	integrationMySQLDB = db
	log.Printf("integration mysql ready for history assertions")
}

// teardownIntegrationMySQL 释放迁移连接与一次性容器；失败只记录。
func teardownIntegrationMySQL() {
	if integrationMySQLDB != nil {
		if err := integrationMySQLDB.Close(); err != nil {
			log.Printf("close mysql migration connection: %v", err)
		}
		integrationMySQLDB = nil
	}
	if integrationMySQLContainer != nil {
		terminateCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := integrationMySQLContainer.Terminate(terminateCtx); err != nil {
			log.Printf("terminate mysql test container: %v", err)
		}
		integrationMySQLContainer = nil
	}
}

// startIntegrationMySQLContainer 启动一次性 MySQL，并返回 root 连接串。
func startIntegrationMySQLContainer(ctx context.Context) (testcontainers.Container, string, error) {
	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        integrationMySQLImage,
			ExposedPorts: []string{"3306/tcp"},
			Env: map[string]string{
				"MYSQL_ROOT_PASSWORD": integrationMySQLPassword,
				"MYSQL_DATABASE":      integrationMySQLDatabase,
			},
			WaitingFor: wait.ForListeningPort("3306/tcp").WithStartupTimeout(180 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		return nil, "", fmt.Errorf("run container: %w", err)
	}

	host, err := container.Host(ctx)
	if err != nil {
		return container, "", fmt.Errorf("resolve container host: %w", err)
	}
	port, err := container.MappedPort(ctx, "3306/tcp")
	if err != nil {
		return container, "", fmt.Errorf("resolve container port: %w", err)
	}

	dsn := fmt.Sprintf("%s:%s@tcp(%s)/%s?parseTime=true&loc=UTC&charset=utf8mb4",
		integrationMySQLUser,
		integrationMySQLPassword,
		net.JoinHostPort(host, port.Port()),
		integrationMySQLDatabase,
	)
	return container, dsn, nil
}

// integrationMySQLConfigFromDSN 反解强类型配置，并强制 parseTime/loc 以正确扫描 DATETIME。
func integrationMySQLConfigFromDSN(dsn string) (config.MySQLConfig, string, error) {
	parsed, err := mysqldriver.ParseDSN(dsn)
	if err != nil {
		return config.MySQLConfig{}, "", fmt.Errorf("parse DSN: %w", err)
	}
	if parsed.DBName == "" {
		return config.MySQLConfig{}, "", fmt.Errorf("DSN must include a database name")
	}

	host, portText, err := net.SplitHostPort(parsed.Addr)
	if err != nil {
		return config.MySQLConfig{}, "", fmt.Errorf("DSN address must be host:port: %w", err)
	}
	portNumber, err := strconv.Atoi(portText)
	if err != nil {
		return config.MySQLConfig{}, "", fmt.Errorf("DSN port %q is not numeric: %w", portText, err)
	}

	parsed.ParseTime = true
	parsed.Loc = time.UTC

	return config.MySQLConfig{
		Enabled:         true,
		Host:            host,
		Port:            portNumber,
		Database:        parsed.DBName,
		Username:        parsed.User,
		Password:        parsed.Passwd,
		MaxOpenConns:    10,
		MaxIdleConns:    5,
		ConnMaxLifetime: time.Hour,
		WriteTimeout:    2 * time.Second,
	}, parsed.FormatDSN(), nil
}

// waitForIntegrationMySQL 轮询 Ping，避免依赖容器日志文本。
func waitForIntegrationMySQL(db *sql.DB, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var lastErr error
	for {
		pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := db.PingContext(pingCtx)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
		if time.Now().After(deadline) {
			return fmt.Errorf("mysql not ready after %s: %w", timeout, lastErr)
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// applyIntegrationMigrations 按文件名顺序执行 migrations/*.sql。
// 复用外部 MySQL 时 0002 可能已执行过，MySQL 1060（重复列）视为已应用。
func applyIntegrationMigrations(db *sql.DB) error {
	paths, err := filepath.Glob(filepath.Join("..", "..", "..", "..", "migrations", "*.sql"))
	if err != nil {
		return fmt.Errorf("glob migrations: %w", err)
	}
	if len(paths) == 0 {
		return fmt.Errorf("no migration files found")
	}
	for _, path := range paths {
		content, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read migration %s: %w", filepath.Base(path), err)
		}
		if _, err := db.Exec(string(content)); err != nil {
			var mysqlErr *mysqldriver.MySQLError
			if errors.As(err, &mysqlErr) && mysqlErr.Number == 1060 {
				log.Printf("migration %s already applied, continue", filepath.Base(path))
				continue
			}
			return fmt.Errorf("apply migration %s: %w", filepath.Base(path), err)
		}
	}
	return nil
}

// newIntegrationHistory 构造真实 MySQL 历史适配器，并在用例开始前清空历史表。
// MySQL 不可用时 Skip 当前用例，而不是让整个集成测试失败。
func newIntegrationHistory(t *testing.T, logger port.Logger) *mysqladapter.History {
	t.Helper()
	if integrationMySQLSkipReason != "" {
		t.Skip(integrationMySQLSkipReason)
	}
	if _, err := integrationMySQLDB.Exec("DELETE FROM queue_task_history"); err != nil {
		t.Fatalf("reset queue_task_history: %v", err)
	}
	history, err := mysqladapter.New(integrationMySQLConfig, logger)
	if err != nil {
		t.Fatalf("mysql history New() error = %v, want nil", err)
	}
	t.Cleanup(func() {
		if err := history.Close(); err != nil {
			t.Errorf("history.Close() error = %v", err)
		}
	})
	return history
}

// countHistoryRows 返回指定 task_id 的历史行数。
func countHistoryRows(t *testing.T, taskID string) int {
	t.Helper()
	var count int
	if err := integrationMySQLDB.QueryRow(
		`SELECT COUNT(*) FROM queue_task_history WHERE task_id = ?`, taskID).Scan(&count); err != nil {
		t.Fatalf("count history rows for %s: %v", taskID, err)
	}
	return count
}

// waitForHistoryRow 轮询等待历史行出现，返回 status/retry_count/error_message。
func waitForHistoryRow(t *testing.T, taskID string) (string, int, sql.NullString) {
	t.Helper()
	deadline := time.Now().Add(integrationTimeout)
	var lastErr error
	for {
		var (
			status     string
			retryCount int
			errorMsg   sql.NullString
		)
		err := integrationMySQLDB.QueryRow(
			`SELECT status, retry_count, error_message FROM queue_task_history WHERE task_id = ?`, taskID).
			Scan(&status, &retryCount, &errorMsg)
		if err == nil {
			return status, retryCount, errorMsg
		}
		lastErr = err
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for history row of task %s: %v", taskID, lastErr)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitForTaskFailureCount 轮询等待指定任务的 "task failed" 日志累计到 want 条。
func waitForTaskFailureCount(t *testing.T, logger *integrationLogger, taskID string, want int) {
	t.Helper()
	deadline := time.Now().Add(integrationTimeout)
	for {
		logger.mu.Lock()
		count := 0
		for _, record := range logger.records {
			if record.msg == "task failed" && record.fields["task_id"] == taskID {
				count++
			}
		}
		logger.mu.Unlock()
		if count >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("observed %d 'task failed' logs for task %s, want >= %d", count, taskID, want)
		}
		time.Sleep(20 * time.Millisecond)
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
	return startIntegrationWorkerWithHistory(t, cfg, logger, nil)
}

// startIntegrationWorkerWithHistory 启动注入了指定历史端口的真实 Worker。
func startIntegrationWorkerWithHistory(t *testing.T, cfg config.Config, logger *integrationLogger, history port.TaskHistory) func() error {
	t.Helper()
	return startIntegrationWorkerWithRegistry(t, cfg, logger, newRegistryWithHandlers(), history)
}

// startIntegrationWorkerWithRegistry 启动使用自定义注册表的真实 Worker，
// 便于集成测试注册临时任务类型并注入历史端口。
func startIntegrationWorkerWithRegistry(t *testing.T, cfg config.Config, logger *integrationLogger, registry *task.Registry, history port.TaskHistory) func() error {
	t.Helper()

	worker := New(cfg, logger, quietAsynqLogger{}, registry, history)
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

// ---------- 最终失败终态写入历史（真实 Redis + MySQL） ----------

// TestPermanentFailureWritesFailedHistory 验证永久错误直达 dead 且只写一条 failed 历史。
func TestPermanentFailureWritesFailedHistory(t *testing.T) {
	cfg := integrationConfig()
	logger := &integrationLogger{}
	history := newIntegrationHistory(t, logger)
	stop := startIntegrationWorkerWithHistory(t, cfg, logger, history)

	client := asynq.NewClient(cfg.Redis)
	defer func() { _ = client.Close() }()
	inspector := asynq.NewInspector(cfg.Redis)
	defer func() { _ = inspector.Close() }()

	envelope := task.NewEnvelope(task.DefaultProducerID, "permanent-history", "", json.RawMessage(`{"message":"x"}`))
	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	info, err := client.Enqueue(
		asynq.NewTask("unknown:type", payload),
		asynq.Queue(cfg.DefaultQueue),
		asynq.MaxRetry(10),
	)
	if err != nil {
		t.Fatalf("enqueue unknown type: %v", err)
	}

	logger.waitFor(t, "task failed (permanent)", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID
	}, integrationTimeout)
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateArchived, integrationTimeout)

	status, _, errorMessage := waitForHistoryRow(t, info.ID)
	if status != port.TaskHistoryStatusFailed {
		t.Fatalf("history status = %q, want %q", status, port.TaskHistoryStatusFailed)
	}
	if !errorMessage.Valid || !strings.Contains(errorMessage.String, "not registered") {
		t.Fatalf("error_message = %+v, want contains 'not registered'", errorMessage)
	}
	if got := countHistoryRows(t, info.ID); got != 1 {
		t.Fatalf("history rows = %d, want 1", got)
	}

	if err := stop(); err != nil {
		t.Fatalf("worker.Run() error = %v, want nil", err)
	}
}

// TestRecoverableFailureWritesHistoryOnlyWhenRetriesExhausted 验证 MaxRetry=2 时：
// 前两次失败不写历史，第三次（归档）写且只写一条 failed，retry_count=2。
func TestRecoverableFailureWritesHistoryOnlyWhenRetriesExhausted(t *testing.T) {
	const recoverableTaskType = task.Type("test:history:recoverable")

	registry := newRegistryWithHandlers()
	registry.RegisterType(task.Definition{
		Type:            recoverableTaskType,
		DefaultQueue:    task.QueueDefault,
		Timeout:         30 * time.Second,
		MaxRetry:        2,
		AllowedQueues:   []string{task.QueueDefault},
		ValidatePayload: func(_ json.RawMessage) error { return nil },
		Handler: func(_ context.Context, _ task.Envelope) error {
			return errors.New("temporary history failure")
		},
	})

	cfg := integrationConfig()
	logger := &integrationLogger{}
	history := newIntegrationHistory(t, logger)
	stop := startIntegrationWorkerWithRegistry(t, cfg, logger, registry, history)

	client := asynq.NewClient(cfg.Redis)
	defer func() { _ = client.Close() }()
	inspector := asynq.NewInspector(cfg.Redis)
	defer func() { _ = inspector.Close() }()

	envelope := task.NewEnvelope(task.DefaultProducerID, "recoverable-history", "", json.RawMessage(`{}`))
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

	// 第一次失败（retry_count=0）→ 中间重试，不应写历史。
	waitForTaskFailureCount(t, logger, info.ID, 1)
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateRetry, integrationTimeout)
	if got := countHistoryRows(t, info.ID); got != 0 {
		t.Fatalf("history rows after first attempt = %d, want 0", got)
	}

	// 第二次失败（retry_count=1）→ 仍是中间重试。
	if err := inspector.RunTask(cfg.DefaultQueue, info.ID); err != nil {
		t.Fatalf("run first retry task %s: %v", info.ID, err)
	}
	waitForTaskFailureCount(t, logger, info.ID, 2)
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateRetry, integrationTimeout)
	if got := countHistoryRows(t, info.ID); got != 0 {
		t.Fatalf("history rows after second attempt = %d, want 0", got)
	}

	// 第三次失败（retry_count=2，重试耗尽）→ 归档并写一条 failed。
	if err := inspector.RunTask(cfg.DefaultQueue, info.ID); err != nil {
		t.Fatalf("run second retry task %s: %v", info.ID, err)
	}
	waitForTaskFailureCount(t, logger, info.ID, 3)
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateArchived, integrationTimeout)

	status, retryCount, errorMessage := waitForHistoryRow(t, info.ID)
	if status != port.TaskHistoryStatusFailed {
		t.Fatalf("history status = %q, want %q", status, port.TaskHistoryStatusFailed)
	}
	if retryCount != 2 {
		t.Fatalf("history retry_count = %d, want 2", retryCount)
	}
	if !errorMessage.Valid || !strings.Contains(errorMessage.String, "temporary history failure") {
		t.Fatalf("error_message = %+v, want contains 'temporary history failure'", errorMessage)
	}
	if got := countHistoryRows(t, info.ID); got != 1 {
		t.Fatalf("history rows = %d, want 1", got)
	}

	if err := stop(); err != nil {
		t.Fatalf("worker.Run() error = %v, want nil", err)
	}
}

// TestTimeoutExhaustionWritesFailedHistory 验证超时耗尽时写 failed 且 error_message 含超时原因。
func TestTimeoutExhaustionWritesFailedHistory(t *testing.T) {
	const timeoutTaskType = task.Type("test:history:timeout")
	const handlerTimeout = 1 * time.Second

	registry := newRegistryWithHandlers()
	registry.RegisterType(task.Definition{
		Type:            timeoutTaskType,
		DefaultQueue:    task.QueueDefault,
		Timeout:         handlerTimeout,
		MaxRetry:        1,
		AllowedQueues:   []string{task.QueueDefault},
		ValidatePayload: func(_ json.RawMessage) error { return nil },
		Handler: func(ctx context.Context, _ task.Envelope) error {
			<-ctx.Done()
			return ctx.Err()
		},
	})

	cfg := integrationConfig()
	logger := &integrationLogger{}
	history := newIntegrationHistory(t, logger)
	stop := startIntegrationWorkerWithRegistry(t, cfg, logger, registry, history)

	client := asynq.NewClient(cfg.Redis)
	defer func() { _ = client.Close() }()
	inspector := asynq.NewInspector(cfg.Redis)
	defer func() { _ = inspector.Close() }()

	envelope := task.NewEnvelope(task.DefaultProducerID, "timeout-history", "", json.RawMessage(`{}`))
	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	info, err := client.Enqueue(
		asynq.NewTask(string(timeoutTaskType), payload),
		asynq.Queue(cfg.DefaultQueue),
		asynq.MaxRetry(1),
		asynq.Timeout(handlerTimeout),
	)
	if err != nil {
		t.Fatalf("enqueue timeout task: %v", err)
	}

	// 第一次超时（retry_count=0）→ 中间重试，不写历史。
	logger.waitFor(t, "task failed", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID && fields["deadline_exceeded"] == true
	}, integrationTimeout)
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateRetry, integrationTimeout)
	if got := countHistoryRows(t, info.ID); got != 0 {
		t.Fatalf("history rows after first timeout = %d, want 0", got)
	}

	// 第二次超时（retry_count=1，重试耗尽）→ 归档并写 failed。
	if err := inspector.RunTask(cfg.DefaultQueue, info.ID); err != nil {
		t.Fatalf("run timeout retry task %s: %v", info.ID, err)
	}
	waitForTaskFailureCount(t, logger, info.ID, 2)
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateArchived, integrationTimeout)

	status, retryCount, errorMessage := waitForHistoryRow(t, info.ID)
	if status != port.TaskHistoryStatusFailed {
		t.Fatalf("history status = %q, want %q", status, port.TaskHistoryStatusFailed)
	}
	if retryCount != 1 {
		t.Fatalf("history retry_count = %d, want 1", retryCount)
	}
	if !errorMessage.Valid || !strings.Contains(errorMessage.String, "deadline exceeded") {
		t.Fatalf("error_message = %+v, want contains 'deadline exceeded'", errorMessage)
	}

	if err := stop(); err != nil {
		t.Fatalf("worker.Run() error = %v, want nil", err)
	}
}

// TestHistoryWriteFailureKeepsArchiveSemantics 验证历史适配器不可用时：
// 任务仍按原语义归档，Worker 只输出 WARN，且不产生历史行。
func TestHistoryWriteFailureKeepsArchiveSemantics(t *testing.T) {
	cfg := integrationConfig()
	logger := &integrationLogger{}
	history := newIntegrationHistory(t, logger)
	// 主动关闭适配器，模拟 MySQL 瞬时不可用 / 连接池已关闭。
	if err := history.Close(); err != nil {
		t.Fatalf("close history: %v", err)
	}
	stop := startIntegrationWorkerWithHistory(t, cfg, logger, history)

	client := asynq.NewClient(cfg.Redis)
	defer func() { _ = client.Close() }()
	inspector := asynq.NewInspector(cfg.Redis)
	defer func() { _ = inspector.Close() }()

	envelope := task.NewEnvelope(task.DefaultProducerID, "history-write-fail", "", json.RawMessage(`{"message":"x"}`))
	payload, err := json.Marshal(envelope)
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}

	info, err := client.Enqueue(
		asynq.NewTask("unknown:type", payload),
		asynq.Queue(cfg.DefaultQueue),
		asynq.MaxRetry(10),
	)
	if err != nil {
		t.Fatalf("enqueue unknown type: %v", err)
	}

	logger.waitFor(t, "task failed (permanent)", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID
	}, integrationTimeout)
	waitForTaskState(t, inspector, cfg.DefaultQueue, info.ID, asynq.TaskStateArchived, integrationTimeout)
	logger.waitFor(t, "task history write failed", func(fields map[string]any) bool {
		return fields["task_id"] == info.ID
	}, integrationTimeout)

	if got := countHistoryRows(t, info.ID); got != 0 {
		t.Fatalf("history rows = %d, want 0 when history adapter is closed", got)
	}

	if err := stop(); err != nil {
		t.Fatalf("worker.Run() error = %v, want nil", err)
	}
}
