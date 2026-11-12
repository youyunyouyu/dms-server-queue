//go:build integration

package mysql

import (
	"context"
	"database/sql"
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
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
)

const (
	// integrationDSNEnv 允许已有一次性 MySQL 的环境复用连接串，避免必须启动 Testcontainers。
	integrationDSNEnv = "DMS_QUEUE_TEST_MYSQL_DSN"
	// integrationMySQLImage 固定版本，避免 latest 漂移；与最小支持版本 8.0 保持同一大版本。
	integrationMySQLImage = "mysql:8.4"
	// 一次性容器使用的凭据仅存在于测试进程，不进入仓库配置。
	integrationMySQLUser     = "root"
	integrationMySQLPassword = "integration-secret"
	integrationMySQLDatabase = "dms_queue_test"
)

// integrationConfig 由 TestMain 初始化，供各测试构造生产适配器。
var integrationConfig config.MySQLConfig

// integrationDB 仅用于 TestMain 执行 migration 与测试内查询断言。
var integrationDB *sql.DB

// integrationSkipReason 非空表示当前环境没有可用的 MySQL（无 Docker 且未设置 DSN），
// 相关用例统一 Skip，避免 CI 因环境缺失 Fatal。
var integrationSkipReason string

// TestMain 默认启动一次性 MySQL 并执行 migrations；设置 DSN 环境变量时复用外部实例。
// 两者都不可用时只记录原因并继续，让各用例自行 Skip。
func TestMain(m *testing.M) {
	ctx := context.Background()

	dsn := strings.TrimSpace(os.Getenv(integrationDSNEnv))
	var container testcontainers.Container
	if dsn == "" {
		var err error
		container, dsn, err = startMySQLContainer(ctx)
		if err != nil {
			integrationSkipReason = fmt.Sprintf("mysql unavailable（设置 %s 或启动 Docker 后重试）: %v", integrationDSNEnv, err)
			log.Printf("skip mysql history integration tests: %s", integrationSkipReason)
			os.Exit(m.Run())
		}
	} else {
		log.Printf("integration tests use external mysql")
	}

	cleanup := func() {
		if container != nil {
			terminateCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := container.Terminate(terminateCtx); err != nil {
				log.Printf("terminate mysql test container: %v", err)
			}
		}
	}

	cfg, normalizedDSN, err := configFromDSN(dsn)
	if err != nil {
		cleanup()
		log.Fatalf("derive mysql config from DSN: %v", err)
	}
	integrationConfig = cfg

	db, err := sql.Open("mysql", normalizedDSN)
	if err != nil {
		cleanup()
		log.Fatalf("open mysql for migrations: %v", err)
	}
	if err := waitForMySQL(db, 120*time.Second); err != nil {
		_ = db.Close()
		cleanup()
		log.Fatalf("wait for mysql ready: %v", err)
	}
	if err := applyMigrations(db); err != nil {
		_ = db.Close()
		cleanup()
		log.Fatalf("apply migrations: %v", err)
	}
	integrationDB = db

	code := m.Run()

	if err := db.Close(); err != nil {
		log.Printf("close mysql migration connection: %v", err)
	}
	cleanup()
	os.Exit(code)
}

// startMySQLContainer 启动一次性 MySQL，并返回 root 连接串。
func startMySQLContainer(ctx context.Context) (testcontainers.Container, string, error) {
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

// configFromDSN 反解出强类型配置，并强制 parseTime/loc 以保证 DATETIME 能扫描为 time.Time。
func configFromDSN(dsn string) (config.MySQLConfig, string, error) {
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

// waitForMySQL 轮询 Ping，避免依赖容器日志文本。
func waitForMySQL(db *sql.DB, timeout time.Duration) error {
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

// applyMigrations 按文件名顺序执行 migrations/*.sql。
func applyMigrations(db *sql.DB) error {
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
			// 复用外部 MySQL 时迁移可能已执行过；MySQL 1060 = Duplicate column name，视为已应用。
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

// logEntry 保存一次日志调用。
type logEntry struct {
	msg    string
	fields map[string]any
}

// testLogger 是并发安全的日志端口替身，只关心 WARN 断言。
type testLogger struct {
	mu      sync.Mutex
	records []logEntry
}

func (l *testLogger) Debug(string, ...port.Field) {}
func (l *testLogger) Info(string, ...port.Field)  {}
func (l *testLogger) Error(string, ...port.Field) {}

func (l *testLogger) Warn(msg string, fields ...port.Field) {
	values := make(map[string]any, len(fields))
	for _, field := range fields {
		values[field.Key] = field.Value
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records = append(l.records, logEntry{msg: msg, fields: values})
}

// findWarn 返回第一条匹配消息与 task_id 的 WARN 记录。
func (l *testLogger) findWarn(msg, taskID string) (map[string]any, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, record := range l.records {
		if record.msg == msg && record.fields["task_id"] == taskID {
			return record.fields, true
		}
	}
	return nil, false
}

// requireMySQL 在没有可用 MySQL 时跳过用例（无 Docker 且未设置 DSN）。
func requireMySQL(t *testing.T) {
	t.Helper()
	if integrationSkipReason != "" {
		t.Skip(integrationSkipReason)
	}
}

// newHistory 构造生产适配器并注册关闭；每个用例开始前清空历史表，避免相互污染。
func newHistory(t *testing.T, logger port.Logger) *History {
	t.Helper()
	requireMySQL(t)
	if _, err := integrationDB.Exec("DELETE FROM queue_task_history"); err != nil {
		t.Fatalf("reset queue_task_history: %v", err)
	}
	history, err := New(integrationConfig, logger)
	if err != nil {
		t.Fatalf("New() error = %v, want nil", err)
	}
	t.Cleanup(func() {
		if err := history.Close(); err != nil {
			t.Errorf("Close() error = %v", err)
		}
	})
	return history
}

// sampleRecord 构造一条字段齐全的成功终态记录。
func sampleRecord(taskID string) port.TaskHistoryRecord {
	startedAt := time.Date(2026, 11, 11, 10, 0, 0, 0, time.UTC)
	return port.TaskHistoryRecord{
		TaskID:        taskID,
		TaskType:      "system:ping",
		Queue:         "default",
		ProducerID:    "php-dms-server",
		CorrelationID: "corr-" + taskID,
		RetryCount:    0,
		StartedAt:     startedAt,
		CompletedAt:   startedAt.Add(1500 * time.Millisecond),
		DurationMS:    1500,
		Data:          []byte(`{"message":"hello"}`),
		Status:        port.TaskHistoryStatusSucceeded,
	}
}

// TestRecordSuccessWritesRow 覆盖成功终态写入的字段完整性。
func TestRecordSuccessWritesRow(t *testing.T) {
	history := newHistory(t, &testLogger{})
	record := sampleRecord("task-success")

	if err := history.Record(context.Background(), record); err != nil {
		t.Fatalf("Record() error = %v, want nil", err)
	}

	var (
		gotTaskType    string
		gotQueue       string
		gotProducerID  string
		gotCorrelation string
		gotRetryCount  int
		gotStatus      string
		gotStartedAt   time.Time
		gotCompletedAt time.Time
		gotDurationMS  int64
		gotMessage     sql.NullString
		gotTruncated   int
		gotError       sql.NullString
	)
	err := integrationDB.QueryRow(`
		SELECT task_type, queue, producer_id, correlation_id, retry_count, status,
		       started_at, completed_at, duration_ms,
		       JSON_UNQUOTE(JSON_EXTRACT(data, '$.message')), data_truncated, error_message
		FROM queue_task_history WHERE task_id = ?`, record.TaskID).
		Scan(&gotTaskType, &gotQueue, &gotProducerID, &gotCorrelation, &gotRetryCount, &gotStatus,
			&gotStartedAt, &gotCompletedAt, &gotDurationMS, &gotMessage, &gotTruncated, &gotError)
	if err != nil {
		t.Fatalf("query history row: %v", err)
	}

	if gotTaskType != record.TaskType || gotQueue != record.Queue || gotProducerID != record.ProducerID {
		t.Fatalf("row = %q/%q/%q, want %q/%q/%q", gotTaskType, gotQueue, gotProducerID,
			record.TaskType, record.Queue, record.ProducerID)
	}
	if gotCorrelation != record.CorrelationID || gotRetryCount != record.RetryCount {
		t.Fatalf("correlation/retry = %q/%d, want %q/%d", gotCorrelation, gotRetryCount, record.CorrelationID, record.RetryCount)
	}
	if gotStatus != port.TaskHistoryStatusSucceeded {
		t.Fatalf("status = %q, want %q", gotStatus, port.TaskHistoryStatusSucceeded)
	}
	if !gotStartedAt.Equal(record.StartedAt) || !gotCompletedAt.Equal(record.CompletedAt) {
		t.Fatalf("times = %v/%v, want %v/%v", gotStartedAt, gotCompletedAt, record.StartedAt, record.CompletedAt)
	}
	if gotDurationMS != record.DurationMS {
		t.Fatalf("duration_ms = %d, want %d", gotDurationMS, record.DurationMS)
	}
	if !gotMessage.Valid || gotMessage.String != "hello" {
		t.Fatalf("data.message = %+v, want original JSON payload value", gotMessage)
	}
	if gotTruncated != 0 {
		t.Fatalf("data_truncated = %d, want 0", gotTruncated)
	}
	if gotError.Valid {
		t.Fatalf("error_message = %q, want NULL for succeeded record", gotError.String)
	}
}

// TestRecordFailedWritesErrorMessage 覆盖最终失败终态：status=failed 且 error_message 往返一致。
func TestRecordFailedWritesErrorMessage(t *testing.T) {
	history := newHistory(t, &testLogger{})
	record := sampleRecord("task-failed")
	record.Status = port.TaskHistoryStatusFailed
	record.RetryCount = 2
	record.ErrorMessage = "context deadline exceeded"

	if err := history.Record(context.Background(), record); err != nil {
		t.Fatalf("Record() error = %v, want nil", err)
	}

	var (
		gotStatus     string
		gotRetryCount int
		gotError      sql.NullString
		gotMessage    sql.NullString
	)
	err := integrationDB.QueryRow(`
		SELECT status, retry_count, error_message, JSON_UNQUOTE(JSON_EXTRACT(data, '$.message'))
		FROM queue_task_history WHERE task_id = ?`, record.TaskID).
		Scan(&gotStatus, &gotRetryCount, &gotError, &gotMessage)
	if err != nil {
		t.Fatalf("query failed history row: %v", err)
	}

	if gotStatus != port.TaskHistoryStatusFailed {
		t.Fatalf("status = %q, want %q", gotStatus, port.TaskHistoryStatusFailed)
	}
	if gotRetryCount != 2 {
		t.Fatalf("retry_count = %d, want 2", gotRetryCount)
	}
	if !gotError.Valid || gotError.String != record.ErrorMessage {
		t.Fatalf("error_message = %+v, want %q", gotError, record.ErrorMessage)
	}
	// data 保持原样入库（2026-11-11 用户决策），不因失败而丢弃。
	if !gotMessage.Valid || gotMessage.String != "hello" {
		t.Fatalf("data.message = %+v, want original payload", gotMessage)
	}
}

// TestRecordUpsertsSingleRow 覆盖同一 task_id 重复写入：仍只有一行且为最后一次终态。
func TestRecordUpsertsSingleRow(t *testing.T) {
	history := newHistory(t, &testLogger{})
	record := sampleRecord("task-upsert")

	if err := history.Record(context.Background(), record); err != nil {
		t.Fatalf("first Record() error = %v", err)
	}

	record.Queue = "critical"
	record.RetryCount = 2
	record.DurationMS = 2600
	record.CompletedAt = record.StartedAt.Add(2600 * time.Millisecond)
	record.Data = []byte(`{"message":"second"}`)
	if err := history.Record(context.Background(), record); err != nil {
		t.Fatalf("second Record() error = %v", err)
	}

	var count int
	if err := integrationDB.QueryRow(`SELECT COUNT(*) FROM queue_task_history WHERE task_id = ?`, record.TaskID).Scan(&count); err != nil {
		t.Fatalf("count history rows: %v", err)
	}
	if count != 1 {
		t.Fatalf("row count = %d, want 1 (UPSERT must not insert duplicates)", count)
	}

	var (
		gotQueue      string
		gotRetryCount int
		gotDurationMS int64
		gotMessage    string
	)
	err := integrationDB.QueryRow(`
		SELECT queue, retry_count, duration_ms, JSON_UNQUOTE(JSON_EXTRACT(data, '$.message'))
		FROM queue_task_history WHERE task_id = ?`, record.TaskID).
		Scan(&gotQueue, &gotRetryCount, &gotDurationMS, &gotMessage)
	if err != nil {
		t.Fatalf("query upserted row: %v", err)
	}
	if gotQueue != "critical" || gotRetryCount != 2 || gotDurationMS != 2600 || gotMessage != "second" {
		t.Fatalf("upserted row = %q/%d/%d/%q, want critical/2/2600/second",
			gotQueue, gotRetryCount, gotDurationMS, gotMessage)
	}
}

// TestRecordTruncatesOversizedData 覆盖 64KB 边界：恰好 65536 字节保留，65537 字节置 NULL 并标记。
func TestRecordTruncatesOversizedData(t *testing.T) {
	logger := &testLogger{}
	history := newHistory(t, logger)

	// 构造合法 JSON：{"blob":"aaa..."}，总长度 = 11 + n。
	atLimit := sampleRecord("task-data-65536")
	atLimit.Data = []byte(`{"blob":"` + strings.Repeat("a", 65525) + `"}`)
	if err := history.Record(context.Background(), atLimit); err != nil {
		t.Fatalf("Record(at limit) error = %v", err)
	}
	assertDataState(t, atLimit.TaskID, true, 0)

	overLimit := sampleRecord("task-data-65537")
	overLimit.Data = []byte(`{"blob":"` + strings.Repeat("a", 65526) + `"}`)
	if len(overLimit.Data) != 65537 {
		t.Fatalf("test payload length = %d, want 65537", len(overLimit.Data))
	}
	if err := history.Record(context.Background(), overLimit); err != nil {
		t.Fatalf("Record(over limit) error = %v, want nil", err)
	}
	assertDataState(t, overLimit.TaskID, false, 1)

	fields, ok := logger.findWarn("task history data truncated", overLimit.TaskID)
	if !ok {
		t.Fatalf("missing truncation WARN for task %s", overLimit.TaskID)
	}
	if fields["task_type"] != overLimit.TaskType || fields["queue"] != overLimit.Queue {
		t.Fatalf("WARN fields = %+v, want task_type=%q queue=%q", fields, overLimit.TaskType, overLimit.Queue)
	}
	if fields["data_bytes"] != len(overLimit.Data) {
		t.Fatalf("WARN data_bytes = %v, want %d", fields["data_bytes"], len(overLimit.Data))
	}
}

// assertDataState 断言指定 task_id 的 data 是否为 NULL 以及 data_truncated 值。
func assertDataState(t *testing.T, taskID string, wantDataPresent bool, wantTruncated int) {
	t.Helper()
	var (
		data      sql.NullString
		truncated int
	)
	if err := integrationDB.QueryRow(`SELECT data, data_truncated FROM queue_task_history WHERE task_id = ?`, taskID).
		Scan(&data, &truncated); err != nil {
		t.Fatalf("query data state for %s: %v", taskID, err)
	}
	if data.Valid != wantDataPresent {
		t.Fatalf("data present = %v, want %v for %s", data.Valid, wantDataPresent, taskID)
	}
	if truncated != wantTruncated {
		t.Fatalf("data_truncated = %d, want %d for %s", truncated, wantTruncated, taskID)
	}
}

// insertHistory 写入一条指定完成时间的记录，用于构造过期/未过期数据。
func insertHistory(t *testing.T, history *History, taskID string, completedAt time.Time) {
	t.Helper()
	record := sampleRecord(taskID)
	record.CompletedAt = completedAt
	if err := history.Record(context.Background(), record); err != nil {
		t.Fatalf("Record(%s) error = %v", taskID, err)
	}
}

// countHistory 返回历史表当前行数。
func countHistory(t *testing.T) int {
	t.Helper()
	var count int
	if err := integrationDB.QueryRow(`SELECT COUNT(*) FROM queue_task_history`).Scan(&count); err != nil {
		t.Fatalf("count history rows: %v", err)
	}
	return count
}

// TestDeleteExpiredRemovesOnlyExpiredRows 覆盖只删除 completed_at < cutoff 的行。
func TestDeleteExpiredRemovesOnlyExpiredRows(t *testing.T) {
	history := newHistory(t, &testLogger{})
	cutoff := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

	for i := 0; i < 3; i++ {
		insertHistory(t, history, fmt.Sprintf("expired-%d", i), cutoff.Add(-time.Duration(i+1)*time.Hour))
	}
	for i := 0; i < 2; i++ {
		insertHistory(t, history, fmt.Sprintf("recent-%d", i), cutoff.Add(time.Duration(i+1)*time.Hour))
	}

	deleted, err := history.DeleteExpired(context.Background(), cutoff, 1000)
	if err != nil {
		t.Fatalf("DeleteExpired() error = %v, want nil", err)
	}
	if deleted != 3 {
		t.Fatalf("deleted = %d, want 3", deleted)
	}
	if got := countHistory(t); got != 2 {
		t.Fatalf("remaining rows = %d, want 2 (unexpired rows must be kept)", got)
	}
}

// TestDeleteExpiredRespectsBatchSize 覆盖超出一批：每次最多删除 batchSize 行，循环可删完全部过期行。
func TestDeleteExpiredRespectsBatchSize(t *testing.T) {
	history := newHistory(t, &testLogger{})
	cutoff := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

	for i := 0; i < 5; i++ {
		insertHistory(t, history, fmt.Sprintf("expired-batch-%d", i), cutoff.Add(-time.Duration(i+1)*time.Hour))
	}

	total := 0
	calls := 0
	for {
		deleted, err := history.DeleteExpired(context.Background(), cutoff, 2)
		if err != nil {
			t.Fatalf("DeleteExpired() error = %v, want nil", err)
		}
		calls++
		if deleted > 2 {
			t.Fatalf("deleted = %d in one call, want <= 2", deleted)
		}
		total += deleted
		if deleted < 2 {
			break
		}
	}

	if total != 5 {
		t.Fatalf("total deleted = %d, want 5", total)
	}
	if calls != 3 {
		t.Fatalf("calls = %d, want 3 (2+2+1)", calls)
	}
	if got := countHistory(t); got != 0 {
		t.Fatalf("remaining rows = %d, want 0", got)
	}
}

// TestDeleteExpiredIsIdempotent 覆盖重复调用：已删除的行对下一次调用表现为 0 行。
func TestDeleteExpiredIsIdempotent(t *testing.T) {
	history := newHistory(t, &testLogger{})
	cutoff := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

	for i := 0; i < 2; i++ {
		insertHistory(t, history, fmt.Sprintf("expired-idem-%d", i), cutoff.Add(-time.Duration(i+1)*time.Hour))
	}

	deleted, err := history.DeleteExpired(context.Background(), cutoff, 1000)
	if err != nil {
		t.Fatalf("first DeleteExpired() error = %v", err)
	}
	if deleted != 2 {
		t.Fatalf("first deleted = %d, want 2", deleted)
	}

	deleted, err = history.DeleteExpired(context.Background(), cutoff, 1000)
	if err != nil {
		t.Fatalf("second DeleteExpired() error = %v", err)
	}
	if deleted != 0 {
		t.Fatalf("second deleted = %d, want 0", deleted)
	}
}

// TestDeleteExpiredParallelIsSafe 覆盖两个清理循环并行处理同一批过期数据：均无错误，合计等于过期行数。
func TestDeleteExpiredParallelIsSafe(t *testing.T) {
	history := newHistory(t, &testLogger{})
	cutoff := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)

	const expiredRows = 7
	for i := 0; i < expiredRows; i++ {
		insertHistory(t, history, fmt.Sprintf("expired-parallel-%d", i), cutoff.Add(-time.Duration(i+1)*time.Hour))
	}

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		total    int
		failures []error
	)
	for worker := 0; worker < 2; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				deleted, err := history.DeleteExpired(context.Background(), cutoff, 3)
				if err != nil {
					mu.Lock()
					failures = append(failures, err)
					mu.Unlock()
					return
				}
				mu.Lock()
				total += deleted
				mu.Unlock()
				if deleted < 3 {
					return
				}
			}
		}()
	}
	wg.Wait()

	if len(failures) != 0 {
		t.Fatalf("parallel DeleteExpired errors = %v, want none", failures)
	}
	if total != expiredRows {
		t.Fatalf("total deleted = %d, want %d", total, expiredRows)
	}
	if got := countHistory(t); got != 0 {
		t.Fatalf("remaining rows = %d, want 0", got)
	}
}
