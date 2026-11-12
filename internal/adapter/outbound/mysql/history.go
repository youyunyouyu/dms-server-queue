// Package mysql 是任务历史旁路存储的 MySQL 适配器。
// 只有本包允许 import database/sql 与 MySQL 驱动；历史写入失败只返回 error，由调用方降级为 WARN。
package mysql

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"strconv"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
)

// defaultWriteTimeout 是配置未提供时的写入超时兜底值，与 config 的默认值保持一致。
const defaultWriteTimeout = 2 * time.Second

// upsertTaskHistorySQL 按 task_id 覆盖终态，保证重复消费不产生重复行。
// 使用 VALUES() 形式以兼容 MySQL 5.7 与 8.x；字段集合与 migrations/0001、0002 保持一致。
const upsertTaskHistorySQL = `
INSERT INTO queue_task_history
    (task_id, task_type, queue, producer_id, correlation_id, retry_count, status,
     started_at, completed_at, duration_ms, data, data_truncated, error_message)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE
    task_type      = VALUES(task_type),
    queue          = VALUES(queue),
    producer_id    = VALUES(producer_id),
    correlation_id = VALUES(correlation_id),
    retry_count    = VALUES(retry_count),
    status         = VALUES(status),
    started_at     = VALUES(started_at),
    completed_at   = VALUES(completed_at),
    duration_ms    = VALUES(duration_ms),
    data           = VALUES(data),
    data_truncated = VALUES(data_truncated),
    error_message  = VALUES(error_message)`

// deleteExpiredHistorySQL 按 completed_at 索引删除一批过期记录。
// ORDER BY completed_at LIMIT 复用 idx_queue_task_history_completed_at，
// 单批自动提交（不开长事务），避免大表一次性删除造成锁表与主从延迟。
const deleteExpiredHistorySQL = `
DELETE FROM queue_task_history
WHERE completed_at < ?
ORDER BY completed_at
LIMIT ?`

// History 是 port.TaskHistory 的 MySQL 实现。
type History struct {
	db           *sql.DB
	logger       port.Logger
	writeTimeout time.Duration // 单次写入/单批删除的超时，防止慢查询长期占用清理与关停流程
}

// New 创建历史适配器并做一次带超时的连通性探测。
// 探测失败时关闭连接并返回 error，由 Composition Root 决定禁用历史（只 WARN，不阻塞启动）。
// 这里使用 context.Background 是进程启动边界（Composition Root）的一次性探测，超时由 WriteTimeout 控制。
func New(cfg config.MySQLConfig, logger port.Logger) (*History, error) {
	connector, err := mysqldriver.NewConnector(newDriverConfig(cfg))
	if err != nil {
		return nil, fmt.Errorf("create mysql connector: %w", err)
	}

	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(cfg.MaxOpenConns)
	db.SetMaxIdleConns(cfg.MaxIdleConns)
	db.SetConnMaxLifetime(cfg.ConnMaxLifetime)

	timeout := cfg.WriteTimeout
	if timeout <= 0 {
		timeout = defaultWriteTimeout
	}
	pingCtx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		if closeErr := db.Close(); closeErr != nil {
			logger.Warn("close mysql after ping failure failed", port.F("error", closeErr))
		}
		return nil, fmt.Errorf("ping mysql: %w", err)
	}

	return &History{db: db, logger: logger, writeTimeout: timeout}, nil
}

// newDriverConfig 把强类型配置转换为驱动配置。
// 直接使用 mysql.Config 而不是拼接 DSN 字符串：避免密码含 @、/、? 等字符时解析失败，
// 也避免连接串（含密码）出现在错误信息或日志中。
func newDriverConfig(cfg config.MySQLConfig) *mysqldriver.Config {
	driverConfig := mysqldriver.NewConfig()
	driverConfig.Net = "tcp"
	driverConfig.Addr = net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	driverConfig.DBName = cfg.Database
	driverConfig.User = cfg.Username
	driverConfig.Passwd = cfg.Password
	driverConfig.ParseTime = true
	driverConfig.Loc = time.UTC
	// 建连超时与写入语义共用 write_timeout，避免 MySQL 不可达时启动长时间阻塞。
	driverConfig.Timeout = cfg.WriteTimeout
	// 驱动默认使用 utf8mb4 连接字符集，与表定义一致；不额外设置 charset 参数，
	// 避免不同驱动版本把它当作普通会话变量（MySQL 会报 Unknown system variable）。
	return driverConfig
}

// Record 写入或覆盖一条任务终态记录。
// data 超过 64KB 或已被调用方标记截断时置 NULL 并输出 WARN；
// error_message 为空串时写 NULL，非空值由调用方负责截断与脱敏；
// 返回的 error 只表示历史写入失败，调用方必须降级为 WARN，不得改变任务结果。
func (h *History) Record(ctx context.Context, record port.TaskHistoryRecord) error {
	truncated := record.DataTruncated || len(record.Data) > port.TaskHistoryMaxDataBytes
	var data any
	if truncated {
		h.logger.Warn("task history data truncated",
			port.F("task_id", record.TaskID),
			port.F("task_type", record.TaskType),
			port.F("queue", record.Queue),
			port.F("data_bytes", len(record.Data)),
		)
	} else if len(record.Data) > 0 {
		data = string(record.Data)
	}

	// 空串写 NULL：成功终态没有失败原因，避免查询端把空串误当有效原因。
	var errorMessage any
	if record.ErrorMessage != "" {
		errorMessage = record.ErrorMessage
	}

	_, err := h.db.ExecContext(ctx, upsertTaskHistorySQL,
		record.TaskID,
		record.TaskType,
		record.Queue,
		record.ProducerID,
		record.CorrelationID,
		record.RetryCount,
		record.Status,
		record.StartedAt.UTC(),
		record.CompletedAt.UTC(),
		record.DurationMS,
		data,
		truncated,
		errorMessage,
	)
	if err != nil {
		return fmt.Errorf("upsert task history: %w", err)
	}
	return nil
}

// DeleteExpired 删除 completed_at 早于 before 的记录，单次最多 batchSize 行。
// 使用单条短 DELETE 并依赖 completed_at 索引；多副本并行时已删除行对另一方表现为 0 行。
func (h *History) DeleteExpired(ctx context.Context, before time.Time, batchSize int) (int, error) {
	if batchSize <= 0 {
		return 0, fmt.Errorf("delete expired task history: batch size must be >= 1, got %d", batchSize)
	}

	// 单批 DELETE 也必须受超时约束：慢查询不能无限占住清理循环，否则进程关闭时
	// cleanupWG.Wait() 会一直等待，拖住 Worker 退出。
	timeout := h.writeTimeout
	if timeout <= 0 {
		timeout = defaultWriteTimeout
	}
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	result, err := h.db.ExecContext(execCtx, deleteExpiredHistorySQL, before.UTC(), batchSize)
	if err != nil {
		return 0, fmt.Errorf("delete expired task history: %w", err)
	}

	affected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("read deleted task history rows: %w", err)
	}
	return int(affected), nil
}

// Close 释放连接池。
func (h *History) Close() error {
	if h == nil || h.db == nil {
		return nil
	}
	if err := h.db.Close(); err != nil {
		return fmt.Errorf("close mysql history: %w", err)
	}
	return nil
}
