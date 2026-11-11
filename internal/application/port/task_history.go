package port

import (
	"context"
	"time"
)

const (
	// TaskHistoryStatusSucceeded 是任务成功终态的历史状态值。
	TaskHistoryStatusSucceeded = "succeeded"
	// TaskHistoryMaxDataBytes 是历史记录中业务载荷 data 的单条上限（64KB）。
	// 超过上限时适配器将 data 置 NULL 并标记 DataTruncated，不改变任务结果。
	TaskHistoryMaxDataBytes = 64 * 1024
)

// TaskHistoryRecord 是一次任务终态的历史记录。
// 字段属于跨服务可查询的稳定结构：task_id 唯一，重复写入以最后一次终态覆盖。
// Data 保存业务载荷 JSON 原文，不包含认证头、API Key、SMTP 密码或 DSN。
type TaskHistoryRecord struct {
	TaskID        string
	TaskType      string
	Queue         string
	ProducerID    string
	CorrelationID string
	RetryCount    int
	StartedAt     time.Time
	CompletedAt   time.Time
	DurationMS    int64
	Data          []byte
	DataTruncated bool
	Status        string
}

// TaskHistory 是任务历史写入端口，由基础设施适配器实现。
// 写入属于旁路：调用方只记录错误，不改变任务结果；MySQL 不可用不得阻塞 Worker 启动或消费。
type TaskHistory interface {
	// Record 写入或覆盖一条任务终态记录（按 TaskID UPSERT）。
	// 返回 error 只表示历史写入失败，调用方必须降级为 WARN 而不影响任务结果。
	Record(ctx context.Context, record TaskHistoryRecord) error
}
