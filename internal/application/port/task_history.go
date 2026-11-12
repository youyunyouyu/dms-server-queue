package port

import (
	"context"
	"time"
)

const (
	// TaskHistoryStatusSucceeded 是任务成功终态的历史状态值。
	TaskHistoryStatusSucceeded = "succeeded"
	// TaskHistoryStatusFailed 是任务最终失败终态的历史状态值。
	// 只在永久错误或重试耗尽时写入，中间重试不产生记录。
	TaskHistoryStatusFailed = "failed"
	// TaskHistoryMaxDataBytes 是历史记录中业务载荷 data 的单条上限（64KB）。
	// 超过上限时适配器将 data 置 NULL 并标记 DataTruncated，不改变任务结果。
	TaskHistoryMaxDataBytes = 64 * 1024
	// TaskHistoryMaxErrorMessageBytes 是最终失败原因的单条上限（1024 字节）。
	// 写入前由调用方截断并保证 UTF-8 有效，避免超长错误撑爆字段。
	TaskHistoryMaxErrorMessageBytes = 1024
)

// TaskHistoryRecord 是一次任务终态的历史记录。
// 字段属于跨服务可查询的稳定结构：task_id 唯一，重复写入以最后一次终态覆盖。
// Data 保存业务载荷 JSON 原文，不包含认证头、API Key、SMTP 密码或 DSN。
// ErrorMessage 只在 failed 终态填写，写入前已由调用方截断并脱敏。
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
	ErrorMessage  string
}

// TaskHistory 是任务历史写入端口，由基础设施适配器实现。
// 写入属于旁路：调用方只记录错误，不改变任务结果；MySQL 不可用不得阻塞 Worker 启动或消费。
type TaskHistory interface {
	// Record 写入或覆盖一条任务终态记录（按 TaskID UPSERT）。
	// 返回 error 只表示历史写入失败，调用方必须降级为 WARN 而不影响任务结果。
	Record(ctx context.Context, record TaskHistoryRecord) error
}

// TaskHistoryMaintenance 是任务历史维护端口，只暴露「删除早于 cutoff 的一批记录」这一最小能力。
// 保留窗口、清理周期与批量循环属于 Application 用例的编排职责，端口不感知调度策略。
// 实现必须使用短语句（单批自动提交），不得开启跨批长事务或锁表。
type TaskHistoryMaintenance interface {
	// DeleteExpired 删除 completed_at 早于 before 的记录，单次最多 batchSize 行。
	// 返回本次实际删除的行数；batchSize <= 0 视为调用方错误并返回 error。
	// 多副本并行清理时已删除行对另一方表现为 0 行，不产生重复副作用。
	DeleteExpired(ctx context.Context, before time.Time, batchSize int) (int, error)
}
