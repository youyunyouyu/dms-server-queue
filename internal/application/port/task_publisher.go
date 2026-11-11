package port

import (
	"context"
	"encoding/json"

	"dms-server-queue/internal/domain/task"
)

// TaskRequest 是投递任务的请求模型，由 Application 用例构造、适配器消费。
//
// task_type 由调用方从注册表确认；data 必须是合法 JSON 且非 null；
// queue 为空时由适配器按注册表默认队列处理；correlation_id 为空时由用例生成；
// ScheduleInSeconds 为 0 时即时投递，>0 时延迟投递；MaxRetry 为 nil 时用注册表默认值。
type TaskRequest struct {
	TaskType          task.Type
	ProducerID        string
	CorrelationID     string
	IdempotencyKey    string
	Queue             string
	Data              json.RawMessage
	ScheduleInSeconds int64
	MaxRetry          *int
}

// TaskResult 是投递成功后的结果模型，task_id 唯一 owner 是 Asynq Enqueue 返回值。
// JSON 标签用于幂等记录序列化，保证重复投递能还原完全相同的响应体。
type TaskResult struct {
	TaskID     string    `json:"task_id"`
	Queue      string    `json:"queue"`
	TaskType   task.Type `json:"task_type"`
	ProducerID string    `json:"producer_id"`
}

// TaskPublisher 是任务发布端口，由 Asynq 适配器实现；Application 不感知队列中间件。
type TaskPublisher interface {
	EnqueueTask(ctx context.Context, req TaskRequest) (TaskResult, error)
}
