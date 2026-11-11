package asynqadapter

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/hibiken/asynq"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/domain/task"
)

// Client 是 Asynq 发布端口适配器，唯一负责把领域任务转换为 Asynq 任务。
type Client struct {
	client   *asynq.Client
	registry *task.Registry
}

// NewClient 创建 Asynq 客户端；调用方负责关闭。
func NewClient(redisOpt asynq.RedisClientOpt, registry *task.Registry) *Client {
	return &Client{
		client:   asynq.NewClient(redisOpt),
		registry: registry,
	}
}

// Close 释放 Asynq 客户端连接。
func (c *Client) Close() error {
	if err := c.client.Close(); err != nil {
		return fmt.Errorf("close asynq client: %w", err)
	}
	return nil
}

// EnqueueTask 组装统一信封并投递任意已注册任务，返回 Asynq 任务 ID。
//
// queue 为空时使用注册表默认队列；任务类型未注册或队列不在允许名单内时返回错误。
// 该方法实现 application.port.TaskPublisher 端口。
func (c *Client) EnqueueTask(ctx context.Context, req port.TaskRequest) (port.TaskResult, error) {
	definition, ok := c.registry.Lookup(req.TaskType)
	if !ok {
		return port.TaskResult{}, fmt.Errorf("task type %q is not registered", req.TaskType)
	}

	queue := req.Queue
	if queue == "" {
		queue = definition.DefaultQueue
	}
	if !definition.AllowsQueue(queue) {
		return port.TaskResult{}, fmt.Errorf("queue %q is not allowed for task type %q", queue, req.TaskType)
	}

	envelope := task.NewEnvelope(req.ProducerID, req.CorrelationID, req.IdempotencyKey, req.Data)
	if err := envelope.Validate(); err != nil {
		return port.TaskResult{}, fmt.Errorf("validate envelope: %w", err)
	}
	payload, err := json.Marshal(envelope)
	if err != nil {
		return port.TaskResult{}, fmt.Errorf("encode task envelope: %w", err)
	}

	maxRetry := definition.MaxRetry
	if req.MaxRetry != nil {
		maxRetry = *req.MaxRetry
	}

	options := []asynq.Option{
		asynq.Queue(queue),
		asynq.MaxRetry(maxRetry),
		asynq.Timeout(definition.Timeout),
	}
	if req.ScheduleInSeconds > 0 {
		options = append(options, asynq.ProcessIn(time.Duration(req.ScheduleInSeconds)*time.Second))
	}

	info, err := c.client.EnqueueContext(
		ctx,
		asynq.NewTask(string(definition.Type), payload),
		options...,
	)
	if err != nil {
		return port.TaskResult{}, fmt.Errorf("enqueue %s task: %w", definition.Type, err)
	}

	return port.TaskResult{
		TaskID:     info.ID,
		Queue:      queue,
		TaskType:   definition.Type,
		ProducerID: envelope.ProducerID,
	}, nil
}

// EnqueuePing 是 EnqueueTask 的 ping 便捷包装，供 enqueue-ping 子命令复用。
func (c *Client) EnqueuePing(ctx context.Context, queue, correlationID, message string) (string, error) {
	data, err := json.Marshal(task.PingPayload{Message: message})
	if err != nil {
		return "", fmt.Errorf("encode %s payload: %w", task.TypeSystemPing, err)
	}

	result, err := c.EnqueueTask(ctx, port.TaskRequest{
		TaskType:      task.TypeSystemPing,
		ProducerID:    task.DefaultProducerID,
		CorrelationID: correlationID,
		Queue:         queue,
		Data:          data,
	})
	if err != nil {
		return "", err
	}
	return result.TaskID, nil
}
