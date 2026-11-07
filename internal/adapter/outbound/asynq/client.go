package asynqadapter

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/hibiken/asynq"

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

// EnqueuePing 组装统一信封并投递 system:ping 任务，返回 Asynq 任务 ID。
func (c *Client) EnqueuePing(ctx context.Context, queue, correlationID, message string) (string, error) {
	definition, ok := c.registry.Lookup(task.TypeSystemPing)
	if !ok {
		return "", fmt.Errorf("task type %q is not registered", task.TypeSystemPing)
	}
	if queue == "" {
		queue = definition.DefaultQueue
	}
	if !definition.AllowsQueue(queue) {
		return "", fmt.Errorf("queue %q is not allowed for task type %q", queue, task.TypeSystemPing)
	}

	data, err := json.Marshal(task.PingPayload{Message: message})
	if err != nil {
		return "", fmt.Errorf("encode %s payload: %w", task.TypeSystemPing, err)
	}
	envelope := task.NewEnvelope(task.DefaultProducerID, correlationID, "", data)
	payload, err := json.Marshal(envelope)
	if err != nil {
		return "", fmt.Errorf("encode task envelope: %w", err)
	}

	info, err := c.client.EnqueueContext(
		ctx,
		asynq.NewTask(string(definition.Type), payload),
		asynq.Queue(queue),
		asynq.MaxRetry(definition.MaxRetry),
		asynq.Timeout(definition.Timeout),
	)
	if err != nil {
		return "", fmt.Errorf("enqueue %s task: %w", definition.Type, err)
	}
	return info.ID, nil
}
