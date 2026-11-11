// Package usecase 实现应用层用例编排，不依赖任何基础设施框架。
package usecase

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/domain/task"
)

// maxRetryLimit 是 Producer 可指定的最大重试次数上限，避免误配导致重试风暴。
const maxRetryLimit = 100

// ErrServiceUnavailable 表示投递依赖的 Redis/队列暂时不可用，HTTP 层映射到 503。
var ErrServiceUnavailable = errors.New("queue service unavailable")

// EnqueueTask 编排一次任务投递：校验输入、补齐 correlation_id、处理幂等并调用发布端口。
//
// 校验失败时返回包装了领域错误（ErrTaskTypeNotAllowed / ErrQueueNotAllowed /
// ErrInvalidPayload）的错误，HTTP 层据此映射到 400 错误码；发布或幂等存储失败时
// 返回包装了 ErrServiceUnavailable 的错误，映射到 503。
type EnqueueTask struct {
	publisher   port.TaskPublisher
	registry    *task.Registry
	idempotency port.IdempotencyStore
}

// NewEnqueueTask 创建投递用例；idempotency 为 nil 时跳过幂等处理。
func NewEnqueueTask(publisher port.TaskPublisher, registry *task.Registry, idempotency port.IdempotencyStore) *EnqueueTask {
	return &EnqueueTask{publisher: publisher, registry: registry, idempotency: idempotency}
}

// EnqueueTaskInput 是投递用例的输入；CorrelationID 为空时由用例生成；
// ScheduleInSeconds 为 0 即时投递；MaxRetry 为 nil 时用注册表默认值。
type EnqueueTaskInput struct {
	TaskType          task.Type
	ProducerID        string
	CorrelationID     string
	IdempotencyKey    string
	Queue             string
	Data              []byte
	ScheduleInSeconds int64
	MaxRetry          *int
}

// EnqueueTaskOutput 是投递用例的输出，对应端口结果。
type EnqueueTaskOutput struct {
	TaskID     string
	Queue      string
	TaskType   task.Type
	ProducerID string
}

// Execute 执行投递，依次校验任务类型、队列、载荷与可选调度参数，再按幂等语义发布。
//
// 幂等策略遵循 AD-7：先查已有结果，命中则直接返回首次结果且不重复入队；
// 未命中则先 Enqueue，成功后再 SETNX 写入映射。并发竞争下若写入失败（已被他人写入），
// 读取对方结果返回，保证同一幂等键最终返回同一 task_id。
func (uc *EnqueueTask) Execute(ctx context.Context, in EnqueueTaskInput) (EnqueueTaskOutput, error) {
	definition, ok := uc.registry.Lookup(in.TaskType)
	if !ok {
		return EnqueueTaskOutput{}, fmt.Errorf("%w: %q", task.ErrTaskTypeNotAllowed, in.TaskType)
	}

	queue := in.Queue
	if queue == "" {
		queue = definition.DefaultQueue
	} else if !definition.AllowsQueue(queue) {
		return EnqueueTaskOutput{}, fmt.Errorf("%w: queue %q", task.ErrQueueNotAllowed, queue)
	}

	if definition.ValidatePayload != nil {
		if err := definition.ValidatePayload(in.Data); err != nil {
			return EnqueueTaskOutput{}, err
		}
	}

	if in.ScheduleInSeconds < 0 {
		return EnqueueTaskOutput{}, fmt.Errorf("schedule_in_seconds must be >= 0, got %d", in.ScheduleInSeconds)
	}

	if in.MaxRetry != nil {
		if *in.MaxRetry < 0 {
			return EnqueueTaskOutput{}, fmt.Errorf("max_retry must be >= 0, got %d", *in.MaxRetry)
		}
		if *in.MaxRetry > maxRetryLimit {
			return EnqueueTaskOutput{}, fmt.Errorf("max_retry must be <= %d, got %d", maxRetryLimit, *in.MaxRetry)
		}
	}

	correlationID := in.CorrelationID
	if correlationID == "" {
		var buffer [16]byte
		if _, err := rand.Read(buffer[:]); err != nil {
			return EnqueueTaskOutput{}, fmt.Errorf("generate correlation id: %w", err)
		}
		correlationID = hex.EncodeToString(buffer[:])
	}

	idempotent := in.IdempotencyKey != "" && uc.idempotency != nil
	scope := idempotencyScope(in.ProducerID, in.TaskType)

	if idempotent {
		cached, found, err := uc.idempotency.Get(ctx, scope, in.IdempotencyKey)
		if err != nil {
			return EnqueueTaskOutput{}, fmt.Errorf("%w: read idempotency record: %w", ErrServiceUnavailable, err)
		}
		if found {
			return outputFromResult(cached), nil
		}
	}

	result, err := uc.publisher.EnqueueTask(ctx, port.TaskRequest{
		TaskType:          in.TaskType,
		ProducerID:        in.ProducerID,
		CorrelationID:     correlationID,
		IdempotencyKey:    in.IdempotencyKey,
		Queue:             queue,
		Data:              in.Data,
		ScheduleInSeconds: in.ScheduleInSeconds,
		MaxRetry:          in.MaxRetry,
	})
	if err != nil {
		return EnqueueTaskOutput{}, fmt.Errorf("%w: publish task: %w", ErrServiceUnavailable, err)
	}

	if idempotent {
		saved, err := uc.idempotency.SaveIfAbsent(ctx, scope, in.IdempotencyKey, result)
		if err != nil {
			return EnqueueTaskOutput{}, fmt.Errorf("%w: save idempotency record: %w", ErrServiceUnavailable, err)
		}
		if !saved {
			// 并发请求已写入首次结果：读取对方结果返回，避免同一幂等键返回不同 task_id。
			cached, found, err := uc.idempotency.Get(ctx, scope, in.IdempotencyKey)
			if err != nil {
				return EnqueueTaskOutput{}, fmt.Errorf("%w: read idempotency record: %w", ErrServiceUnavailable, err)
			}
			if found {
				return outputFromResult(cached), nil
			}
		}
	}

	return outputFromResult(result), nil
}

// idempotencyScope 按 producer 与 task_type 隔离幂等空间，避免跨 producer/任务类型碰撞。
func idempotencyScope(producerID string, taskType task.Type) string {
	return producerID + ":" + string(taskType)
}

// outputFromResult 把端口结果转换为用例输出。
func outputFromResult(result port.TaskResult) EnqueueTaskOutput {
	return EnqueueTaskOutput{
		TaskID:     result.TaskID,
		Queue:      result.Queue,
		TaskType:   result.TaskType,
		ProducerID: result.ProducerID,
	}
}

// IsTaskTypeNotAllowed 判断错误是否为未注册任务类型。
func IsTaskTypeNotAllowed(err error) bool {
	return errors.Is(err, task.ErrTaskTypeNotAllowed)
}

// IsQueueNotAllowed 判断错误是否为队列不在允许名单内。
func IsQueueNotAllowed(err error) bool {
	return errors.Is(err, task.ErrQueueNotAllowed)
}

// IsInvalidPayload 判断错误是否为 payload schema 校验失败。
func IsInvalidPayload(err error) bool {
	return errors.Is(err, task.ErrInvalidPayload)
}

// IsServiceUnavailable 判断错误是否为 Redis/队列暂时不可用。
func IsServiceUnavailable(err error) bool {
	return errors.Is(err, ErrServiceUnavailable)
}
