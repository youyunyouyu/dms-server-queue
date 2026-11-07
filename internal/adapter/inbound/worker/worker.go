package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/hibiken/asynq"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
	"dms-server-queue/internal/domain/task"
)

// Worker 是 Asynq 消费入口适配器，负责解信封、按注册表分发并输出基线日志。
type Worker struct {
	server      *asynq.Server
	logger      port.Logger
	registry    *task.Registry
	concurrency int
}

// New 创建 Worker；Asynq 日志由外部桥接后传入。
func New(cfg config.Config, logger port.Logger, asynqLogger asynq.Logger, registry *task.Registry) *Worker {
	server := asynq.NewServer(cfg.Redis, asynq.Config{
		Concurrency:     cfg.Concurrency,
		Queues:          cfg.Queues,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Logger:          asynqLogger,
	})
	return &Worker{
		server:      server,
		logger:      logger,
		registry:    registry,
		concurrency: cfg.Concurrency,
	}
}

// Run 启动消费并在收到取消信号后优雅关闭。
// 关闭等待由 Asynq 的 Config.ShutdownTimeout 负责，不额外手写计时器。
func (w *Worker) Run(ctx context.Context) error {
	if err := w.server.Start(w.buildMux()); err != nil {
		return fmt.Errorf("start asynq server: %w", err)
	}
	w.logger.Info("worker started", port.F("concurrency", w.concurrency))

	<-ctx.Done()
	w.logger.Info("worker stopping")
	w.server.Shutdown()
	return nil
}

// buildMux 按注册表注册任务类型；未注册的类型由 Asynq 返回 not found 错误。
func (w *Worker) buildMux() *asynq.ServeMux {
	mux := asynq.NewServeMux()
	for _, taskType := range w.registry.Types() {
		mux.HandleFunc(string(taskType), w.handle)
	}
	return mux
}

// handle 统一处理信封、日志与分发，任务业务逻辑不直接接触 Asynq 类型。
func (w *Worker) handle(ctx context.Context, asynqTask *asynq.Task) error {
	taskID, _ := asynq.GetTaskID(ctx)
	queue, _ := asynq.GetQueueName(ctx)
	retryCount, _ := asynq.GetRetryCount(ctx)

	fields := []port.Field{
		port.F("task_id", taskID),
		port.F("task_type", asynqTask.Type()),
		port.F("queue", queue),
		port.F("retry_count", retryCount),
	}
	startedAt := time.Now()

	definition, ok := w.registry.Lookup(task.Type(asynqTask.Type()))
	if !ok {
		err := fmt.Errorf("task type %q is not registered", asynqTask.Type())
		w.logger.Error("task failed", append(fields, port.F("error", err))...)
		return err
	}

	var envelope task.Envelope
	if err := json.Unmarshal(asynqTask.Payload(), &envelope); err != nil {
		wrapped := fmt.Errorf("decode task envelope: %w", err)
		w.logger.Error("task failed",
			append(fields, port.F("elapsed_ms", elapsedMillis(startedAt)), port.F("error", wrapped))...)
		return wrapped
	}
	if err := envelope.Validate(); err != nil {
		wrapped := fmt.Errorf("validate task envelope: %w", err)
		w.logger.Error("task failed",
			append(fields, port.F("elapsed_ms", elapsedMillis(startedAt)), port.F("error", wrapped))...)
		return wrapped
	}

	fields = append(fields, port.F("producer_id", envelope.ProducerID))
	if envelope.CorrelationID != "" {
		fields = append(fields, port.F("correlation_id", envelope.CorrelationID))
	}

	if err := w.dispatch(definition, envelope); err != nil {
		w.logger.Error("task failed",
			append(fields, port.F("elapsed_ms", elapsedMillis(startedAt)), port.F("error", err))...)
		return err
	}

	w.logger.Info("task completed",
		append(fields, port.F("elapsed_ms", elapsedMillis(startedAt)))...)
	return nil
}

// dispatch 根据注册表定义调用对应任务处理器。
func (w *Worker) dispatch(definition task.Definition, envelope task.Envelope) error {
	switch definition.Type {
	case task.TypeSystemPing:
		return w.handlePing(envelope)
	default:
		return fmt.Errorf("task type %q has no handler", definition.Type)
	}
}

// handlePing 解析 system:ping 的业务载荷；非法载荷交由 Asynq 默认重试策略处理。
func (w *Worker) handlePing(envelope task.Envelope) error {
	var payload task.PingPayload
	if err := json.Unmarshal(envelope.Data, &payload); err != nil {
		return fmt.Errorf("decode %s payload: %w", task.TypeSystemPing, err)
	}
	return nil
}

func elapsedMillis(startedAt time.Time) int64 {
	return time.Since(startedAt).Milliseconds()
}
