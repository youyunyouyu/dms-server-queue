package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/hibiken/asynq"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
	"dms-server-queue/internal/domain/task"
)

// taskServer 抽象 Asynq Server 的最小生命周期能力，便于单测验证关闭序列。
type taskServer interface {
	Start(handler asynq.Handler) error
	Shutdown()
}

// defaultHistoryTimeout 是成功终态写入历史的独立超时；与 config 的 write_timeout 默认值一致。
const defaultHistoryTimeout = 2 * time.Second

// Worker 是 Asynq 消费入口适配器，负责解信封、按注册表分发、错误分类（Permanent→SkipRetry）并输出基线日志。
type Worker struct {
	server          taskServer
	logger          port.Logger
	registry        *task.Registry
	history         port.TaskHistory // 任务历史旁路；nil 表示未配置 MySQL，跳过写入
	historyTimeout  time.Duration
	concurrency     int //并发数量
	shutdownTimeout time.Duration
	// inFlight 记录当前正在处理的任务数，用于关闭时输出「等待 N 个任务」。
	inFlight atomic.Int64
}

// New 创建 Worker；Asynq 日志由外部桥接后传入。
// history 为 nil 时禁用任务历史写入（mysql 配置缺失或适配器打开失败），不影响任务执行。
// 历史写入超时取 mysql.write_timeout，未配置（或历史禁用）时回落到 2s 兜底。
func New(cfg config.Config, logger port.Logger, asynqLogger asynq.Logger, registry *task.Registry, history port.TaskHistory) *Worker {
	server := asynq.NewServer(cfg.Redis, asynq.Config{
		Concurrency:     cfg.Concurrency,
		Queues:          cfg.Queues,
		ShutdownTimeout: cfg.ShutdownTimeout,
		Logger:          asynqLogger,
	})
	historyTimeout := cfg.MySQL.WriteTimeout
	if historyTimeout <= 0 {
		historyTimeout = defaultHistoryTimeout
	}
	return &Worker{
		server:          server,
		logger:          logger,
		registry:        registry,
		history:         history,
		historyTimeout:  historyTimeout,
		concurrency:     cfg.Concurrency,
		shutdownTimeout: cfg.ShutdownTimeout,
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

	// 第一阶段：停止从队列拉取新任务。
	w.logger.Info("worker shutting down: stop accepting new tasks")

	// 第二阶段：记录收到信号时的在途任务数，随后由 Asynq 在 ShutdownTimeout 内等待完成。
	w.logger.Info("worker waiting for in-flight tasks",
		port.F("in_flight", w.inFlight.Load()),
		port.F("shutdown_timeout", w.shutdownTimeout.String()),
	)

	startedAt := time.Now()
	w.server.Shutdown()

	// 第三阶段：输出退出日志；若等待超时后仍有任务，额外告警但不改变关闭结果。
	w.logger.Info("worker stopped",
		port.F("elapsed_ms", time.Since(startedAt).Milliseconds()),
	)
	if remaining := w.inFlight.Load(); remaining > 0 {
		w.logger.Warn("worker stopped with tasks still running",
			port.F("remaining", remaining),
			port.F("shutdown_timeout", w.shutdownTimeout.String()),
		)
	}
	return nil
}

// buildMux 按注册表注册已知任务类型；对未注册的 task_type，通过 middleware 接管 "not found"
// handler 让它也走 Worker.handle（Lookup 检查返回 PermanentError → SkipRetry，直达 dead，
// 避免 Asynq 默认把未注册类型按可恢复错误重试 5 次）。
func (w *Worker) buildMux() *asynq.ServeMux {
	mux := asynq.NewServeMux()
	for _, taskType := range w.registry.Types() {
		mux.HandleFunc(string(taskType), w.handle)
	}
	// middleware：把 ServeMux 返回的 "not found" handler 替换为同一个 w.handle，
	// 从而让未注册类型也能走 PermanentError → SkipRetry 路径。
	mux.Use(func(next asynq.Handler) asynq.Handler {
		return asynq.HandlerFunc(func(ctx context.Context, task *asynq.Task) error {
			_, pattern := mux.Handler(task)
			if pattern == "" {
				// pattern 为空 = 没有任何 pattern 匹配到 = ServeMux 给了 NotFoundHandler。
				// 接管它，让同一份 handle 执行 Lookup → PermanentError → SkipRetry。
				return w.handle(ctx, task)
			}
			return next.ProcessTask(ctx, task)
		})
	})
	return mux
}

// handle 统一处理信封、错误分类与日志，任务业务逻辑由 Definition.Handler 直接调用。
// 错误分类：
//   - 信封 decode/validate 失败、未注册 task_type、Handler 为 nil → PermanentError → asynq.SkipRetry（直达 dead）
//   - Handler 返回普通 error → Asynq 默认指数退避重试
func (w *Worker) handle(ctx context.Context, asynqTask *asynq.Task) error {
	w.inFlight.Add(1)
	defer w.inFlight.Add(-1)

	taskID, _ := asynq.GetTaskID(ctx)
	queue, _ := asynq.GetQueueName(ctx)

	fields := []port.Field{
		port.F("task_id", taskID),
		port.F("task_type", asynqTask.Type()),
		port.F("queue", queue),
	}
	startedAt := time.Now()

	definition, ok := w.registry.Lookup(task.Type(asynqTask.Type()))
	if !ok {
		// 未注册 task_type（防御兜底：正常 Gateway 已在 story 2.2 拦截）→ 永久失败、不重试。
		retryCount, _ := asynq.GetRetryCount(ctx)
		wrapped := task.NewPermanent(fmt.Errorf("task type %q is not registered", asynqTask.Type()))
		w.logger.Error("task failed (permanent)", append(fields, port.F("elapsed_ms", elapsedMillis(startedAt)), port.F("error", wrapped))...)
		// 缺信封时仍写记录（producer/correlation 留空），保证 dead 任务可按 task_id 追溯。
		w.recordTerminal(ctx, taskID, asynqTask.Type(), queue, retryCount, startedAt, nil,
			port.TaskHistoryStatusFailed, sanitizeErrorMessage(wrapped))
		return asynq.SkipRetry
	}

	envelope, err := decodeEnvelope(asynqTask.Payload())
	if err != nil {
		// 信封格式错误，不可能通过重试修复 → 永久失败。
		retryCount, _ := asynq.GetRetryCount(ctx)
		wrapped := task.NewPermanent(fmt.Errorf("decode task envelope: %w", err))
		w.logger.Error("task failed (permanent)", append(fields, port.F("elapsed_ms", elapsedMillis(startedAt)), port.F("error", wrapped))...)
		w.recordTerminal(ctx, taskID, asynqTask.Type(), queue, retryCount, startedAt, nil,
			port.TaskHistoryStatusFailed, sanitizeErrorMessage(wrapped))
		return asynq.SkipRetry
	}
	if err := envelope.Validate(); err != nil {
		// 信封结构校验失败，不可能通过重试修复 → 永久失败。
		retryCount, _ := asynq.GetRetryCount(ctx)
		wrapped := task.NewPermanent(fmt.Errorf("validate task envelope: %w", err))
		w.logger.Error("task failed (permanent)", append(fields, port.F("elapsed_ms", elapsedMillis(startedAt)), port.F("error", wrapped))...)
		w.recordTerminal(ctx, taskID, asynqTask.Type(), queue, retryCount, startedAt, &envelope,
			port.TaskHistoryStatusFailed, sanitizeErrorMessage(wrapped))
		return asynq.SkipRetry
	}

	fields = append(fields, port.F("producer_id", envelope.ProducerID))
	if envelope.CorrelationID != "" {
		fields = append(fields, port.F("correlation_id", envelope.CorrelationID))
	}

	// Handler 为 nil（注册表定义了任务类型但没有注入 Handler）→ 视为业务缺失，永久失败。
	if definition.Handler == nil {
		retryCount, _ := asynq.GetRetryCount(ctx)
		wrapped := task.NewPermanent(fmt.Errorf("task type %q has no registered handler", definition.Type))
		w.logger.Error("task failed (permanent)", append(fields, port.F("elapsed_ms", elapsedMillis(startedAt)), port.F("error", wrapped))...)
		w.recordTerminal(ctx, taskID, asynqTask.Type(), queue, retryCount, startedAt, &envelope,
			port.TaskHistoryStatusFailed, sanitizeErrorMessage(wrapped))
		return asynq.SkipRetry
	}

	// context.WithTimeout 安全网：与 Gateway 侧 asynq.Timeout(definition.Timeout) 用同一个值，
	// 确保 Handler 总能拿到带 deadline 的 ctx。Asynq Server 层面的 timeout 会取消 context，
	// Worker 这里再加一层 Go 原生 WithTimeout 让行为独立于 Asynq 版本。
	timeoutCtx, cancel := context.WithTimeout(ctx, definition.Timeout)
	defer cancel()

	if err := definition.Handler(timeoutCtx, envelope); err != nil {
		// deadline_exceeded 标记：context 超时取消是可恢复错误（下游慢不是永久不可用），
		// Worker 不把它分类为 PermanentError，走 Asynq 指数退避重试。
		isTimeout := errors.Is(err, context.DeadlineExceeded)

		// Handler 内部可以返回 PermanentError 或普通 error：
		//   - PermanentError → SkipRetry，直达 dead（不重试、不输出 WARN）
		//   - 普通 error     → 原样返回，Asynq 走指数退避重试；即将耗尽时输出 WARN
		logFields := append(fields, port.F("elapsed_ms", elapsedMillis(startedAt)), port.F("error", err))
		if isTimeout {
			logFields = append(logFields, port.F("deadline_exceeded", true))
		}

		if task.IsPermanent(err) {
			retryCount, _ := asynq.GetRetryCount(ctx)
			w.logger.Error("task failed (permanent)", logFields...)
			w.recordTerminal(ctx, taskID, asynqTask.Type(), queue, retryCount, startedAt, &envelope,
				port.TaskHistoryStatusFailed, sanitizeErrorMessage(err))
			return asynq.SkipRetry
		}

		// 可恢复错误路径：只有 Asynq 不再重试时才写 failed 终态。
		// 以 asynq.GetMaxRetry 的实际值为准（Gateway 可显式传入 max_retry），不可用时回退注册表默认值，
		// 避免把「中间重试」误判为最终失败。
		retryCount, _ := asynq.GetRetryCount(ctx)
		maxRetry, ok := asynq.GetMaxRetry(ctx)
		if !ok {
			maxRetry = definition.MaxRetry
		}
		finalAttempt := retryCount >= maxRetry
		if finalAttempt {
			w.logger.Error("task failed", append(logFields, port.F("retry_count", retryCount), port.F("max_retry", maxRetry))...)
			w.recordTerminal(ctx, taskID, asynqTask.Type(), queue, retryCount, startedAt, &envelope,
				port.TaskHistoryStatusFailed, sanitizeErrorMessage(err))
		}

		// 即将耗尽重试次数时输出 WARN，方便运维提前发现重试风暴。
		// WARN 条件：retry_count >= max_retry - 1（最后一次重试前或之后）。
		if retryCount >= maxRetry-1 {
			w.logger.Warn("task exhausting retries",
				append(fields,
					port.F("retry_count", retryCount),
					port.F("max_retry", maxRetry),
					port.F("elapsed_ms", elapsedMillis(startedAt)),
				)...,
			)
		}

		if !finalAttempt {
			w.logger.Error("task failed", logFields...)
		}
		return err
	}

	w.logger.Info("task completed", append(fields, port.F("elapsed_ms", elapsedMillis(startedAt)))...)

	// 成功终态写入历史属于旁路：失败只 WARN，任务仍返回 nil（Redis 侧继续按成功删除）。
	retryCount, _ := asynq.GetRetryCount(ctx)
	w.recordTerminal(ctx, taskID, asynqTask.Type(), queue, retryCount, startedAt, &envelope,
		port.TaskHistoryStatusSucceeded, "")
	return nil
}

// recordTerminal 在任务到达终态（成功或最终失败）后写入历史记录。
// 使用 context.WithoutCancel 派生独立超时，避免任务因超时被取消后无法落库；
// 任何错误只输出 WARN（含 task_id/task_type/queue），不改变任务结果。
// envelope 为 nil 表示信封不可用（未注册类型或解码失败），此时 producer/correlation/data 留空。
func (w *Worker) recordTerminal(ctx context.Context, taskID, taskType, queue string, retryCount int, startedAt time.Time, envelope *task.Envelope, status, errorMessage string) {
	if w.history == nil {
		return
	}

	timeout := w.historyTimeout
	if timeout <= 0 {
		timeout = defaultHistoryTimeout
	}
	historyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()

	completedAt := time.Now()
	record := port.TaskHistoryRecord{
		TaskID:       taskID,
		TaskType:     taskType,
		Queue:        queue,
		RetryCount:   retryCount,
		StartedAt:    startedAt,
		CompletedAt:  completedAt,
		DurationMS:   completedAt.Sub(startedAt).Milliseconds(),
		Status:       status,
		ErrorMessage: errorMessage,
	}
	if envelope != nil {
		record.ProducerID = envelope.ProducerID
		record.CorrelationID = envelope.CorrelationID
		record.Data = envelope.Data
		record.DataTruncated = len(envelope.Data) > port.TaskHistoryMaxDataBytes
	}

	if err := w.history.Record(historyCtx, record); err != nil {
		w.logger.Warn("task history write failed",
			port.F("task_id", taskID),
			port.F("task_type", taskType),
			port.F("queue", queue),
			port.F("error", err),
		)
	}
}

// decodeEnvelope 解析 Envelope；把 json.Unmarshal 的错误转为信封级错误（信封格式问题属 Permanent 范畴）。
func decodeEnvelope(payload []byte) (task.Envelope, error) {
	var env task.Envelope
	if err := jsonUnmarshal(payload, &env); err != nil {
		return task.Envelope{}, err
	}
	return env, nil
}

// jsonUnmarshal 把 encoding/json.Unmarshal 抽成变量，便于单测替换（Worker 适配器单元测试需要 mock）。
var jsonUnmarshal = func(data []byte, v any) error {
	return json.Unmarshal(data, v)
}

func elapsedMillis(startedAt time.Time) int64 {
	return time.Since(startedAt).Milliseconds()
}
