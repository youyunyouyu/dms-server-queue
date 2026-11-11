package task

import "errors"

// 本文件定义任务领域的稳定错误，HTTP 层与 Worker 适配器通过 errors.Is/As 判定并映射到各自语义。
// 错误消息仅供内部日志与调试，不直接对外暴露。

var (
	// ErrTaskTypeNotAllowed 表示 task_type 不在注册表允许列表内。
	ErrTaskTypeNotAllowed = errors.New("task type not allowed")
	// ErrQueueNotAllowed 表示请求队列不在该任务类型的允许名单内。
	ErrQueueNotAllowed = errors.New("queue not allowed for task type")
	// ErrInvalidPayload 表示 payload schema 校验失败。
	ErrInvalidPayload = errors.New("invalid task payload")
	// ErrPermanentTaskFailure 表示任务执行失败且重试无意义；Worker 适配器会翻译为 asynq.SkipRetry 直达 dead。
	ErrPermanentTaskFailure = errors.New("permanent task failure")
)

// PermanentError 包装一个确定不可恢复的底层错误；Worker 适配器据此翻译为 SkipRetry，避免无意义重试。
// Domain 层只定义分类，Asynq 的 SkipRetry 概念仅在 Adapter 层出现，符合六边形架构边界。
type PermanentError struct {
	inner error
}

// Error 返回包装错误的字符串表示。
func (p *PermanentError) Error() string {
	if p.inner != nil {
		return p.inner.Error()
	}
	return ErrPermanentTaskFailure.Error()
}

// Unwrap 同时暴露「永久失败」分类与底层错误，使 errors.Is(err, ErrPermanentTaskFailure)
// 与 errors.Is(err, ErrInvalidPayload) 等底层哨兵判断都能成立。
func (p *PermanentError) Unwrap() []error {
	if p.inner == nil {
		return []error{ErrPermanentTaskFailure}
	}
	return []error{ErrPermanentTaskFailure, p.inner}
}

// NewPermanent 把 err 包装为 PermanentError；err 为 nil 时返回 ErrPermanentTaskFailure 本身。
// 若 err 已是 *PermanentError，直接原样返回（不二次包装）。
func NewPermanent(err error) error {
	if err == nil {
		return ErrPermanentTaskFailure
	}
	var existing *PermanentError
	if errors.As(err, &existing) {
		return err
	}
	return &PermanentError{inner: err}
}

// IsPermanent 判断 err 是否为永久失败（PermanentError 或直接等于 ErrPermanentTaskFailure）。
func IsPermanent(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrPermanentTaskFailure) {
		return true
	}
	var pe *PermanentError
	return errors.As(err, &pe)
}
