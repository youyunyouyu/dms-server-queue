package port

import "context"

// IdempotencyStore 缓存幂等键到首次投递结果的映射，由 Redis 适配器实现。
//
// scope 用于隔离不同 producer 与 task_type 的幂等空间，Application 只负责拼接 scope；
// key 为调用方传入的 idempotency_key；TTL 由适配器构造时确定，不暴露给用例。
type IdempotencyStore interface {
	// Get 读取已有映射；found=false 表示当前窗口内没有记录。
	Get(ctx context.Context, scope, key string) (TaskResult, bool, error)
	// SaveIfAbsent 原子写入映射；返回 false 表示已存在（未覆盖首次结果）。
	SaveIfAbsent(ctx context.Context, scope, key string, result TaskResult) (bool, error)
}
