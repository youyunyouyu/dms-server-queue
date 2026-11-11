package redisadapter

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"dms-server-queue/internal/application/port"
)

// businessIdempotencyKeyPrefix 是业务幂等键的 Redis key 前缀，与 Gateway 投递幂等（dmsq:idem:）隔离。
// 具体 task type 后缀（email/http）由调用方拼进 businessKey。
const businessIdempotencyKeyPrefix = "dmsq:biz:"

// BusinessIdempotencyStore 用 Redis SETNX 实现 port.BusinessIdempotency ——
// Handler 调 Mark 尝试写入业务幂等键，返回 true 表示首次消费可继续，返回 false 表示已处理过直接跳过。
//
// 与 Gateway 的 IdempotencyStore 不同：
// - Gateway 幂等是 producer+task_type+key 维度，保存 TaskResult（投递结果）
// - 业务幂等是 business_id 维度，只做布尔标记（成功就是成功，不需要首次结果）
type BusinessIdempotencyStore struct {
	client *redis.Client
}

// NewBusinessIdempotencyStore 创建业务幂等适配器；ttl 由 Handler 在每次 Mark 调用时传入（Config 可配）。
func NewBusinessIdempotencyStore(client *redis.Client) *BusinessIdempotencyStore {
	return &BusinessIdempotencyStore{client: client}
}

// Mark 尝试写入 businessKey 键，成功返回 true（首次消费）；已存在返回 false（重复消费）。
// error 只用于 Redis 故障 — Handler 应转可恢复 error，让 Asynq 指数退避重试。
func (s *BusinessIdempotencyStore) Mark(ctx context.Context, businessKey string, ttl time.Duration) (bool, error) {
	saved, err := s.client.SetNX(ctx, businessIdempotencyKeyPrefix+businessKey, "1", ttl).Result()
	if err != nil {
		return false, fmt.Errorf("business idempotency Mark %q: %w", businessKey, err)
	}
	return saved, nil
}

// 编译期检查：BusinessIdempotencyStore 实现 port.BusinessIdempotency
var _ port.BusinessIdempotency = (*BusinessIdempotencyStore)(nil)
