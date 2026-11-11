package redisadapter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"

	"dms-server-queue/internal/application/port"
)

// idempotencyKeyPrefix 是幂等记录的 Redis key 前缀，跨服务契约固定为 dmsq:idem:。
const idempotencyKeyPrefix = "dmsq:idem:"

// IdempotencyStore 用 Redis 实现 port.IdempotencyStore：SETNX 原子占位 + TTL。
type IdempotencyStore struct {
	client *redis.Client
	ttl    time.Duration
}

// NewIdempotencyStore 创建幂等存储；ttl 决定幂等窗口长度。
func NewIdempotencyStore(client *redis.Client, ttl time.Duration) *IdempotencyStore {
	return &IdempotencyStore{client: client, ttl: ttl}
}

// Get 读取幂等键对应的首次投递结果；不存在时返回 found=false。
func (s *IdempotencyStore) Get(ctx context.Context, scope, key string) (port.TaskResult, bool, error) {
	raw, err := s.client.Get(ctx, s.redisKey(scope, key)).Bytes()
	if errors.Is(err, redis.Nil) {
		return port.TaskResult{}, false, nil
	}
	if err != nil {
		return port.TaskResult{}, false, fmt.Errorf("get idempotency record: %w", err)
	}

	var result port.TaskResult
	if err := json.Unmarshal(raw, &result); err != nil {
		return port.TaskResult{}, false, fmt.Errorf("decode idempotency record: %w", err)
	}
	return result, true, nil
}

// SaveIfAbsent 以 SET NX + TTL 原子写入；返回 false 表示已存在首次结果，不覆盖。
func (s *IdempotencyStore) SaveIfAbsent(ctx context.Context, scope, key string, result port.TaskResult) (bool, error) {
	payload, err := json.Marshal(result)
	if err != nil {
		return false, fmt.Errorf("encode idempotency record: %w", err)
	}

	saved, err := s.client.SetNX(ctx, s.redisKey(scope, key), payload, s.ttl).Result()
	if err != nil {
		return false, fmt.Errorf("save idempotency record: %w", err)
	}
	return saved, nil
}

// redisKey 拼接 `dmsq:idem:{scope}:{key}`；scope 由用例按 producer + task_type 生成。
func (s *IdempotencyStore) redisKey(scope, key string) string {
	return idempotencyKeyPrefix + scope + ":" + key
}
