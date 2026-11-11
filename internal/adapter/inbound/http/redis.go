package httpadapter

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// RedisPinger 用 go-redis 客户端实现 Pinger；客户端由 Composition Root 创建并共享，
// 供就绪探测与幂等存储复用，关闭由创建方负责。
type RedisPinger struct {
	client *redis.Client
}

// NewRedisPinger 使用共享 Redis 客户端构造就绪探测器。
func NewRedisPinger(client *redis.Client) *RedisPinger {
	return &RedisPinger{client: client}
}

// Ping 执行一次 Redis PING，用于就绪探测；超时与取消由调用方的 context 控制。
func (p *RedisPinger) Ping(ctx context.Context) error {
	if err := p.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("ping redis: %w", err)
	}
	return nil
}
