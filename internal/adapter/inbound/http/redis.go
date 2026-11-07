package httpadapter

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

// RedisPinger 用 go-redis 实现 Pinger，是 gateway 进程内唯一创建 Redis 客户端的位置。
type RedisPinger struct {
	client *redis.Client
}

// NewRedisPinger 依据 Redis 连接参数创建客户端；调用方负责调用 Close。
func NewRedisPinger(addr, username, password string, db int) *RedisPinger {
	return &RedisPinger{
		client: redis.NewClient(&redis.Options{
			Addr:     addr,
			Username: username,
			Password: password,
			DB:       db,
		}),
	}
}

// Ping 执行一次 Redis PING，用于就绪探测；超时与取消由调用方的 context 控制。
func (p *RedisPinger) Ping(ctx context.Context) error {
	if err := p.client.Ping(ctx).Err(); err != nil {
		return fmt.Errorf("ping redis: %w", err)
	}
	return nil
}

// Close 释放 Redis 客户端连接。
func (p *RedisPinger) Close() error {
	if err := p.client.Close(); err != nil {
		return fmt.Errorf("close redis client: %w", err)
	}
	return nil
}
