// Package redisadapter 提供共享 Redis 客户端与幂等存储适配器。
package redisadapter

import "github.com/redis/go-redis/v9"

// NewClient 依据 Redis 连接参数创建客户端；由 Composition Root 创建并关闭，
// 供就绪探测与幂等存储共享，避免进程内重复创建客户端。
func NewClient(addr, username, password string, db int) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:     addr,
		Username: username,
		Password: password,
		DB:       db,
	})
}
