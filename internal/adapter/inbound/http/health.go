// Package httpadapter 提供 Gateway 进程的 HTTP 进站适配器，基于 Gin。
package httpadapter

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"dms-server-queue/internal/application/port"
)

// readyTimeout 是就绪探测的最长等待时间，保证 Redis 不可达时快速返回 503。
const readyTimeout = time.Second

// Pinger 是就绪探测所需的最小 Redis 连通性端口。
// 由基础设施适配器实现，HTTP 层不感知 go-redis 或 Asynq 类型。
type Pinger interface {
	Ping(ctx context.Context) error
}

// healthz 只反映进程存活，因此不依赖 Redis，恒返回 200。
func healthz(c *gin.Context) {
	c.Status(http.StatusOK)
}

// readyz 仅在 Redis PING 成功时返回 200，否则快速失败并返回 503。
func readyz(pinger Pinger, logger port.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		ctx, cancel := context.WithTimeout(c.Request.Context(), readyTimeout)
		defer cancel()

		if err := pinger.Ping(ctx); err != nil {
			logger.Warn("readiness check failed", port.F("error", err))
			c.Status(http.StatusServiceUnavailable)
			return
		}
		c.Status(http.StatusOK)
	}
}

// AccessLogMiddleware 在请求结束后输出结构化访问日志，字段来自 handler 注入的 context。
func AccessLogMiddleware(logger port.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()

		fields := []port.Field{
			port.F("method", c.Request.Method),
			port.F("path", c.Request.URL.Path),
			port.F("status", c.Writer.Status()),
			port.F("elapsed_ms", time.Since(start).Milliseconds()),
		}
		if v, ok := c.Get("producer_id"); ok {
			fields = append(fields, port.F("producer_id", v))
		}
		if v, ok := c.Get("task_type"); ok {
			fields = append(fields, port.F("task_type", v))
		}
		if v, ok := c.Get("correlation_id"); ok {
			fields = append(fields, port.F("correlation_id", v))
		}
		if v, ok := c.Get(requestIDKey); ok {
			fields = append(fields, port.F("request_id", v))
		}
		logger.Info("http request", fields...)
	}
}
