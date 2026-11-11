package httpadapter

import (
	"math"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"
	"golang.org/x/time/rate"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
)

// RateLimitMiddleware 为每个 active producer 建立独立的进程内令牌桶，超限返回 429 RATE_LIMITED。
//
// 配额按 producer 隔离，一个 producer 超限不影响其他 producer；多副本部署时每个副本各自限流，
// 总配额随副本数放大（epic 已显式接受的局限）。超限响应的 Retry-After 为等待下一个令牌的秒数。
func RateLimitMiddleware(producers []config.ProducerConfig, rps, burst int, logger port.Logger) gin.HandlerFunc {
	limiters := make(map[string]*rate.Limiter, len(producers))
	for _, p := range producers {
		if p.Active {
			limiters[p.ID] = rate.NewLimiter(rate.Limit(rps), burst)
		}
	}

	return func(c *gin.Context) {
		v, ok := c.Get("producer_id")
		if !ok {
			c.Next()
			return
		}
		producerID, _ := v.(string)
		limiter, ok := limiters[producerID]
		if !ok {
			c.Next()
			return
		}

		reservation := limiter.Reserve()
		if !reservation.OK() {
			c.Next()
			return
		}
		delay := reservation.Delay()
		if delay <= 0 {
			c.Next()
			return
		}

		// 拒绝本次请求时取消预留，避免占用后续请求可用的令牌。
		reservation.Cancel()
		retryAfter := int(math.Ceil(delay.Seconds()))
		if retryAfter < 1 {
			retryAfter = 1
		}
		c.Header("Retry-After", strconv.Itoa(retryAfter))
		if logger != nil {
			logger.Warn("gateway rate limited",
				port.F("producer_id", producerID),
				port.F("retry_after_seconds", retryAfter),
			)
		}
		c.Abort()
		writeError(c, http.StatusTooManyRequests, codeRateLimited, "rate limit exceeded")
	}
}
