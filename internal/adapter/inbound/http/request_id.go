package httpadapter

import (
	"crypto/rand"
	"encoding/hex"

	"github.com/gin-gonic/gin"
)

// RequestIDMiddleware 为每个请求注入 request_id：优先使用 X-Request-ID 头，否则生成 16 字节 hex。
// request_id 写入 Gin context、响应头 X-Request-ID，并贯穿访问日志与错误响应。
func RequestIDMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		rid := c.GetHeader("X-Request-ID")
		if rid == "" {
			var buffer [16]byte
			if _, err := rand.Read(buffer[:]); err == nil {
				rid = hex.EncodeToString(buffer[:])
			}
		}
		if rid != "" {
			c.Set(requestIDKey, rid)
			c.Header("X-Request-ID", rid)
		}
		c.Next()
	}
}
