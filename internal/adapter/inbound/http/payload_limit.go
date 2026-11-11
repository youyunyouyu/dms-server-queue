package httpadapter

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// MaxBytesMiddleware 用 http.MaxBytesReader 限制请求体大小，超限返回 413 PAYLOAD_TOO_LARGE。
//
// 该中间件必须在认证中间件之前执行，确保超限请求在解析 body 前被拒绝；
// Gin 的 ShouldBindJSON 在读取超限 body 时会返回 http.ErrRequestEntityTooLarge。
func MaxBytesMiddleware(maxBytes int) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, int64(maxBytes))
		c.Next()
	}
}
