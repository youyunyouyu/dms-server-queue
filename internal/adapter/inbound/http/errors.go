package httpadapter

import "github.com/gin-gonic/gin"

// 错误码是 Producer 可依赖的稳定契约，详见 docs/api-contract.md 的错误响应章节。
const (
	codeInvalidRequest     = "INVALID_REQUEST"
	codeTaskTypeNotAllowed = "TASK_TYPE_NOT_ALLOWED"
	codeInvalidPayload     = "INVALID_PAYLOAD"
	codeAuthFailed         = "AUTH_FAILED"
	codeProducerMismatch   = "PRODUCER_MISMATCH"
	codePayloadTooLarge    = "PAYLOAD_TOO_LARGE"
	codeRateLimited        = "RATE_LIMITED"
	codeRedisUnavailable   = "REDIS_UNAVAILABLE"
)

// errorResponse 是统一错误响应体，所有 4xx/5xx 均返回此结构。
type errorResponse struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"request_id"`
}

// requestIDKey 是 Gin context 中存储 request_id 的键。
const requestIDKey = "request_id"

// requestIDFromContext 从 Gin context 取出 request_id；不存在时返回空字符串。
func requestIDFromContext(c *gin.Context) string {
	v, ok := c.Get(requestIDKey)
	if !ok {
		return ""
	}
	s, _ := v.(string)
	return s
}

// writeError 输出统一错误响应，并把 request_id 写入响应头。
func writeError(c *gin.Context, status int, code, message string) {
	rid := requestIDFromContext(c)
	c.Header("X-Request-ID", rid)
	c.JSON(status, errorResponse{
		Code:      code,
		Message:   message,
		RequestID: rid,
	})
}
