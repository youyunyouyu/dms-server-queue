package httpadapter

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
)

// 认证失败原因，仅用于结构化日志；不记录 Key 明文、哈希或完整认证头。
const (
	authReasonMissingCredentials = "missing_credentials"
	authReasonMalformedHeader    = "malformed_authorization_header"
	authReasonEmptyToken         = "empty_token"
	authReasonUnknownOrRevoked   = "unknown_or_revoked_key"
	authReasonProducerMismatch   = "producer_mismatch"
)

// AuthMiddleware 校验 Authorization: Bearer <key> 与 X-Producer-Id: <id>。
//
// 对 Key 做 SHA-256 后逐个用常量时间比较查找匹配条目，避免逐字符比较泄露时序信息：
//   - 缺失头、非 Bearer 方案、空 Token、Key 未知或已吊销 → 401 AUTH_FAILED；
//   - Key 有效但 X-Producer-Id 与其绑定不一致 → 403 PRODUCER_MISMATCH；
//   - 校验通过则把 producer_id 注入 Gin context 并放行。
//
// 未知 Key 与已吊销 Key 对调用方表现一致，避免泄露 Key 状态；失败日志只含原因、
// 调用方声明的 producer_id 与远端地址，不写 Key 明文或哈希。
func AuthMiddleware(producers []config.ProducerConfig, logger port.Logger) gin.HandlerFunc {
	return func(c *gin.Context) {
		authHeader := c.GetHeader("Authorization")
		producerID := strings.TrimSpace(c.GetHeader("X-Producer-Id"))
		if authHeader == "" || producerID == "" {
			denyAuth(c, logger, http.StatusUnauthorized, codeAuthFailed,
				"missing Authorization or X-Producer-Id header", authReasonMissingCredentials, producerID)
			return
		}

		token, ok := strings.CutPrefix(authHeader, "Bearer ")
		if !ok {
			denyAuth(c, logger, http.StatusUnauthorized, codeAuthFailed,
				"Authorization header must use the Bearer scheme", authReasonMalformedHeader, producerID)
			return
		}
		token = strings.TrimSpace(token)
		if token == "" {
			denyAuth(c, logger, http.StatusUnauthorized, codeAuthFailed,
				"Authorization bearer token must not be empty", authReasonEmptyToken, producerID)
			return
		}

		// 先对全部条目做常量时间比较，再判断是否 active 与 id 是否匹配，
		// 避免通过响应差异推断某个 Key 是否存在或已被吊销。
		sum := sha256.Sum256([]byte(token))
		tokenHash := hex.EncodeToString(sum[:])

		var matched *config.ProducerConfig
		for i := range producers {
			if subtle.ConstantTimeCompare([]byte(tokenHash), []byte(producers[i].KeySHA256)) == 1 {
				matched = &producers[i]
				break
			}
		}

		if matched == nil || !matched.Active {
			denyAuth(c, logger, http.StatusUnauthorized, codeAuthFailed,
				"invalid or revoked API key", authReasonUnknownOrRevoked, producerID)
			return
		}

		if matched.ID != producerID {
			denyAuth(c, logger, http.StatusForbidden, codeProducerMismatch,
				"X-Producer-Id does not match the API key binding", authReasonProducerMismatch, producerID)
			return
		}

		c.Set("producer_id", matched.ID)
		c.Next()
	}
}

// denyAuth 终止请求并输出统一错误体；失败日志只记录非敏感字段。
func denyAuth(c *gin.Context, logger port.Logger, status int, code, message, reason, producerID string) {
	if logger != nil {
		fields := []port.Field{
			port.F("reason", reason),
			port.F("remote_addr", c.ClientIP()),
		}
		if producerID != "" {
			fields = append(fields, port.F("producer_id", producerID))
		}
		logger.Warn("gateway auth failed", fields...)
	}

	c.Abort()
	writeError(c, status, code, message)
}
