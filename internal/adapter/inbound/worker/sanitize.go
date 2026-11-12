package worker

import (
	"regexp"
	"strings"

	"dms-server-queue/internal/application/port"
)

// sensitiveKeyValuePattern 匹配「敏感键 + 分隔符 + 值」形式的错误文本，例如：
//
//	password=hunter2
//	"token": "abc123"
//	Authorization: Bearer xyz
//	access_token=xxx&client_secret=yyy
//	X-API-Key: zzz
//
// 键名允许前后缀（[\w-]*），以覆盖 access_token、client_secret、x-api-key 等复合键名；
// 只脱敏敏感键对应的值，保留完整键名与其余上下文，便于定位问题。
// 值终止于引号、换行、逗号、&、;、} 等分隔符；Authorization/Cookie 允许空格，
// 以覆盖 "Bearer <token>" 形式。
var sensitiveKeyValuePattern = regexp.MustCompile(
	`(?i)\b([\w-]*(?:password|passwd|token|secret|authorization|cookie|api[_-]?key)[\w-]*)\s*["']?\s*[:=]\s*["']?[^"'\r\n,&;}]*`,
)

// sanitizeErrorMessage 把 error 转为可入库的失败原因：
// 先按敏感键名脱敏，再截断到 TaskHistoryMaxErrorMessageBytes 字节，最后保证 UTF-8 有效。
// 截断可能切断多字节字符，strings.ToValidUTF8 会丢弃残缺字节，确保入库内容合法。
func sanitizeErrorMessage(err error) string {
	if err == nil {
		return ""
	}

	message := sensitiveKeyValuePattern.ReplaceAllString(err.Error(), "${1}=***")
	if len(message) > port.TaskHistoryMaxErrorMessageBytes {
		message = message[:port.TaskHistoryMaxErrorMessageBytes]
	}
	return strings.ToValidUTF8(message, "")
}
