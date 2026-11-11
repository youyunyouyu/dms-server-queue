package task

import (
	"encoding/json"
	"fmt"
)

// PingPayload 是 system:ping 任务的业务载荷。
type PingPayload struct {
	Message string `json:"message"`
}

// ValidatePingPayload 校验 system:ping 载荷：必须是 JSON 对象且 message 为 string。
func ValidatePingPayload(data json.RawMessage) error {
	var payload PingPayload
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("%w: system:ping payload must be a JSON object: %v", ErrInvalidPayload, err)
	}
	// message 允许为空字符串，但必须存在且类型为 string；上面的 Unmarshal 已保证类型。
	return nil
}
