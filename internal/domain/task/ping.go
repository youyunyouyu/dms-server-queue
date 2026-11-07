package task

// PingPayload 是 system:ping 任务的业务载荷。
type PingPayload struct {
	Message string `json:"message"`
}
