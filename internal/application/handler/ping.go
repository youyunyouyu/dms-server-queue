// Package handler 按任务类型提供业务处理器。
// 本包属于 Application 层：只依赖 Domain（task）与标准库，不能 import Asynq/Gin/go-redis 等框架。
// Handler 在 Composition Root（cmd/dms-queue/main.go）装配时通过 Registry.RegisterHandler 注入到对应任务类型定义。
package handler

import (
	"context"
	"encoding/json"
	"fmt"

	"dms-server-queue/internal/domain/task"
)

// PingHandler 是 system:ping 的业务处理器：解析信封内的 PingPayload，失败返回 PermanentError
// （业务载荷格式错误不可重试），成功返回 nil。
func PingHandler(_ context.Context, envelope task.Envelope) error {
	var payload task.PingPayload
	if err := json.Unmarshal(envelope.Data, &payload); err != nil {
		return task.NewPermanent(fmt.Errorf("decode %s payload: %w", task.TypeSystemPing, err))
	}
	return nil
}
