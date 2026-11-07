package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/hibiken/asynq"
)

const TypeSystemPing = "system:ping"

type pingPayload struct {
	Message string `json:"message"`
}

func NewMux(logger *slog.Logger) *asynq.ServeMux {
	mux := asynq.NewServeMux()
	mux.HandleFunc(TypeSystemPing, func(ctx context.Context, task *asynq.Task) error {
		var payload pingPayload
		if err := json.Unmarshal(task.Payload(), &payload); err != nil {
			return fmt.Errorf("decode ping payload: %w", err)
		}
		logger.Info("ping task consumed", "message", payload.Message)
		return nil
	})
	return mux
}
