package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/hibiken/asynq"
	"dms-server-queue/internal/config"
)

func Run(ctx context.Context, cfg config.Config, mux *asynq.ServeMux, logger *slog.Logger) error {
	server := asynq.NewServer(cfg.Redis, asynq.Config{
		Concurrency: cfg.Concurrency,
		Queues: cfg.Queues,
		Logger: asynqLogger{logger: logger},
	})
	done := make(chan error, 1)
	go func() { done <- server.Run(mux) }()

	select {
	case err := <-done:
		if err != nil { return fmt.Errorf("run asynq server: %w", err) }
		return nil
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	}

	shutdownDone := make(chan struct{})
	go func() { server.Shutdown(); close(shutdownDone) }()
	select {
	case <-shutdownDone:
		logger.Info("worker stopped gracefully")
	case <-time.After(cfg.ShutdownTimeout):
		logger.Warn("worker shutdown timeout exceeded")
		server.Stop()
		<-shutdownDone
	}
	if err := <-done; err != nil { return fmt.Errorf("worker stopped: %w", err) }
	return nil
}

type asynqLogger struct{ logger *slog.Logger }
func (l asynqLogger) Debug(args ...interface{}) { l.logger.Debug(fmt.Sprint(args...)) }
func (l asynqLogger) Info(args ...interface{})  { l.logger.Info(fmt.Sprint(args...)) }
func (l asynqLogger) Warn(args ...interface{})  { l.logger.Warn(fmt.Sprint(args...)) }
func (l asynqLogger) Error(args ...interface{}) { l.logger.Error(fmt.Sprint(args...)) }
func (l asynqLogger) Fatal(args ...interface{}) { l.logger.Error(fmt.Sprint(args...)) }
