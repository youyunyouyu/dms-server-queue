package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/hibiken/asynq"
	"dms-server-queue/internal/config"
	"dms-server-queue/internal/consumer"
	"dms-server-queue/internal/handler"
	"dms-server-queue/internal/queue"
)

func main() {
	if err := run(); err != nil {
		slog.Error("application stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) < 2 {
		return errors.New("usage: dms-server-queue <worker|enqueue>")
	}
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))
	slog.SetDefault(logger)

	switch os.Args[1] {
	case "worker":
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return consumer.Run(ctx, cfg, handler.NewMux(logger), logger)
	case "enqueue":
		client := queue.NewClient(cfg.Redis)
		defer client.Close()
		info, err := client.Enqueue(
			asynq.NewTask(handler.TypeSystemPing, []byte(`{"message":"hello from dms-server-queue"}`)),
			asynq.Queue(cfg.DefaultQueue),
			asynq.MaxRetry(cfg.PingMaxRetry),
		)
		if err != nil {
			return fmt.Errorf("enqueue ping task: %w", err)
		}
		logger.Info("task enqueued", "task_id", info.ID, "queue", info.Queue)
		return nil
	default:
		return fmt.Errorf("unknown command %q; supported: worker, enqueue", os.Args[1])
	}
}
