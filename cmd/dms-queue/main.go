package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/hibiken/asynq"

	"dms-server-queue/internal/adapter/inbound/worker"
	asynqadapter "dms-server-queue/internal/adapter/outbound/asynq"
	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
	"dms-server-queue/internal/domain/task"
	"dms-server-queue/internal/observability"
)

const usage = `用法：dms-queue <command>

可用子命令：
  worker         启动任务 Worker
  enqueue-ping   投递一条 system:ping 冒烟任务`

// errUsage 表示命令行用法错误，主函数打印用法并以非零状态退出。
var errUsage = errors.New("invalid usage")

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		if errors.Is(err, errUsage) {
			fmt.Fprintln(os.Stderr, usage)
		}
		os.Exit(1)
	}
}

// run 校验子命令、加载配置、创建日志并执行对应流程。
func run(args []string) error {
	if len(args) == 0 {
		return errUsage
	}

	command := args[0]
	if command != "worker" && command != "enqueue-ping" {
		return fmt.Errorf("%w: unknown command %q", errUsage, command)
	}

	cfg, err := config.Load(config.DefaultPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	base, logger := observability.NewLogger(cfg.LogLevel)
	defer func() {
		if err := base.Sync(); err != nil {
			fmt.Fprintln(os.Stderr, "flush logs:", err)
		}
	}()

	registry := task.NewRegistry()
	switch command {
	case "worker":
		return runWorker(cfg, logger, observability.NewAsynqLogger(base), registry)
	case "enqueue-ping":
		return runEnqueuePing(cfg, logger, registry)
	default:
		return fmt.Errorf("%w: unknown command %q", errUsage, command)
	}
}

// runWorker 启动 Worker 并在 SIGINT/SIGTERM 后优雅关闭。
func runWorker(cfg config.Config, logger port.Logger, asynqLogger asynq.Logger, registry *task.Registry) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := worker.New(cfg, logger, asynqLogger, registry).Run(ctx); err != nil {
		return fmt.Errorf("run worker: %w", err)
	}
	return nil
}

// runEnqueuePing 投递一条冒烟任务并输出 task_id 与 queue。
func runEnqueuePing(cfg config.Config, logger port.Logger, registry *task.Registry) error {
	correlationID, err := newCorrelationID()
	if err != nil {
		return fmt.Errorf("generate correlation id: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client := asynqadapter.NewClient(cfg.Redis, registry)
	defer func() {
		if err := client.Close(); err != nil {
			logger.Warn("close asynq client failed", port.F("error", err))
		}
	}()

	taskID, err := client.EnqueuePing(ctx, cfg.DefaultQueue, correlationID, "hello from dms-queue")
	if err != nil {
		return fmt.Errorf("enqueue-ping: %w", err)
	}

	logger.Info("ping task enqueued",
		port.F("task_id", taskID),
		port.F("task_type", string(task.TypeSystemPing)),
		port.F("queue", cfg.DefaultQueue),
		port.F("producer_id", task.DefaultProducerID),
		port.F("correlation_id", correlationID),
	)
	return nil
}

// newCorrelationID 生成随机的关联 ID，用于串联投递与消费日志。
func newCorrelationID() (string, error) {
	var buffer [16]byte
	if _, err := rand.Read(buffer[:]); err != nil {
		return "", fmt.Errorf("read random bytes: %w", err)
	}
	return hex.EncodeToString(buffer[:]), nil
}
