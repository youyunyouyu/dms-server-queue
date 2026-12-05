package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/hibiken/asynq"

	centrifugoadapter "dms-server-queue/internal/adapter/inbound/centrifugo"
	httpadapter "dms-server-queue/internal/adapter/inbound/http"
	"dms-server-queue/internal/adapter/inbound/worker"
	asynqadapter "dms-server-queue/internal/adapter/outbound/asynq"
	centrifugooutbound "dms-server-queue/internal/adapter/outbound/centrifugo"
	httpclientadapter "dms-server-queue/internal/adapter/outbound/httpclient"
	mysqladapter "dms-server-queue/internal/adapter/outbound/mysql"
	redisadapter "dms-server-queue/internal/adapter/outbound/redis"
	smtpadapter "dms-server-queue/internal/adapter/outbound/smtp"
	"dms-server-queue/internal/application/handler"
	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/application/usecase"
	"dms-server-queue/internal/config"
	"dms-server-queue/internal/domain/task"
	"dms-server-queue/internal/observability"
)

const usage = `用法：dms-queue <command>

可用子命令：
  gateway        启动 HTTP 健康检查与任务投递服务
  worker         启动任务 Worker（消费 device:message 等任务类型）
  consumer       启动 Centrifugo Raw Device 汇总频道 Consumer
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
	if command != "gateway" && command != "worker" && command != "consumer" && command != "enqueue-ping" {
		return fmt.Errorf("%w: unknown command %q", errUsage, command)
	}

	cfg, err := config.Load(config.DefaultPath)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	base, logger := observability.NewLogger(cfg.LogLevel)
	defer func() {
		// zap 对 stdout 调用 Sync 在 Windows 上会返回 "The handle is invalid"，
		// 这是平台已知行为（stdout 无法 fsync），不属于真实错误，忽略即可。
		_ = base.Sync()
	}()

	registry := task.NewRegistry()
	// 装配各任务类型的 Handler；Composition Root 唯一持有 TaskHandler 绑定权。
	registry.RegisterHandler(task.TypeSystemPing, handler.PingHandler)
	switch command {
	case "gateway":
		return runGateway(cfg, logger, registry)
	case "worker":
		return runWorker(cfg, logger, observability.NewAsynqLogger(base), registry)
	case "consumer":
		return runConsumer(cfg, logger, registry)
	case "enqueue-ping":
		return runEnqueuePing(cfg, logger, registry)
	default:
		return fmt.Errorf("%w: unknown command %q", errUsage, command)
	}
}

// runGateway 启动提供健康端点与任务投递 API 的 HTTP 服务，收到信号后优雅关闭。
func runGateway(cfg config.Config, logger port.Logger, registry *task.Registry) error {
	// Redis 客户端由 Composition Root 创建，供就绪探测与幂等存储共享，避免重复建连。
	redisClient := redisadapter.NewClient(cfg.Redis.Addr, cfg.Redis.Username, cfg.Redis.Password, cfg.Redis.DB)
	defer func() {
		if err := redisClient.Close(); err != nil {
			logger.Warn("close redis client failed", port.F("error", err))
		}
	}()

	pinger := httpadapter.NewRedisPinger(redisClient)

	publisher := asynqadapter.NewClient(cfg.Redis, registry)
	defer func() {
		if err := publisher.Close(); err != nil {
			logger.Warn("close asynq client failed", port.F("error", err))
		}
	}()

	idempotencyStore := redisadapter.NewIdempotencyStore(redisClient, cfg.Gateway.Idempotency.TTL)
	enqueueTask := usecase.NewEnqueueTask(publisher, registry, idempotencyStore)

	server := &http.Server{
		Addr:              cfg.Gateway.ListenAddr,
		Handler:           httpadapter.NewServer(pinger, logger, enqueueTask, cfg.Gateway.Auth.Producers, cfg.Gateway.MaxPayloadBytes, cfg.Gateway.RateLimit),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.ListenAndServe()
	}()
	logger.Info("gateway started", port.F("listen_addr", cfg.Gateway.ListenAddr))

	select {
	case err := <-serveErr:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return fmt.Errorf("serve gateway: %w", err)
	case <-ctx.Done():
		logger.Info("gateway stopping")
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown gateway: %w", err)
	}
	return nil
}

// runWorker 启动 Worker 并在 SIGINT/SIGTERM 后优雅关闭。
// 装配 email:send 和 http:post Handler 所需的出站适配器与业务幂等端口（Redis）。
func runWorker(cfg config.Config, logger port.Logger, asynqLogger asynq.Logger, registry *task.Registry) error {
	// Redis 客户端供 Gateway IdempotencyStore 和 BusinessIdempotency 共用（Worker 进程内只建一个连接池）。
	redisClient := redisadapter.NewClient(cfg.Redis.Addr, cfg.Redis.Username, cfg.Redis.Password, cfg.Redis.DB)
	defer func() {
		if err := redisClient.Close(); err != nil {
			logger.Warn("close redis client failed", port.F("error", err))
		}
	}()

	// 业务幂等端口（email:send + http:post 共用同一个 Store，通过 businessKey 前缀隔离）
	bizIdempotency := redisadapter.NewBusinessIdempotencyStore(redisClient)

	// ===== email:send Handler 装配 =====
	smtpSender := smtpadapter.NewClient(cfg.Email)
	emailHandler := handler.NewEmailHandler(smtpSender, bizIdempotency, cfg.Email.IdempotencyTTL, logger)
	if registered := registry.RegisterHandler(task.TypeEmailSend, emailHandler.Handle); !registered {
		return fmt.Errorf("worker: failed to register handler for %q (not found in registry)", task.TypeEmailSend)
	}

	// ===== http:post Handler 装配 =====
	httpClient := httpclientadapter.NewClient(cfg.HTTPOutbound.Timeout)
	httpPostHandler := handler.NewHTTPPostHandler(
		httpClient,
		bizIdempotency,
		cfg.HTTPOutbound.IdempotencyTTL,
		cfg.HTTPOutbound.AllowedSchemes,
		cfg.HTTPOutbound.SSRFBlacklist,
		logger,
	)
	if registered := registry.RegisterHandler(task.TypeHTTPPost, httpPostHandler.Handle); !registered {
		return fmt.Errorf("worker: failed to register handler for %q (not found in registry)", task.TypeHTTPPost)
	}

	// ===== device:message Handler 装配 =====
	phpHTTPClient := httpclientadapter.NewClient(cfg.DeviceMessage.PHPTTimeout)
	deviceMsgHandler := handler.NewDeviceMessageHandler(
		phpHTTPClient,
		bizIdempotency,
		cfg.DeviceMessage.BizIdempotencyTTL,
		cfg.DeviceMessage.PHPEndpoint,
		cfg.DeviceMessage.PHPPath,
		logger,
	)
	if registered := registry.RegisterHandler(task.TypeDeviceMessage, deviceMsgHandler.Handle); !registered {
		return fmt.Errorf("worker: failed to register handler for %q (not found in registry)", task.TypeDeviceMessage)
	}
	if cfg.DeviceMessage.PHPEndpoint == "" {
		logger.Warn("device:message handler registered but php_endpoint is empty; worker must be configured to process device messages")
	}

	// ===== 任务历史旁路装配 =====
	// mysql 配置缺失或连接失败都只禁用历史写入，不阻塞 Worker 启动与消费；
	// 历史错误由 Worker 在写入时降级为 WARN，不改变任务结果。
	history, closeHistory := newTaskHistory(cfg, logger)
	if closeHistory != nil {
		defer func() {
			if err := closeHistory(); err != nil {
				logger.Warn("close mysql history failed", port.F("error", err))
			}
		}()
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 历史清理随 Worker 一起运行：启动即清理一次，之后按 cleanup_interval 周期执行。
	// 只有历史适配器可用时才启动；goroutine 必须在本函数返回前退出，避免适配器关闭后仍访问连接池。
	var cleanupWG sync.WaitGroup
	if maintenance, ok := history.(port.TaskHistoryMaintenance); ok {
		cleaner := usecase.NewCleanupTaskHistory(
			maintenance,
			cfg.MySQL.Retention,
			cfg.MySQL.CleanupInterval,
			cfg.MySQL.CleanupBatchSize,
			logger,
		)
		cleanupWG.Add(1)
		go func() {
			defer cleanupWG.Done()
			cleaner.Run(ctx)
		}()
	}

	runErr := worker.New(cfg, logger, asynqLogger, registry, history).Run(ctx)

	// Worker 返回后先取消清理循环并等待其退出，再由 defer 关闭历史适配器。
	stop()
	cleanupWG.Wait()

	if runErr != nil {
		return fmt.Errorf("run worker: %w", runErr)
	}
	return nil
}

// newTaskHistory 依据配置构建任务历史适配器；禁用时返回 nil 与 nil 关闭函数。
// 配置缺失或连接失败只输出 WARN，不阻塞 Worker 启动；写入失败由 Worker 侧降级为 WARN。
func newTaskHistory(cfg config.Config, logger port.Logger) (port.TaskHistory, func() error) {
	if !cfg.MySQL.Enabled {
		logger.Warn("task history disabled: mysql config missing")
		return nil, nil
	}

	history, err := mysqladapter.New(cfg.MySQL, logger)
	if err != nil {
		logger.Warn("task history disabled", port.F("error", err))
		return nil, nil
	}
	return history, history.Close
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

// runConsumer 启动 Centrifugo Raw Device 汇总频道 Consumer。
//
// 支持两种设备消息处理模式（由 config.DeviceMessage.Mode 控制）：
//   - queue（默认）：Consumer → EnqueueTask → Asynq → Worker 异步消费 → PHP API
//   - direct：Consumer → 同步调 PHP API → 推送 Centrifugo Publish 到结果频道（跳过 Asynq）
//
// 依赖：Centrifugo Consumer 配置（centrifugo）+ Redis。
// direct 模式额外依赖：device_message 完整配置 + centrifugo.publish 配置 + PHP endpoint。
// 配置中 centrifugo.enabled=false 时 Consumer 不启动、进程直接退出（退出码 0）。
func runConsumer(cfg config.Config, logger port.Logger, registry *task.Registry) error {
	if !cfg.Centrifugo.Enabled {
		logger.Info("centrifugo consumer not enabled in config; nothing to do")
		return nil
	}

	logger.Info("centrifugo consumer starting",
		port.F("device_message_mode", cfg.DeviceMessage.Mode),
	)

	// Redis 客户端：queue 模式给 IdempotencyStore，direct 模式给 BusinessIdempotency。
	redisClient := redisadapter.NewClient(cfg.Redis.Addr, cfg.Redis.Username, cfg.Redis.Password, cfg.Redis.DB)
	defer func() {
		if err := redisClient.Close(); err != nil {
			logger.Warn("close redis client failed", port.F("error", err))
		}
	}()

	var deviceHandler centrifugoadapter.Handler

	switch cfg.DeviceMessage.Mode {
	case "direct":
		// Direct 模式：Consumer 直接同步调 PHP API 后推送 Centrifugo。
		// 需要完整的 device_message + centrifugo.publish + php_endpoint 配置。
		if cfg.DeviceMessage.PHPEndpoint == "" {
			return fmt.Errorf("consumer direct mode requires device_message.php_endpoint")
		}
		if cfg.Centrifugo.Publish.HTTPEndpoint == "" || cfg.Centrifugo.Publish.APIKey == "" {
			return fmt.Errorf("consumer direct mode requires centrifugo.publish.http_endpoint and api_key")
		}

		httpClient := httpclientadapter.NewClient(cfg.DeviceMessage.PHPTTimeout)
		bizIdempotency := redisadapter.NewBusinessIdempotencyStore(redisClient)
		cfPublisher := centrifugooutbound.NewPublisher(
			cfg.Centrifugo.Publish.HTTPEndpoint,
			cfg.Centrifugo.Publish.APIKey,
			cfg.Centrifugo.Publish.Timeout,
		)

		deviceHandler = centrifugoadapter.NewDeviceMessageHandlerDirect(
			httpClient,
			bizIdempotency,
			cfg.DeviceMessage.BizIdempotencyTTL,
			cfg.DeviceMessage.PHPEndpoint,
			cfg.DeviceMessage.PHPPath,
			cfg.DeviceMessage.PHPTTimeout,
			cfPublisher,
			cfg.DeviceMessage.DirectConcurrency,
			logger,
		)

		logger.Info("centrifugo consumer direct mode configured",
			port.F("php_endpoint", cfg.DeviceMessage.PHPEndpoint+cfg.DeviceMessage.PHPPath),
			port.F("publish_http_endpoint", cfg.Centrifugo.Publish.HTTPEndpoint),
			port.F("publish_channel_pattern", "$connection:{connection_id}:response"),
			port.F("direct_concurrency", cfg.DeviceMessage.DirectConcurrency),
		)

	default: // "queue"
		// Queue 模式（默认）：EnqueueTask → Asynq → Worker。
		publisher := asynqadapter.NewClient(cfg.Redis, registry)
		defer func() {
			if err := publisher.Close(); err != nil {
				logger.Warn("close asynq client failed", port.F("error", err))
			}
		}()

		idempotencyStore := redisadapter.NewIdempotencyStore(redisClient, cfg.Gateway.Idempotency.TTL)
		enqueueTask := usecase.NewEnqueueTask(publisher, registry, idempotencyStore)

		deviceHandler = centrifugoadapter.NewDeviceMessageHandler(enqueueTask, logger)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	consumer := centrifugoadapter.NewConsumer(cfg.Centrifugo, logger)
	for _, channel := range cfg.Centrifugo.Channels {
		consumer.RegisterHandler(channel, deviceHandler)
	}
	if err := consumer.Run(ctx); err != nil {
		return fmt.Errorf("run centrifugo consumer: %w", err)
	}
	return nil
}
