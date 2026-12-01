package centrifugo

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/centrifugal/centrifuge-go"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/application/usecase"
	"dms-server-queue/internal/config"
	"dms-server-queue/internal/domain/task"
)

// Consumer 是 Centrifugo Raw Device 汇总频道消息消费者。
//
// 职责：
//  1. 通过 centrifuge-go 建立 WebSocket 连接并完成 token 认证
//  2. 订阅固定频道 $device:events
//  3. 收到消息 → 解析 Envelope → 校验 → 调用 EnqueueTask 投递 device:message
//  4. 利用 centrifuge-go 内置重连机制处理断线
//
// 架构约束：
//   - 不直接操作 Redis / Asynq Client，全部通过 EnqueueTask UseCase 投递
//   - 不做 payload 业务转换（保持设备原始 JSON）
//   - Envelope 校验在 Consumer 层完成，非法消息拒绝投递
type Consumer struct {
	cfg     config.CentrifugoConfig
	enqueue *usecase.EnqueueTask
	logger  port.Logger
}

// NewConsumer 创建 Centrifugo Consumer；Composition Root 装配时调用。
func NewConsumer(cfg config.CentrifugoConfig, enqueueTask *usecase.EnqueueTask, logger port.Logger) *Consumer {
	return &Consumer{
		cfg:     cfg,
		enqueue: enqueueTask,
		logger:  logger,
	}
}

// Run 启动 Consumer：连接 Centrifugo、订阅频道、循环收消息。
// 阻塞直到 ctx 取消或连接永久失败。
func (c *Consumer) Run(ctx context.Context) error {
	if !c.cfg.Enabled {
		c.logger.Info("centrifugo consumer disabled by config")
		return nil
	}

	c.logger.Info("centrifugo consumer starting",
		port.F("endpoint", c.cfg.Endpoint),
		port.F("channel", c.cfg.Channel),
	)

	// 私有频道（$ 前缀）需要订阅 token，缺失时提前告警，便于排查订阅被拒问题。
	if c.cfg.SubscriptionToken == "" {
		c.logger.Warn("centrifugo subscription_token is empty; private channel subscription may be rejected",
			port.F("channel", c.cfg.Channel),
		)
	}

	// 构造 centrifuge-go Config
	clientCfg := centrifuge.Config{
		Token: c.cfg.Token,
	}
	if c.cfg.Reconnect.Enabled {
		clientCfg.MinReconnectDelay = c.cfg.Reconnect.InitialDelay
		clientCfg.MaxReconnectDelay = c.cfg.Reconnect.MaxDelay
	} else {
		// 禁用重连：设置极大值让 SDK 只尝试一次
		clientCfg.MaxReconnectDelay = 0
	}

	client := centrifuge.NewJsonClient(c.cfg.Endpoint, clientCfg)

	// 订阅创建与消息投递闭包（在 OnConnected 里调用）
	setupSubscription := func() error {
		// 汇总频道 $device:events 属于私有频道，必须携带订阅 token，
		// 否则即使连接成功，服务端也会拒绝订阅请求。
		sub, err := client.NewSubscription(c.cfg.Channel, centrifuge.SubscriptionConfig{
			Token: c.cfg.SubscriptionToken,
		})
		if err != nil {
			return fmt.Errorf("create subscription: %w", err)
		}

		sub.OnPublication(func(event centrifuge.PublicationEvent) {
			c.handlePublication(ctx, event.Data)
		})

		if err := sub.Subscribe(); err != nil {
			return fmt.Errorf("subscribe channel %q: %w", c.cfg.Channel, err)
		}

		c.logger.Info("centrifugo subscribed",
			port.F("channel", c.cfg.Channel),
			port.F("stage", "subscribe"),
			port.F("status", "subscribed"),
		)
		return nil
	}

	// 连接成功时订阅
	client.OnConnected(func(_ centrifuge.ConnectedEvent) {
		c.logger.Info("centrifugo connected",
			port.F("stage", "connect"),
			port.F("status", "connected"),
		)
		if err := setupSubscription(); err != nil {
			c.logger.Error("centrifugo setup subscription failed",
				port.F("error", err),
			)
		}
	})

	// 连接断开时记录（重连由 SDK 自动处理）
	client.OnDisconnected(func(event centrifuge.DisconnectedEvent) {
		c.logger.Warn("centrifugo disconnected",
			port.F("code", event.Code),
			port.F("reason", event.Reason),
			port.F("stage", "connect"),
			port.F("status", "disconnected"),
		)
	})

	// Connect 是非阻塞调用：触发建连后立即返回，真正的连接与重连由 SDK 在后台处理。
	// 因此这里必须等待 Context 取消，否则进程会在建连完成前就直接退出。
	if err := client.Connect(); err != nil {
		client.Close()
		return fmt.Errorf("centrifugo connect failed: %w", err)
	}

	<-ctx.Done()
	client.Close()
	c.logger.Info("centrifugo consumer shutdown due to context cancel")
	return nil
}

// handlePublication 处理 Centrifugo 发布的一条消息。
//
// 流程：解析 Envelope → 校验 → 构造 DeviceMessagePayload → 调用 EnqueueTask.Execute。
// 投递成功/失败均记录结构化日志。
func (c *Consumer) handlePublication(ctx context.Context, raw []byte) {
	// 1. 解析 Envelope
	env, err := ParseEnvelope(raw)
	if err != nil {
		c.logger.Error("centrifugo envelope parse failed",
			port.F("stage", "parse"),
			port.F("status", "invalid"),
			port.F("error", err),
			port.F("raw_preview", truncateRaw(string(raw), 200)),
		)
		return
	}

	// 2. 校验 Envelope 必要字段
	if err := env.Validate(); err != nil {
		c.logger.Error("centrifugo envelope validation failed",
			port.F("event_id", env.EventID),
			port.F("device_id", env.DeviceID),
			port.F("stage", "validate"),
			port.F("status", "invalid"),
			port.F("error", err),
		)
		return
	}

	c.logger.Info("centrifugo envelope received",
		port.F("event_id", env.EventID),
		port.F("device_id", env.DeviceID),
		port.F("connection_id", env.ConnectionID),
		port.F("message_type", env.MessageType),
		port.F("producer_id", task.ProducerIDCentrifugoRawDevice),
		port.F("task_type", string(task.TypeDeviceMessage)),
		port.F("stage", "receive"),
		port.F("status", "ok"),
	)

	// 3. 构造 DeviceMessagePayload JSON
	payload, err := env.ToTaskPayload()
	if err != nil {
		c.logger.Error("centrifugo envelope to task payload failed",
			port.F("event_id", env.EventID),
			port.F("error", err),
		)
		return
	}

	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		c.logger.Error("centrifugo task payload marshal failed",
			port.F("event_id", env.EventID),
			port.F("error", err),
		)
		return
	}

	// 4. 投递到 Asynq
	output, err := c.enqueue.Execute(ctx, usecase.EnqueueTaskInput{
		TaskType:       task.TypeDeviceMessage,
		ProducerID:     task.ProducerIDCentrifugoRawDevice,
		CorrelationID:  env.EventID,
		IdempotencyKey: env.EventID,
		Data:           payloadBytes,
	})

	if err != nil {
		c.logger.Warn("centrifugo enqueue task failed",
			port.F("event_id", env.EventID),
			port.F("device_id", env.DeviceID),
			port.F("producer_id", task.ProducerIDCentrifugoRawDevice),
			port.F("stage", "enqueue"),
			port.F("status", "failed"),
			port.F("error", err),
		)
		return
	}

	c.logger.Info("centrifugo task enqueued",
		port.F("event_id", env.EventID),
		port.F("device_id", env.DeviceID),
		port.F("connection_id", env.ConnectionID),
		port.F("message_type", env.MessageType),
		port.F("task_id", output.TaskID),
		port.F("queue", output.Queue),
		port.F("task_type", string(output.TaskType)),
		port.F("producer_id", output.ProducerID),
		port.F("correlation_id", env.EventID),
		port.F("stage", "enqueue"),
		port.F("status", "success"),
	)
}

// truncateRaw 截断原始消息预览到指定长度，避免日志输出过长。
func truncateRaw(raw string, maxLen int) string {
	if len(raw) <= maxLen {
		return raw
	}
	return raw[:maxLen] + "..."
}
