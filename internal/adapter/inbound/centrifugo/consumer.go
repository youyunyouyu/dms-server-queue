package centrifugo

import (
	"context"
	"fmt"
	"sync"

	"github.com/centrifugal/centrifuge-go"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
)

// Consumer 是 Centrifugo 消息消费者：单连接 + 连接令牌自动订阅 + 多 Handler 按频道分发。
//
// 职责：
//  1. 通过 centrifuge-go 建立 WebSocket 连接，使用连接令牌（Token）完成认证
//  2. 订阅由 Centrifugo 依据连接令牌中的 channels 自动完成，Consumer 不主动 Subscribe
//  3. 收到 Publication 后按 channel 分发给已注册的 Handler
//  4. 维护连接生命周期三态：Connecting / Connected / Ready（所有期望频道订阅成功）
//  5. 利用 centrifuge-go 内置重连机制处理断线
//
// 架构约束：
//   - 不直接操作 Redis / Asynq Client，业务投递由各 Handler 经 UseCase 完成
//   - 不把 centrifuge 框架类型暴露到 Domain/Application
type Consumer struct {
	cfg    config.CentrifugoConfig
	logger port.Logger

	mu       sync.RWMutex
	handlers map[string]Handler

	// 连接状态（受 mu 保护）
	connected  bool
	ready      bool
	subscribed map[string]struct{} // 当前连接已确认订阅成功的频道集合
}

// NewConsumer 创建 Consumer；handlers 初始为空，由 Composition Root 通过 RegisterHandler 注册。
func NewConsumer(cfg config.CentrifugoConfig, logger port.Logger) *Consumer {
	return &Consumer{
		cfg:      cfg,
		logger:   logger,
		handlers: make(map[string]Handler),
	}
}

// RegisterHandler 为指定 channel 注册消息 Handler；同一 channel 重复注册会覆盖。
// 必须在 Run 之前调用。
func (c *Consumer) RegisterHandler(channel string, h Handler) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.handlers[channel] = h
}

// Ready 返回当前是否已连接且配置期望的所有频道均已订阅成功。
func (c *Consumer) Ready() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.ready
}

// Run 启动 Consumer：连接 Centrifugo 并循环处理自动订阅频道的消息。
// 阻塞直到 ctx 取消或连接永久失败。
func (c *Consumer) Run(ctx context.Context) error {
	if !c.cfg.Enabled {
		c.logger.Info("centrifugo consumer disabled by config")
		return nil
	}

	c.mu.RLock()
	registered := make([]string, 0, len(c.handlers))
	for ch := range c.handlers {
		registered = append(registered, ch)
	}
	c.mu.RUnlock()

	c.logger.Info("centrifugo consumer starting",
		port.F("endpoint", c.cfg.Endpoint),
		port.F("expected_channels", c.cfg.Channels),
		port.F("registered_handlers", registered),
	)

	// 构造 centrifuge-go Config：仅携带连接令牌，自动订阅由令牌中的 channels 驱动。
	clientCfg := centrifuge.Config{
		Token: c.cfg.Token,
	}
	if c.cfg.Reconnect.Enabled {
		clientCfg.MinReconnectDelay = c.cfg.Reconnect.InitialDelay
		clientCfg.MaxReconnectDelay = c.cfg.Reconnect.MaxDelay
	} else {
		// 禁用重连：设置 0 让 SDK 只尝试一次
		clientCfg.MaxReconnectDelay = 0
	}

	client := centrifuge.NewJsonClient(c.cfg.Endpoint, clientCfg)

	// 连接生命周期事件（三态：Connecting / Connected / Ready）
	client.OnConnecting(func(_ centrifuge.ConnectingEvent) {
		c.onConnecting()
	})
	client.OnConnected(func(e centrifuge.ConnectedEvent) {
		c.onConnected(e)
	})
	client.OnDisconnected(func(event centrifuge.DisconnectedEvent) {
		c.onDisconnected(event)
	})

	// 自动订阅事件：Centrifugo 依据连接令牌完成订阅后触发。
	// OnSubscribed 用于 Ready 判定与 Token/配置漂移告警；OnPublication 按 channel 分发。
	client.OnSubscribed(func(e centrifuge.ServerSubscribedEvent) {
		c.onSubscribed(e)
	})
	client.OnUnsubscribed(func(e centrifuge.ServerUnsubscribedEvent) {
		c.onUnsubscribed(e)
	})
	client.OnPublication(func(e centrifuge.ServerPublicationEvent) {
		c.dispatch(ctx, e.Channel, e.Data)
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

// onConnecting 处理连接中事件：重置连接与订阅状态。
func (c *Consumer) onConnecting() {
	c.mu.Lock()
	c.connected = false
	c.ready = false
	c.subscribed = make(map[string]struct{})
	c.mu.Unlock()

	c.logger.Info("centrifugo connecting",
		port.F("stage", "connect"),
		port.F("status", "connecting"),
	)
}

// onConnected 处理连接成功事件：仅记录连接状态并重置订阅追踪。
// 注意：此处不再主动 Subscribe，订阅由 Centrifugo 依据连接令牌自动完成。
func (c *Consumer) onConnected(e centrifuge.ConnectedEvent) {
	c.mu.Lock()
	c.connected = true
	c.ready = false
	c.subscribed = make(map[string]struct{})
	c.mu.Unlock()

	c.logger.Info("centrifugo connected",
		port.F("client_id", e.ClientID),
		port.F("stage", "connect"),
		port.F("status", "connected"),
	)
}

// onDisconnected 处理断开事件：重置连接与订阅状态（重连由 SDK 自动处理）。
func (c *Consumer) onDisconnected(event centrifuge.DisconnectedEvent) {
	c.mu.Lock()
	c.connected = false
	c.ready = false
	c.subscribed = make(map[string]struct{})
	c.mu.Unlock()

	c.logger.Warn("centrifugo disconnected",
		port.F("code", event.Code),
		port.F("reason", event.Reason),
		port.F("stage", "connect"),
		port.F("status", "disconnected"),
	)
}

// onSubscribed 处理某个自动订阅频道订阅成功事件。
//
// 记录已订阅频道；若该频道不在配置期望列表则告警（Token 与配置漂移）；
// 当配置期望的所有频道均已订阅时进入 Ready 状态。
func (c *Consumer) onSubscribed(e centrifuge.ServerSubscribedEvent) {
	c.mu.Lock()
	if c.subscribed == nil {
		c.subscribed = make(map[string]struct{})
	}
	c.subscribed[e.Channel] = struct{}{}
	unexpected := !containsChannel(c.cfg.Channels, e.Channel)
	ready := c.allExpectedSubscribedLocked()
	if ready {
		c.ready = true
	}
	c.mu.Unlock()

	if unexpected {
		c.logger.Warn("centrifugo subscribed to unexpected channel (not in config channels)",
			port.F("channel", e.Channel),
			port.F("config_channels", c.cfg.Channels),
			port.F("stage", "subscribe"),
			port.F("status", "unexpected"),
		)
		return
	}

	c.logger.Info("centrifugo channel subscribed",
		port.F("channel", e.Channel),
		port.F("stage", "subscribe"),
		port.F("status", "subscribed"),
	)

	if ready {
		c.logger.Info("centrifugo consumer ready",
			port.F("channels", c.cfg.Channels),
			port.F("stage", "subscribe"),
			port.F("status", "ready"),
		)
	}
}

// onUnsubscribed 处理自动订阅频道取消订阅事件：从已订阅集合移除并退出 Ready。
func (c *Consumer) onUnsubscribed(e centrifuge.ServerUnsubscribedEvent) {
	c.mu.Lock()
	delete(c.subscribed, e.Channel)
	c.ready = false
	c.mu.Unlock()

	c.logger.Warn("centrifugo channel unsubscribed",
		port.F("channel", e.Channel),
		port.F("stage", "subscribe"),
		port.F("status", "unsubscribed"),
	)
}

// dispatch 按 channel 分发一条自动订阅频道的消息到对应 Handler。
//
// 未注册 Handler 的频道记录告警并丢弃（不影响其他频道）；
// Handler 返回 error 时由 Handler 自身负责详尽日志，此处不再重复记录，避免日志重复。
func (c *Consumer) dispatch(ctx context.Context, channel string, data []byte) {
	c.mu.RLock()
	handler, ok := c.handlers[channel]
	c.mu.RUnlock()

	if !ok {
		c.logger.Warn("centrifugo no handler registered for channel",
			port.F("channel", channel),
			port.F("stage", "dispatch"),
			port.F("status", "no_handler"),
			port.F("raw_preview", truncateRaw(string(data), 200)),
		)
		return
	}

	// Handler 已记录 event_id / device_id 等详尽日志；error 仅用于测试与未来扩展。
	_ = handler.Handle(ctx, channel, data)
}

// allExpectedSubscribedLocked 判定配置期望的所有频道是否均已订阅成功。
// 调用方必须持有 c.mu。
func (c *Consumer) allExpectedSubscribedLocked() bool {
	for _, ch := range c.cfg.Channels {
		if _, ok := c.subscribed[ch]; !ok {
			return false
		}
	}
	return true
}

// containsChannel 判断频道是否在列表中。
func containsChannel(channels []string, target string) bool {
	for _, ch := range channels {
		if ch == target {
			return true
		}
	}
	return false
}

// truncateRaw 截断原始消息预览到指定长度，避免日志输出过长。
func truncateRaw(raw string, maxLen int) string {
	if len(raw) <= maxLen {
		return raw
	}
	return raw[:maxLen] + "..."
}
