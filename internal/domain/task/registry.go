package task

import (
	"context"
	"encoding/json"
	"sort"
	"time"
)

// Type 是任务的稳定类型名，格式为 <domain>:<action>。
type Type string

const (
	// TypeSystemPing 是运维冒烟与端到端验证使用的系统任务。
	TypeSystemPing Type = "system:ping"
)

const (
	// QueueCritical、QueueDefault、QueueLow 是当前允许的队列名。
	QueueCritical = "critical"
	QueueDefault  = "default"
	QueueLow      = "low"
)

// PayloadValidator 校验任务载荷是否符合该任务类型的 schema。
// data 已保证是非 null 的合法 JSON；校验失败返回 ErrInvalidPayload。
type PayloadValidator func(data json.RawMessage) error

// TaskHandler 是任务的业务处理器签名；Handler 实现放在 application 层（domain 不依赖任何框架）。
// Handler 应只关注 envelope.Data 的业务语义，信封的结构校验由 Worker 适配器统一完成。
// Handler 可返回 PermanentError（不可恢复）或普通 error（可恢复，Asynq 会按指数退避重试）。
type TaskHandler func(ctx context.Context, env Envelope) error

// Definition 是任务类型的静态契约：默认队列、执行超时、最大重试次数、允许队列、载荷校验器与 Handler。
type Definition struct {
	Type            Type
	DefaultQueue    string
	Timeout         time.Duration
	MaxRetry        int
	AllowedQueues   []string
	ValidatePayload PayloadValidator
	// Handler 是该任务类型的业务处理器。nil 表示未注册 Handler，Worker 应分类为 PermanentError。
	Handler TaskHandler
}

// AllowsQueue 判断请求队列是否在允许名单内，避免投递到没有 Worker 消费的队列。
func (d Definition) AllowsQueue(queue string) bool {
	for _, allowed := range d.AllowedQueues {
		if allowed == queue {
			return true
		}
	}
	return false
}

// Registry 是任务类型注册表，对外只暴露查询能力。
type Registry struct {
	definitions map[Type]Definition
}

// NewRegistry 创建并初始化任务类型注册表。
// system:ping、email:send、http:post、device:message 的 Handler 由调用方注入（Application 层实现），此处先留 nil。
func NewRegistry() *Registry {
	return &Registry{
		definitions: map[Type]Definition{
			TypeSystemPing: {
				Type:            TypeSystemPing,
				DefaultQueue:    QueueDefault,
				Timeout:         30 * time.Second,
				MaxRetry:        5,
				AllowedQueues:   []string{QueueCritical, QueueDefault, QueueLow},
				ValidatePayload: ValidatePingPayload,
				Handler:         nil,
			},
			TypeEmailSend: {
				Type:            TypeEmailSend,
				DefaultQueue:    QueueDefault,
				Timeout:         60 * time.Second,
				MaxRetry:        5,
				AllowedQueues:   []string{QueueCritical, QueueDefault, QueueLow},
				ValidatePayload: ValidateEmailPayload,
				Handler:         nil, // Story 4.2 注入 application/handler.EmailHandler
			},
			TypeHTTPPost: {
				Type:            TypeHTTPPost,
				DefaultQueue:    QueueDefault,
				Timeout:         60 * time.Second,
				MaxRetry:        5,
				AllowedQueues:   []string{QueueCritical, QueueDefault, QueueLow},
				ValidatePayload: ValidateHTTPPayload,
				Handler:         nil, // Story 4.3 注入 application/handler.HTTPPostHandler
			},
			TypeDeviceMessage: {
				Type:            TypeDeviceMessage,
				DefaultQueue:    QueueDefault,
				Timeout:         30 * time.Second,
				MaxRetry:        3,
				AllowedQueues:   []string{QueueCritical, QueueDefault, QueueLow},
				ValidatePayload: ValidateDeviceMessagePayload,
				Handler:         nil, // Centrifugo Consumer 项目注入 application/handler.DeviceMessageHandler
			},
		},
	}
}

// RegisterType 注册新任务类型 Definition（或覆盖已有类型）。
// 用于集成测试注册临时 task type；生产代码通常在 NewRegistry 中一次性完成所有注册。
func (r *Registry) RegisterType(def Definition) {
	r.definitions[def.Type] = def
}

// RegisterHandler 把 handler 绑定到已注册的任务类型 Definition。
// 未注册的任务类型不做任何修改（返回 false）；已注册则覆盖 Handler 字段并返回 true。
func (r *Registry) RegisterHandler(taskType Type, handler TaskHandler) bool {
	def, ok := r.definitions[taskType]
	if !ok {
		return false
	}
	def.Handler = handler
	r.definitions[taskType] = def
	return true
}

// Lookup 按任务类型查询定义。
func (r *Registry) Lookup(taskType Type) (Definition, bool) {
	definition, ok := r.definitions[taskType]
	return definition, ok
}

// Types 返回注册表中的所有任务类型，顺序稳定，便于按表注册处理器。
func (r *Registry) Types() []Type {
	types := make([]Type, 0, len(r.definitions))
	for taskType := range r.definitions {
		types = append(types, taskType)
	}
	sort.Slice(types, func(i, j int) bool {
		return types[i] < types[j]
	})
	return types
}
