package task

import (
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

// Definition 是任务类型的静态契约：默认队列、执行超时、最大重试次数和允许队列。
type Definition struct {
	Type          Type
	DefaultQueue  string
	Timeout       time.Duration
	MaxRetry      int
	AllowedQueues []string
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
func NewRegistry() *Registry {
	return &Registry{
		definitions: map[Type]Definition{
			TypeSystemPing: {
				Type:          TypeSystemPing,
				DefaultQueue:  QueueDefault,
				Timeout:       30 * time.Second,
				MaxRetry:      5,
				AllowedQueues: []string{QueueCritical, QueueDefault, QueueLow},
			},
		},
	}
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
