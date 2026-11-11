package task

import (
	"context"
	"testing"
	"time"
)

func TestRegistryLookupSystemPing(t *testing.T) {
	registry := NewRegistry()

	definition, ok := registry.Lookup(TypeSystemPing)
	if !ok {
		t.Fatalf("Lookup(%q) not found", TypeSystemPing)
	}
	if definition.Type != TypeSystemPing {
		t.Fatalf("Type = %q, want %q", definition.Type, TypeSystemPing)
	}
	if definition.DefaultQueue != QueueDefault {
		t.Fatalf("DefaultQueue = %q, want %q", definition.DefaultQueue, QueueDefault)
	}
	if definition.MaxRetry != 5 {
		t.Fatalf("MaxRetry = %d, want 5", definition.MaxRetry)
	}
	if definition.Timeout != 30*time.Second {
		t.Fatalf("Timeout = %v, want 30s", definition.Timeout)
	}
	if !definition.AllowsQueue(QueueCritical) || definition.AllowsQueue("unknown") {
		t.Fatalf("AllowsQueue = %v, want critical allowed and unknown rejected", definition.AllowedQueues)
	}
}

func TestRegistryLookupUnknownType(t *testing.T) {
	registry := NewRegistry()

	if _, ok := registry.Lookup(Type("unknown:task")); ok {
		t.Fatal("Lookup() found an unregistered task type")
	}
}

// TestRegistryLookupNewOutboundTasks 验证 Epic 4 新增的两个出站任务类型被正确注册。
func TestRegistryLookupNewOutboundTasks(t *testing.T) {
	registry := NewRegistry()

	for _, taskType := range []Type{TypeEmailSend, TypeHTTPPost} {
		t.Run(string(taskType), func(t *testing.T) {
			def, ok := registry.Lookup(taskType)
			if !ok {
				t.Fatalf("Lookup(%q) not found", taskType)
			}
			if def.Type != taskType {
				t.Fatalf("Type = %q, want %q", def.Type, taskType)
			}
			if def.DefaultQueue != QueueDefault {
				t.Fatalf("DefaultQueue = %q, want %q", def.DefaultQueue, QueueDefault)
			}
			if def.MaxRetry != 5 {
				t.Fatalf("MaxRetry = %d, want 5", def.MaxRetry)
			}
			if def.Timeout != 60*time.Second {
				t.Fatalf("Timeout = %v, want 60s", def.Timeout)
			}
			if def.ValidatePayload == nil {
				t.Fatal("ValidatePayload is nil, want validator function")
			}
			// Story 4.1 只注册 Handler=nil，由 Story 4.2/4.3 注入
			if def.Handler != nil {
				t.Fatal("Handler should be nil at Story 4.1 stage")
			}
			// AllowedQueues 应包含 critical/default/low
			if !def.AllowsQueue(QueueCritical) || !def.AllowsQueue(QueueDefault) || !def.AllowsQueue(QueueLow) {
				t.Fatalf("AllowsQueue = %v, want all three queues", def.AllowedQueues)
			}
		})
	}
}

// TestRegistryRegisterHandler 验证 Story 4.2/4.3 会用到的 RegisterHandler 流程。
func TestRegistryRegisterHandler(t *testing.T) {
	registry := NewRegistry()

	// 未注册类型返回 false
	if ok := registry.RegisterHandler(Type("unknown:type"), nil); ok {
		t.Fatal("RegisterHandler(unknown type) = true, want false")
	}

	// 已注册类型返回 true 并注入 Handler
	handlerInvoked := false
	handler := func(ctx context.Context, env Envelope) error {
		handlerInvoked = true
		return nil
	}
	if ok := registry.RegisterHandler(TypeEmailSend, handler); !ok {
		t.Fatal("RegisterHandler(TypeEmailSend) = false, want true")
	}

	def, ok := registry.Lookup(TypeEmailSend)
	if !ok {
		t.Fatal("Lookup(TypeEmailSend) not found after RegisterHandler")
	}
	if def.Handler == nil {
		t.Fatal("Handler is nil after RegisterHandler")
	}
	// 直接调 Handler 验证
	_ = def.Handler(context.Background(), Envelope{})
	if !handlerInvoked {
		t.Fatal("Handler not invoked")
	}
}
