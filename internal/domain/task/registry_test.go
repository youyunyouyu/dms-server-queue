package task

import (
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
