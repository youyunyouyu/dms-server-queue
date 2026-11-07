package asynqadapter

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hibiken/asynq"

	"dms-server-queue/internal/domain/task"
)

// newTestClient 构造不主动连接 Redis 的客户端，便于测试投递前的校验分支。
func newTestClient() *Client {
	return NewClient(asynq.RedisClientOpt{Addr: "127.0.0.1:1"}, task.NewRegistry())
}

func TestEnqueuePingRejectsUnknownQueue(t *testing.T) {
	client := newTestClient()
	defer client.Close()

	_, err := client.EnqueuePing(context.Background(), "unknown", "correlation-1", "hello")
	if err == nil {
		t.Fatal("EnqueuePing() error = nil, want unknown queue rejection")
	}
	if !strings.Contains(err.Error(), "unknown") {
		t.Fatalf("EnqueuePing() error = %q, want it to name the rejected queue", err)
	}
}

func TestEnqueuePingReportsUnreachableRedis(t *testing.T) {
	client := newTestClient()
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	_, err := client.EnqueuePing(ctx, task.QueueDefault, "correlation-1", "hello")
	if err == nil {
		t.Fatal("EnqueuePing() error = nil, want Redis connection error")
	}
}
