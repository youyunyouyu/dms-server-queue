package usecase

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"dms-server-queue/internal/application/port"
)

// stubMaintenance 是 port.TaskHistoryMaintenance 的测试替身，按调用序记录参数并交给 fn 决定结果。
type stubMaintenance struct {
	mu      sync.Mutex
	calls   int
	befores []time.Time
	sizes   []int
	fn      func(call int, before time.Time, batchSize int) (int, error)
}

func (s *stubMaintenance) DeleteExpired(_ context.Context, before time.Time, batchSize int) (int, error) {
	s.mu.Lock()
	s.calls++
	call := s.calls
	s.befores = append(s.befores, before)
	s.sizes = append(s.sizes, batchSize)
	s.mu.Unlock()

	if s.fn != nil {
		return s.fn(call, before, batchSize)
	}
	return 0, nil
}

func (s *stubMaintenance) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// cleanupLogger 是并发安全的日志端口替身，只关心 WARN 与取消/完成日志。
type cleanupLogger struct {
	mu    sync.Mutex
	warns []string
	infos []string
}

func (l *cleanupLogger) Debug(string, ...port.Field) {}
func (l *cleanupLogger) Error(string, ...port.Field) {}

func (l *cleanupLogger) Info(msg string, _ ...port.Field) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.infos = append(l.infos, msg)
}

func (l *cleanupLogger) Warn(msg string, _ ...port.Field) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warns = append(l.warns, msg)
}

func (l *cleanupLogger) hasWarn(msg string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, recorded := range l.warns {
		if recorded == msg {
			return true
		}
	}
	return false
}

func (l *cleanupLogger) hasInfo(msg string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, recorded := range l.infos {
		if recorded == msg {
			return true
		}
	}
	return false
}

// TestCleanupOnceTreatsContextCancelAsCancellation 验证进程关闭导致 DELETE 返回 context.Canceled 时，
// 只记录 cancelled 的 INFO，不输出误导性的 "cleanup failed" WARN。
func TestCleanupOnceTreatsContextCancelAsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	store := &stubMaintenance{fn: func(_ int, _ time.Time, _ int) (int, error) {
		cancel()
		return 0, context.Canceled
	}}
	logger := &cleanupLogger{}
	uc := NewCleanupTaskHistory(store, 90*24*time.Hour, 24*time.Hour, 1000, logger)

	uc.CleanupOnce(ctx)

	if logger.hasWarn("task history cleanup failed") {
		t.Fatalf("warns = %v, want no failure WARN when context is cancelled", logger.warns)
	}
	if !logger.hasInfo("task history cleanup cancelled") {
		t.Fatalf("infos = %v, want task history cleanup cancelled", logger.infos)
	}
}

// TestCleanupOnceDeletesExpiredInBatches 覆盖超出一批的场景：batch=2、5 条过期记录应调用 3 次并全部删除。
func TestCleanupOnceDeletesExpiredInBatches(t *testing.T) {
	remaining := 5
	store := &stubMaintenance{fn: func(_ int, _ time.Time, batchSize int) (int, error) {
		deleted := batchSize
		if deleted > remaining {
			deleted = remaining
		}
		remaining -= deleted
		return deleted, nil
	}}
	logger := &cleanupLogger{}
	uc := NewCleanupTaskHistory(store, 90*24*time.Hour, 24*time.Hour, 2, logger)

	uc.CleanupOnce(context.Background())

	if remaining != 0 {
		t.Fatalf("remaining = %d, want 0 (all expired rows deleted)", remaining)
	}
	if store.callCount() != 3 {
		t.Fatalf("DeleteExpired calls = %d, want 3", store.callCount())
	}
	for i, size := range store.sizes {
		if size != 2 {
			t.Fatalf("DeleteExpired call %d batchSize = %d, want 2", i+1, size)
		}
	}
	if len(logger.warns) != 0 {
		t.Fatalf("warns = %v, want none", logger.warns)
	}
}

// TestCleanupOnceUsesRetentionCutoff 覆盖 cutoff 约为 now-retention，且批量大小按配置传递。
func TestCleanupOnceUsesRetentionCutoff(t *testing.T) {
	retention := 90 * 24 * time.Hour
	store := &stubMaintenance{}
	logger := &cleanupLogger{}
	uc := NewCleanupTaskHistory(store, retention, 24*time.Hour, 1000, logger)

	beforeCall := time.Now()
	uc.CleanupOnce(context.Background())
	afterCall := time.Now()

	if store.callCount() != 1 {
		t.Fatalf("DeleteExpired calls = %d, want 1", store.callCount())
	}
	if store.sizes[0] != 1000 {
		t.Fatalf("batchSize = %d, want 1000", store.sizes[0])
	}
	got := store.befores[0]
	if got.Before(beforeCall.Add(-retention)) || got.After(afterCall.Add(-retention)) {
		t.Fatalf("cutoff = %v, want about %v", got, afterCall.Add(-retention))
	}
}

// TestCleanupOnceStopsOnErrorAndLogsWarn 覆盖 DELETE 失败：本轮结束并输出 WARN，不继续删除。
func TestCleanupOnceStopsOnErrorAndLogsWarn(t *testing.T) {
	store := &stubMaintenance{fn: func(_ int, _ time.Time, _ int) (int, error) {
		return 0, errors.New("mysql down")
	}}
	logger := &cleanupLogger{}
	uc := NewCleanupTaskHistory(store, 90*24*time.Hour, 24*time.Hour, 1000, logger)

	uc.CleanupOnce(context.Background())

	if store.callCount() != 1 {
		t.Fatalf("DeleteExpired calls = %d, want 1 (stop after error)", store.callCount())
	}
	if !logger.hasWarn("task history cleanup failed") {
		t.Fatalf("warns = %v, want task history cleanup failed", logger.warns)
	}
}

// TestRunContinuesAfterCleanupError 覆盖周期触发：首轮失败只 WARN，后续周期仍继续执行。
func TestRunContinuesAfterCleanupError(t *testing.T) {
	secondCall := make(chan struct{})
	store := &stubMaintenance{fn: func(call int, _ time.Time, _ int) (int, error) {
		if call == 1 {
			return 0, errors.New("mysql down")
		}
		if call == 2 {
			close(secondCall)
		}
		return 0, nil
	}}
	logger := &cleanupLogger{}
	uc := NewCleanupTaskHistory(store, 90*24*time.Hour, 10*time.Millisecond, 1000, logger)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		uc.Run(ctx)
	}()

	select {
	case <-secondCall:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("second cleanup round did not run after the first one failed")
	}
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return within 1s after context cancellation")
	}
	if !logger.hasWarn("task history cleanup failed") {
		t.Fatalf("warns = %v, want task history cleanup failed", logger.warns)
	}
}

// TestRunExitsOnContextCancel 覆盖清理循环运行中取消 ctx：循环在 1s 内退出。
func TestRunExitsOnContextCancel(t *testing.T) {
	firstCall := make(chan struct{})
	var once sync.Once
	store := &stubMaintenance{fn: func(_ int, _ time.Time, batchSize int) (int, error) {
		once.Do(func() { close(firstCall) })
		// 始终返回满批，确保没有取消信号时会无限循环。
		return batchSize, nil
	}}
	logger := &cleanupLogger{}
	uc := NewCleanupTaskHistory(store, 90*24*time.Hour, time.Hour, 1000, logger)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		uc.Run(ctx)
	}()

	select {
	case <-firstCall:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("cleanup loop did not start")
	}
	cancel()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run did not return within 1s after context cancellation")
	}
}
