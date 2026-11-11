package main

import (
	"errors"
	"strings"
	"testing"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/config"
)

func TestRunRejectsMissingCommand(t *testing.T) {
	err := run(nil)
	if err == nil {
		t.Fatal("run() error = nil, want usage error")
	}
	if !errors.Is(err, errUsage) {
		t.Fatalf("run() error = %v, want usage error", err)
	}
}

// TestUsageListsGateway 确保用法文本与已支持的三容器子命令保持一致。
func TestUsageListsGateway(t *testing.T) {
	for _, command := range []string{"gateway", "worker", "enqueue-ping"} {
		if !strings.Contains(usage, command) {
			t.Fatalf("usage does not mention %q", command)
		}
	}
}

func TestRunRejectsUnknownCommand(t *testing.T) {
	err := run([]string{"foo"})
	if err == nil {
		t.Fatal("run() error = nil, want usage error")
	}
	if !errors.Is(err, errUsage) {
		t.Fatalf("run() error = %v, want usage error", err)
	}
	if !strings.Contains(err.Error(), "foo") {
		t.Fatalf("run() error = %q, want it to contain the unknown command", err)
	}
}

// warnCollector 只记录 WARN 消息，用于验证历史禁用时的启动告警。
type warnCollector struct {
	warns []string
}

func (w *warnCollector) Debug(string, ...port.Field) {}
func (w *warnCollector) Info(string, ...port.Field)  {}
func (w *warnCollector) Error(string, ...port.Field) {}

func (w *warnCollector) Warn(msg string, _ ...port.Field) {
	w.warns = append(w.warns, msg)
}

// TestNewTaskHistoryDisabledWithoutMySQLConfig 验证 mysql 整节缺失时禁用历史并输出一次 WARN，
// 且不返回可关闭的适配器（进程继续正常启动）。
func TestNewTaskHistoryDisabledWithoutMySQLConfig(t *testing.T) {
	logger := &warnCollector{}

	history, closeHistory := newTaskHistory(config.Config{}, logger)

	if history != nil {
		t.Fatalf("history = %v, want nil when mysql config is missing", history)
	}
	if closeHistory != nil {
		t.Fatal("closeHistory != nil, want nil when history is disabled")
	}
	if len(logger.warns) != 1 {
		t.Fatalf("warns = %v, want exactly one warning", logger.warns)
	}
	if logger.warns[0] != "task history disabled: mysql config missing" {
		t.Fatalf("warn = %q, want 'task history disabled: mysql config missing'", logger.warns[0])
	}
}
