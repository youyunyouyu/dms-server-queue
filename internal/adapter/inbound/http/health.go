// Package httpadapter 提供 Gateway 进程的 HTTP 进站适配器。
package httpadapter

import (
	"context"
	"net/http"
	"time"

	"dms-server-queue/internal/application/port"
)

// readyTimeout 是就绪探测的最长等待时间，保证 Redis 不可达时快速返回 503。
const readyTimeout = time.Second

// Pinger 是就绪探测所需的最小 Redis 连通性端口。
// 由基础设施适配器实现，HTTP 层不感知 go-redis 或 Asynq 类型。
type Pinger interface {
	Ping(ctx context.Context) error
}

// Handler 提供存活与就绪探针，响应中不包含配置、堆栈或内部错误详情。
type Handler struct {
	pinger Pinger
	logger port.Logger
}

// NewHandler 注册 /healthz 与 /readyz，并返回可直接挂载的 HTTP 处理器。
func NewHandler(pinger Pinger, logger port.Logger) http.Handler {
	handler := &Handler{pinger: pinger, logger: logger}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", handler.healthz)
	mux.HandleFunc("/readyz", handler.readyz)
	return mux
}

// healthz 只反映进程存活，因此不依赖 Redis，恒返回 200。
func (h *Handler) healthz(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
}

// readyz 仅在 Redis PING 成功时返回 200，否则快速失败并返回 503。
func (h *Handler) readyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
	defer cancel()

	if err := h.pinger.Ping(ctx); err != nil {
		h.logger.Warn("readiness check failed", port.F("error", err))
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.WriteHeader(http.StatusOK)
}
