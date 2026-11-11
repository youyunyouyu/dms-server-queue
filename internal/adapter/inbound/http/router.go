package httpadapter

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/application/usecase"
	"dms-server-queue/internal/config"
)

// 路由前缀与分组常量集中定义，避免路径字符串散落在装配代码中。
const (
	routeHealthz = "/healthz"
	routeReadyz  = "/readyz"
	apiV1Prefix  = "/v1"
	routeTasks   = "/tasks"
)

// Server 持有 gateway 的 Gin 引擎与依赖，对外暴露为 http.Handler。
type Server struct {
	engine *gin.Engine
}

// NewServer 装配 Gin 路由：健康端点、访问日志、request_id、payload 限制、认证、限流与 POST /v1/tasks。
//
// /healthz 与 /readyz 不需要认证；/v1/* 依次经 AccessLog → MaxBytes → Auth → RateLimit。
// RateLimit 依赖 Auth 注入的 producer_id，因此必须排在 Auth 之后；请求日志含 task_type、
// producer_id、correlation_id、request_id、status 与耗时。
func NewServer(pinger Pinger, logger port.Logger, enqueueTask *usecase.EnqueueTask, producers []config.ProducerConfig, maxPayloadBytes int, rateLimit config.GatewayRateLimitConfig) http.Handler {
	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	engine.Use(gin.Recovery(), RequestIDMiddleware())

	// 健康端点不经过认证与限流，供探针直接访问。
	engine.GET(routeHealthz, healthz)
	engine.GET(routeReadyz, readyz(pinger, logger))

	// /v1 业务分组的中间件顺序即为安全边界：先限制体积，再认证，最后按 producer 限流。
	taskHandler := NewTaskHandler(enqueueTask)
	v1 := engine.Group(
		apiV1Prefix,
		AccessLogMiddleware(logger),
		MaxBytesMiddleware(maxPayloadBytes),
		AuthMiddleware(producers, logger),
		RateLimitMiddleware(producers, rateLimit.RPS, rateLimit.Burst, logger),
	)
	{
		v1.POST(routeTasks, taskHandler.Post)
	}

	return engine
}
