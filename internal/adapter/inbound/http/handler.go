package httpadapter

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	"dms-server-queue/internal/application/usecase"
	"dms-server-queue/internal/domain/task"
)

// taskRequest 是 POST /v1/tasks 的请求体；data 为任务类型各自的 JSON 载荷。
type taskRequest struct {
	TaskType          string          `json:"task_type"`
	CorrelationID     string          `json:"correlation_id"`
	IdempotencyKey    string          `json:"idempotency_key"`
	Queue             string          `json:"queue"`
	Data              json.RawMessage `json:"data"`
	ScheduleInSeconds *int64          `json:"schedule_in_seconds"`
	MaxRetry          *int            `json:"max_retry"`
}

// taskResponse 是投递成功的响应体，字段与任务信封一一对应。
type taskResponse struct {
	TaskID     string `json:"task_id"`
	Queue      string `json:"queue"`
	TaskType   string `json:"task_type"`
	ProducerID string `json:"producer_id"`
}

// TaskHandler 处理 POST /v1/tasks，把 HTTP 请求翻译为 EnqueueTask 用例输入。
type TaskHandler struct {
	enqueueTask *usecase.EnqueueTask
}

// NewTaskHandler 创建任务投递 handler。
func NewTaskHandler(enqueueTask *usecase.EnqueueTask) *TaskHandler {
	return &TaskHandler{enqueueTask: enqueueTask}
}

// Post 解析请求体、调用用例并返回 202；错误统一映射到错误体 {code,message,request_id}。
func (h *TaskHandler) Post(c *gin.Context) {
	producerID, _ := c.Get("producer_id")

	var req taskRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		if isPayloadTooLarge(err) {
			writeError(c, http.StatusRequestEntityTooLarge, codePayloadTooLarge, "request body exceeds max_payload_bytes")
			return
		}
		writeError(c, http.StatusBadRequest, codeInvalidRequest, "invalid JSON request body")
		return
	}

	if req.TaskType == "" {
		writeError(c, http.StatusBadRequest, codeInvalidRequest, "task_type is required")
		return
	}

	trimmed := bytes.TrimSpace(req.Data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		writeError(c, http.StatusBadRequest, codeInvalidPayload, "data is required and must not be null")
		return
	}

	c.Set("task_type", req.TaskType)
	c.Set("correlation_id", req.CorrelationID)

	out, err := h.enqueueTask.Execute(c.Request.Context(), usecase.EnqueueTaskInput{
		TaskType:          task.Type(req.TaskType),
		ProducerID:        producerID.(string),
		CorrelationID:     req.CorrelationID,
		IdempotencyKey:    req.IdempotencyKey,
		Queue:             req.Queue,
		Data:              req.Data,
		ScheduleInSeconds: scheduleInSeconds(req.ScheduleInSeconds),
		MaxRetry:          req.MaxRetry,
	})
	if err != nil {
		writeUsecaseError(c, err)
		return
	}

	c.Header("X-Request-ID", requestIDFromContext(c))
	c.JSON(http.StatusAccepted, taskResponse{
		TaskID:     out.TaskID,
		Queue:      out.Queue,
		TaskType:   string(out.TaskType),
		ProducerID: out.ProducerID,
	})
}

// scheduleInSeconds 把可选指针转换为 int64；nil 时返回 0（即时投递）。
func scheduleInSeconds(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}

// writeUsecaseError 根据用例错误类型映射到 HTTP 状态码与错误码。
func writeUsecaseError(c *gin.Context, err error) {
	switch {
	case usecase.IsTaskTypeNotAllowed(err):
		writeError(c, http.StatusBadRequest, codeTaskTypeNotAllowed, err.Error())
	case usecase.IsQueueNotAllowed(err):
		writeError(c, http.StatusBadRequest, codeInvalidRequest, err.Error())
	case usecase.IsInvalidPayload(err):
		writeError(c, http.StatusBadRequest, codeInvalidPayload, err.Error())
	case usecase.IsServiceUnavailable(err):
		// Enqueue 或幂等存储失败均视为队列依赖暂时不可用，按契约返回 503 REDIS_UNAVAILABLE。
		writeError(c, http.StatusServiceUnavailable, codeRedisUnavailable, "queue service temporarily unavailable")
	default:
		writeError(c, http.StatusBadRequest, codeInvalidRequest, err.Error())
	}
}

// isPayloadTooLarge 判断错误是否为请求体超限。
func isPayloadTooLarge(err error) bool {
	var maxBytesErr *http.MaxBytesError
	return errors.As(err, &maxBytesErr)
}
