package usecase

import (
	"context"
	"errors"
	"testing"

	"dms-server-queue/internal/application/port"
	"dms-server-queue/internal/domain/task"
)

type stubPublisher struct {
	got   port.TaskRequest
	err   error
	task  port.TaskResult
	calls int
}

func (s *stubPublisher) EnqueueTask(_ context.Context, req port.TaskRequest) (port.TaskResult, error) {
	s.calls++
	s.got = req
	if s.err != nil {
		return port.TaskResult{}, s.err
	}
	return s.task, nil
}

func TestEnqueueTaskGeneratesCorrelationIDWhenEmpty(t *testing.T) {
	publisher := &stubPublisher{task: port.TaskResult{TaskID: "t1", Queue: "default", TaskType: task.TypeSystemPing, ProducerID: "system"}}
	uc := NewEnqueueTask(publisher, task.NewRegistry(), nil)

	out, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:   task.TypeSystemPing,
		ProducerID: "system",
		Data:       []byte(`{"message":"hi"}`),
	})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if publisher.got.CorrelationID == "" {
		t.Fatal("CorrelationID was not generated")
	}
	if out.TaskID != "t1" {
		t.Fatalf("TaskID = %q, want t1", out.TaskID)
	}
}

func TestEnqueueTaskRejectsUnregisteredType(t *testing.T) {
	uc := NewEnqueueTask(&stubPublisher{}, task.NewRegistry(), nil)

	_, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:   task.Type("unknown:task"),
		ProducerID: "system",
		Data:       []byte(`{}`),
	})
	if err == nil {
		t.Fatal("Execute() error = nil, want error for unregistered task type")
	}
}

func TestEnqueueTaskWrapsPublisherError(t *testing.T) {
	publisher := &stubPublisher{err: errors.New("redis down")}
	uc := NewEnqueueTask(publisher, task.NewRegistry(), nil)

	_, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:   task.TypeSystemPing,
		ProducerID: "system",
		Data:       []byte(`{}`),
	})
	if err == nil {
		t.Fatal("Execute() error = nil, want wrapped publisher error")
	}
	if !errors.Is(err, publisher.err) {
		// 用例用 %w 包装，errors.Is 应能穿透
		t.Fatalf("error = %v, want it to wrap %v", err, publisher.err)
	}
}

func TestEnqueueTaskRejectsQueueNotAllowed(t *testing.T) {
	uc := NewEnqueueTask(&stubPublisher{}, task.NewRegistry(), nil)

	_, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:   task.TypeSystemPing,
		ProducerID: "system",
		Queue:      "invalid-queue",
		Data:       []byte(`{"message":"hi"}`),
	})
	if !errors.Is(err, task.ErrQueueNotAllowed) {
		t.Fatalf("error = %v, want ErrQueueNotAllowed", err)
	}
}

func TestEnqueueTaskRejectsInvalidPayload(t *testing.T) {
	uc := NewEnqueueTask(&stubPublisher{}, task.NewRegistry(), nil)

	// data 不是合法 JSON 对象
	_, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:   task.TypeSystemPing,
		ProducerID: "system",
		Data:       []byte(`123`),
	})
	if !errors.Is(err, task.ErrInvalidPayload) {
		t.Fatalf("error = %v, want ErrInvalidPayload", err)
	}
}

func TestEnqueueTaskRejectsNegativeSchedule(t *testing.T) {
	uc := NewEnqueueTask(&stubPublisher{}, task.NewRegistry(), nil)

	_, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:          task.TypeSystemPing,
		ProducerID:        "system",
		Data:              []byte(`{"message":"hi"}`),
		ScheduleInSeconds: -1,
	})
	if err == nil {
		t.Fatal("error = nil, want error for negative schedule_in_seconds")
	}
}

func TestEnqueueTaskRejectsMaxRetryOutOfRange(t *testing.T) {
	uc := NewEnqueueTask(&stubPublisher{}, task.NewRegistry(), nil)

	negative := -1
	_, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:   task.TypeSystemPing,
		ProducerID: "system",
		Data:       []byte(`{"message":"hi"}`),
		MaxRetry:   &negative,
	})
	if err == nil {
		t.Fatal("error = nil, want error for negative max_retry")
	}

	tooLarge := 101
	_, err = uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:   task.TypeSystemPing,
		ProducerID: "system",
		Data:       []byte(`{"message":"hi"}`),
		MaxRetry:   &tooLarge,
	})
	if err == nil {
		t.Fatal("error = nil, want error for max_retry > 100")
	}
}

func TestEnqueueTaskPassesScheduleAndMaxRetry(t *testing.T) {
	publisher := &stubPublisher{task: port.TaskResult{TaskID: "t1", Queue: "default", TaskType: task.TypeSystemPing, ProducerID: "system"}}
	uc := NewEnqueueTask(publisher, task.NewRegistry(), nil)

	maxRetry := 3
	_, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:          task.TypeSystemPing,
		ProducerID:        "system",
		Data:              []byte(`{"message":"hi"}`),
		ScheduleInSeconds: 60,
		MaxRetry:          &maxRetry,
	})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if publisher.got.ScheduleInSeconds != 60 {
		t.Fatalf("ScheduleInSeconds = %d, want 60", publisher.got.ScheduleInSeconds)
	}
	if publisher.got.MaxRetry == nil || *publisher.got.MaxRetry != 3 {
		t.Fatalf("MaxRetry = %v, want 3", publisher.got.MaxRetry)
	}
}

// fakeIdempotencyStore 模拟幂等存储的命中、失败与并发竞争场景。
type fakeIdempotencyStore struct {
	exists       bool
	getResult    port.TaskResult
	failGet      bool
	failSave     bool
	saveSucceeds bool
	winner       port.TaskResult // SaveIfAbsent 竞争失败后后续 Get 返回的首次结果
	gets         int
	saves        int
	lastScope    string
	lastKey      string
	lastSaved    port.TaskResult
}

func (f *fakeIdempotencyStore) Get(_ context.Context, scope, key string) (port.TaskResult, bool, error) {
	f.gets++
	f.lastScope, f.lastKey = scope, key
	if f.failGet {
		return port.TaskResult{}, false, errors.New("redis get failed")
	}
	if f.exists {
		return f.getResult, true, nil
	}
	return port.TaskResult{}, false, nil
}

func (f *fakeIdempotencyStore) SaveIfAbsent(_ context.Context, scope, key string, result port.TaskResult) (bool, error) {
	f.saves++
	f.lastScope, f.lastKey, f.lastSaved = scope, key, result
	if f.failSave {
		return false, errors.New("redis set failed")
	}
	if !f.saveSucceeds {
		// 模拟并发竞争：对方已先写入，后续 Get 应命中 winner。
		f.exists = true
		f.getResult = f.winner
		return false, nil
	}
	return true, nil
}

func TestEnqueueTaskReturnsCachedResultOnDuplicate(t *testing.T) {
	store := &fakeIdempotencyStore{
		exists: true,
		getResult: port.TaskResult{
			TaskID:     "cached-id",
			Queue:      "default",
			TaskType:   task.TypeSystemPing,
			ProducerID: "system",
		},
	}
	publisher := &stubPublisher{}
	uc := NewEnqueueTask(publisher, task.NewRegistry(), store)

	out, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:       task.TypeSystemPing,
		ProducerID:     "system",
		IdempotencyKey: "key-1",
		Data:           []byte(`{"message":"hi"}`),
	})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if out.TaskID != "cached-id" {
		t.Fatalf("TaskID = %q, want cached-id", out.TaskID)
	}
	if publisher.calls != 0 {
		t.Fatalf("publisher calls = %d, want 0 for idempotent hit", publisher.calls)
	}
	if store.lastScope != "system:system:ping" {
		t.Fatalf("scope = %q, want system:system:ping", store.lastScope)
	}
}

func TestEnqueueTaskStoresResultAfterEnqueue(t *testing.T) {
	store := &fakeIdempotencyStore{saveSucceeds: true}
	publisher := &stubPublisher{task: port.TaskResult{TaskID: "t1", Queue: "default", TaskType: task.TypeSystemPing, ProducerID: "system"}}
	uc := NewEnqueueTask(publisher, task.NewRegistry(), store)

	out, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:       task.TypeSystemPing,
		ProducerID:     "system",
		IdempotencyKey: "key-2",
		Data:           []byte(`{"message":"hi"}`),
	})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if out.TaskID != "t1" {
		t.Fatalf("TaskID = %q, want t1", out.TaskID)
	}
	if store.saves != 1 {
		t.Fatalf("saves = %d, want 1", store.saves)
	}
	if store.lastSaved.TaskID != "t1" || store.lastKey != "key-2" {
		t.Fatalf("saved = %+v key=%q, want task t1 key-2", store.lastSaved, store.lastKey)
	}
}

func TestEnqueueTaskConcurrentSaveReturnsExisting(t *testing.T) {
	store := &fakeIdempotencyStore{
		winner: port.TaskResult{TaskID: "winner-id", Queue: "default", TaskType: task.TypeSystemPing, ProducerID: "system"},
	}
	publisher := &stubPublisher{task: port.TaskResult{TaskID: "own-id", Queue: "default", TaskType: task.TypeSystemPing, ProducerID: "system"}}
	uc := NewEnqueueTask(publisher, task.NewRegistry(), store)

	out, err := uc.Execute(context.Background(), EnqueueTaskInput{
		TaskType:       task.TypeSystemPing,
		ProducerID:     "system",
		IdempotencyKey: "key-3",
		Data:           []byte(`{"message":"hi"}`),
	})
	if err != nil {
		t.Fatalf("Execute() error = %v", err)
	}
	if out.TaskID != "winner-id" {
		t.Fatalf("TaskID = %q, want winner-id (并发竞争应返回首次结果)", out.TaskID)
	}
	if publisher.calls != 1 {
		t.Fatalf("publisher calls = %d, want 1", publisher.calls)
	}
}

func TestEnqueueTaskIdempotencyStoreErrorReturnsServiceUnavailable(t *testing.T) {
	t.Run("Get 失败不投递", func(t *testing.T) {
		store := &fakeIdempotencyStore{failGet: true}
		publisher := &stubPublisher{}
		uc := NewEnqueueTask(publisher, task.NewRegistry(), store)

		_, err := uc.Execute(context.Background(), EnqueueTaskInput{
			TaskType:       task.TypeSystemPing,
			ProducerID:     "system",
			IdempotencyKey: "key-4",
			Data:           []byte(`{"message":"hi"}`),
		})
		if !IsServiceUnavailable(err) {
			t.Fatalf("error = %v, want ErrServiceUnavailable", err)
		}
		if publisher.calls != 0 {
			t.Fatalf("publisher calls = %d, want 0 when idempotency get fails", publisher.calls)
		}
	})

	t.Run("Save 失败返回 503", func(t *testing.T) {
		store := &fakeIdempotencyStore{failSave: true}
		publisher := &stubPublisher{task: port.TaskResult{TaskID: "t1", Queue: "default", TaskType: task.TypeSystemPing, ProducerID: "system"}}
		uc := NewEnqueueTask(publisher, task.NewRegistry(), store)

		_, err := uc.Execute(context.Background(), EnqueueTaskInput{
			TaskType:       task.TypeSystemPing,
			ProducerID:     "system",
			IdempotencyKey: "key-5",
			Data:           []byte(`{"message":"hi"}`),
		})
		if !IsServiceUnavailable(err) {
			t.Fatalf("error = %v, want ErrServiceUnavailable", err)
		}
	})
}
