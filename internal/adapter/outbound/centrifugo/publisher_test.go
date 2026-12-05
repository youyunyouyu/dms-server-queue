package centrifugooutbound

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPublisherPublishSuccess(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 检查 URL 路径
		if r.URL.Path != "/api/publish" {
			t.Errorf("unexpected path: %s, want /api/publish", r.URL.Path)
		}
		// 检查 HTTP 方法
		if r.Method != http.MethodPost {
			t.Errorf("unexpected method: %s, want POST", r.Method)
		}
		// 检查 Header
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("Content-Type = %q, want application/json", ct)
		}
		if apiKey := r.Header.Get("X-API-Key"); apiKey != "admin-key" {
			t.Errorf("X-API-Key = %q, want admin-key", apiKey)
		}
		// 检查请求体
		body, _ := io.ReadAll(r.Body)
		if !strings.Contains(string(body), `"channel":"$device:results"`) {
			t.Errorf("request body missing channel: %s", string(body))
		}
		if !strings.Contains(string(body), `"data"`) {
			t.Errorf("request body missing data field: %s", string(body))
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	pub := NewPublisher(server.URL, "admin-key", 5*time.Second)

	ctx := context.Background()
	err := pub.Publish(ctx, "$device:results", []byte(`{"event_id":"evt-123"}`))
	if err != nil {
		t.Fatalf("Publish() error = %v, want nil", err)
	}
}

func TestPublisherPublishHTTPError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
	}))
	defer server.Close()

	pub := NewPublisher(server.URL, "bad-key", 5*time.Second)

	ctx := context.Background()
	err := pub.Publish(ctx, "$device:results", []byte(`{"x":1}`))
	if err == nil {
		t.Fatal("Publish() error = nil, want error for 401")
	}
	if !strings.Contains(err.Error(), "401") {
		t.Fatalf("error should contain status code 401: %v", err)
	}
	if !strings.Contains(err.Error(), "invalid api key") {
		t.Fatalf("error should contain response body preview: %v", err)
	}
}

func TestPublisherPublishServerError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`centrifugo internal error`))
	}))
	defer server.Close()

	pub := NewPublisher(server.URL, "admin-key", 5*time.Second)

	err := pub.Publish(context.Background(), "$device:results", []byte(`{"x":1}`))
	if err == nil {
		t.Fatal("Publish() error = nil, want error for 500")
	}
}

func TestPublisherPublishNetworkError(t *testing.T) {
	// 用一个不存在的地址模拟网络失败
	pub := NewPublisher("http://127.0.0.1:1", "admin-key", 100*time.Millisecond)

	err := pub.Publish(context.Background(), "$device:results", []byte(`{"x":1}`))
	if err == nil {
		t.Fatal("Publish() error = nil, want network error")
	}
}

func TestPublisherPublishContextCanceled(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 等待，让 ctx cancel 先发生
		<-r.Context().Done()
	}))
	defer server.Close()

	pub := NewPublisher(server.URL, "admin-key", 10*time.Second)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // 立即取消

	err := pub.Publish(ctx, "$device:results", []byte(`{"x":1}`))
	if err == nil {
		t.Fatal("Publish() error = nil, want error for canceled context")
	}
}

func TestPublisherTrimsTrailingSlash(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/publish" {
			t.Errorf("unexpected path: %s, want /api/publish", r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	// 末尾带 / 也应该正确拼接
	pub := NewPublisher(server.URL+"/", "admin-key", 5*time.Second)

	err := pub.Publish(context.Background(), "$device:results", []byte(`{}`))
	if err != nil {
		t.Fatalf("Publish() error = %v, want nil", err)
	}
}
