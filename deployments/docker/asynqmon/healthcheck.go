package main

import (
	"fmt"
	"net"
	"os"
	"time"
)

// 探针只确认 Asynqmon 的 Web UI 端口可连接，不校验 Redis 连通性。
// 上游 0.7.2 镜像基于 scratch，缺少 shell/curl，也没有可零退出的内置参数，
// 因此以独立的静态探针作为容器 healthcheck。
func main() {
	addr := os.Getenv("ASYNQMON_HEALTH_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}

	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		fmt.Fprintf(os.Stderr, "asynqmon health check failed: %v\n", err)
		os.Exit(1)
	}
	if err := conn.Close(); err != nil {
		fmt.Fprintf(os.Stderr, "close asynqmon health connection: %v\n", err)
		os.Exit(1)
	}
}
