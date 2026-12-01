worker:
	go run ./cmd/dms-queue worker

consumer:
	go run ./cmd/dms-queue consumer

gateway:
	go run ./cmd/dms-queue gateway

enqueue-ping:
	go run ./cmd/dms-queue enqueue-ping

build:
	go build -o queue.exe ./cmd/dms-queue

# 生成 Asynqmon 反代的 bcrypt htpasswd，写入 deployments/docker/nginx/htpasswd（不入库）。
# 轮换凭据时用 FORCE=1 覆盖已有文件。
monitor-auth:
	@powershell -NoProfile -ExecutionPolicy Bypass -File scripts/gen-monitor-auth.ps1 $(if $(filter 1,$(FORCE)),-Force)

# 用当前 commit SHA 作为镜像 tag，再构建并启动四容器（含反代）。
compose-up:
	@DMS_QUEUE_IMAGE_TAG=$$(git rev-parse HEAD) docker compose up -d --build

# 端到端验收套件（故事 1.9）：四容器健康、ping 往返、日志字段、健康探针、优雅关闭与依赖方向。
# 认证检查需先传入监控账号：DMS_QUEUE_MONITOR_USER=<u> DMS_QUEUE_MONITOR_PASSWORD=<p> make verify-baseline
verify-baseline:
	@bash scripts/verify-baseline

# Gateway 端到端验收套件（故事 2.9）：状态码矩阵、幂等与 TTL、限流、投递延迟与日志脱敏。
# 需先传入 Producer API Key：DMS_QUEUE_GATEWAY_API_KEY=<key> make verify-gateway
verify-gateway:
	@bash scripts/verify-gateway
