worker:
	go run ./cmd/dms-queue worker

enqueue-ping:
	go run ./cmd/dms-queue enqueue-ping

# 生成 Asynqmon 反代的 bcrypt htpasswd，写入 deployments/docker/nginx/htpasswd（不入库）。
# 轮换凭据时用 FORCE=1 覆盖已有文件。
monitor-auth:
	@powershell -NoProfile -ExecutionPolicy Bypass -File scripts/gen-monitor-auth.ps1 $(if $(filter 1,$(FORCE)),-Force)

# 用当前 commit SHA 作为镜像 tag，再构建并启动四容器（含反代）。
compose-up:
	@DMS_QUEUE_IMAGE_TAG=$$(git rev-parse HEAD) docker compose up -d --build
