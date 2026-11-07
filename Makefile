worker:
	go run ./cmd/dms-queue worker

enqueue-ping:
	go run ./cmd/dms-queue enqueue-ping

# 用当前 commit SHA 作为镜像 tag，再构建并启动三容器。
compose-up:
	@DMS_QUEUE_IMAGE_TAG=$$(git rev-parse HEAD) docker compose up -d --build
