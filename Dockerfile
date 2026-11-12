FROM golang:1.27.3-alpine AS builder
WORKDIR /src
RUN apk add --no-cache ca-certificates git
COPY go.mod go.sum ./
RUN go env -w "GOPROXY=https://goproxy.cn|https://proxy.golang.org|direct"
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/dms-server-queue ./cmd/dms-queue

FROM alpine:3.22
# VERSION 由部署命令传入 commit SHA，写入 OCI 标签以便从镜像追溯到具体提交。
ARG VERSION=unknown
LABEL org.opencontainers.image.title="dms-server-queue" \
    org.opencontainers.image.version="${VERSION}" \
    org.opencontainers.image.revision="${VERSION}"

# procps 提供 pidof，供 worker 容器做进程级健康检查；应用仍以非 root 用户运行。
RUN apk add --no-cache ca-certificates tzdata procps \
    && addgroup -S app \
    && adduser -S app -G app

WORKDIR /app
COPY --from=builder /out/dms-server-queue /usr/local/bin/dms-server-queue
USER app
ENTRYPOINT ["dms-server-queue"]
