# 仅在固定版本的 Asynqmon scratch 镜像中追加零依赖 TCP 探针，不替换上游应用。
ARG ASYNQMON_BASE_IMAGE=hibiken/asynqmon:0.7.2

FROM golang:1.27.3-alpine AS probe
WORKDIR /src
COPY healthcheck.go ./
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/healthcheck healthcheck.go

FROM ${ASYNQMON_BASE_IMAGE}
COPY --from=probe /out/healthcheck /healthcheck
