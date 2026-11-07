FROM golang:1.27.4-alpine AS builder
WORKDIR /src
RUN apk add --no-cache ca-certificates git
COPY go.mod ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/dms-server-queue ./cmd/dms-server-queue

FROM alpine:3.22
RUN apk add --no-cache ca-certificates tzdata && addgroup -S app && adduser -S app -G app
WORKDIR /app
COPY --from=builder /out/dms-server-queue /usr/local/bin/dms-server-queue
USER app
ENTRYPOINT ["dms-server-queue"]
