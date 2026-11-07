# dms-server-queue

Company-wide asynchronous task platform starter built with Go 1.27, Redis and Asynq.

## Stack

- Go 1.27.4
- Asynq v0.26.0
- Redis (reuse existing instance)
- Asynqmon (read-only dashboard)
- Docker Compose

## Before first use

Replace `dms-server-queue` with your actual GitLab namespace in `go.mod` and all Go imports. Then run:

```bash
go mod tidy
```

## Local smoke test

Copy `.env.example` to `.env` and configure the Redis connection. Start a worker:

```bash
go run ./cmd/dms-server-queue worker
```

In another terminal enqueue a test task:

```bash
go run ./cmd/dms-server-queue enqueue
```

The worker should log `ping task consumed`.

## ECS deployment

```bash
cp .env.example .env
# Edit .env; never commit it.
docker compose config
docker compose up -d --build
docker compose logs -f queue-worker
```

Asynqmon listens on host loopback `127.0.0.1:8091`. Use SSH tunnel for remote access:

```bash
ssh -L 8091:127.0.0.1:8091 user@YOUR_ECS_HOST
```

Open `http://127.0.0.1:8091`.

## Existing Redis connectivity

Compose maps `host.docker.internal` to the Docker host gateway. Redis must listen on an address reachable from the Docker bridge. If it only binds to `127.0.0.1`, the container cannot connect; adjust Redis bind/firewall narrowly or intentionally choose host networking. Do not expose port 6379 publicly.

Check:
```bash
ss -lntp | grep 6379
```

Redis DB 5 is an example. Confirm it is unused and that Redis is standalone: Redis Cluster generally supports DB 0 only. A logical DB does not isolate memory, CPU, persistence or eviction policy. Check existing Redis persistence and `maxmemory-policy` before production use.

## Environment variables

| Variable | Default | Meaning |
|---|---|---|
| REDIS_ADDR | host.docker.internal:6379 | Redis address |
| REDIS_USERNAME | empty | Redis ACL username |
| REDIS_PASSWORD | empty | Redis password |
| REDIS_DB | 5 | Redis logical DB |
| WORKER_CONCURRENCY | 10 | Worker concurrency |
| DEFAULT_QUEUE | default | Smoke-test queue |
| PING_MAX_RETRY | 5 | Smoke-test retry limit |
| LOG_LEVEL | info | debug/info/warn/error |

`configs/config.example.yaml` is a reference only; this starter currently reads environment variables.

## Security

- Keep `.env` out of Git.
- Restrict Redis network access and use ACL/password authentication.
- Asynqmon is loopback-bound and read-only in this starter.
- Keep Asynqmon behind SSH/VPN or an authenticated reverse proxy.
- Pin Asynqmon to a tested image tag/digest before production.

## Scope

This is the foundation/smoke-test starter. It includes a worker and CLI enqueue command. HTTP Gateway, business handlers, durable idempotency, metrics endpoint and automated deployment are future stages.
