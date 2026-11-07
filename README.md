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

Copy the config template and fill in the Redis connection:

```bash
cp configs/config.example.yaml configs/config.yaml
```

Start a worker:

```bash
go run ./cmd/dms-queue worker
```

In another terminal enqueue a test task:

```powershell
./scripts/enqueue-ping.ps1
```

The worker should log `task completed` with `task_id`, `task_type`, `queue`,
`producer_id`, `correlation_id` and `elapsed_ms`.

## ECS deployment

```bash
cp configs/config.example.yaml configs/config.yaml
# Edit configs/config.yaml; never commit it.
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

## Configuration

The worker reads `configs/config.yaml` (path relative to the working directory).
The file is git-ignored; `configs/config.example.yaml` is the committed template.
Unknown fields and invalid values fail fast at startup.

```yaml
app:
  name: dms-server-queue
  environment: development
  log_level: info          # debug/info/warn/error
redis:
  addr: redis.example.internal:6379
  username: ""
  password: change-me
  db: 5                    # standalone Redis supports 0-15
worker:
  concurrency: 10
  shutdown_timeout: 30s
  default_queue: default   # must exist in queues
queues:
  critical: 6
  default: 3
  low: 1
```

Shutdown waits up to `worker.shutdown_timeout` for in-flight tasks. The
`system:ping` retry limit and timeout live in the `domain/task` registry, not in
the configuration file.

Docker Compose bind-mounts `configs/config.yaml` into the worker container, so
credentials are never baked into the image. Asynqmon is a third-party dashboard
that cannot read this file; its CLI flags are still supplied through the
`DMS_QUEUE_REDIS_*` variables in `.env` (see `.env.example`).

## Security

- Keep `configs/config.yaml` and `.env` out of Git.
- Restrict Redis network access and use ACL/password authentication.
- Asynqmon is loopback-bound and read-only in this starter.
- Keep Asynqmon behind SSH/VPN or an authenticated reverse proxy.
- Pin Asynqmon to a tested image tag/digest before production.

## Scope

This is the foundation/smoke-test starter. It includes a worker and the `enqueue-ping` CLI command. HTTP Gateway, business handlers, durable idempotency, metrics endpoint and automated deployment are future stages.
