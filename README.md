# dms-server-queue

Company-wide asynchronous task platform starter built with Go 1.27, Redis and Asynq.

## Stack

- Go 1.27.3
- Asynq v0.26.0
- Redis (reuse existing instance)
- Asynqmon 0.7.2 (internal dashboard, retry/delete enabled)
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

Start the health-only gateway (optional):

```bash
go run ./cmd/dms-queue gateway
curl http://127.0.0.1:8080/healthz   # always 200 while the process is alive
curl http://127.0.0.1:8080/readyz    # 200 only when Redis PING succeeds
```

In another terminal enqueue a test task:

```powershell
./scripts/enqueue-ping.ps1
```

The worker should log `task completed` with `task_id`, `task_type`, `queue`,
`producer_id`, `correlation_id` and `elapsed_ms`.

## Docker Compose deployment

`gateway` and `worker` share one image and differ only by command. Redis is
external and is never started by this Compose file.

1. Copy and edit the application config. It is mounted read-only into both
   application containers and is never baked into the image:

   ```bash
   cp configs/config.example.yaml configs/config.yaml
   ```

2. Copy and edit deployment variables. `DMS_QUEUE_IMAGE_TAG` is mandatory:

   ```bash
   cp .env.example .env
   # Set the same Redis address/password/db=5 for Asynqmon here,
   # then match them manually with configs/config.yaml.
   ```

3. Build and start with the current commit SHA as the image tag:

   ```bash
   export DMS_QUEUE_IMAGE_TAG=$(git rev-parse HEAD)
   docker compose up -d --build
   ```

   PowerShell:

   ```powershell
   $env:DMS_QUEUE_IMAGE_TAG = (git rev-parse HEAD)
   docker compose up -d --build
   ```

   If `DMS_QUEUE_IMAGE_TAG` is missing or empty, Compose refuses to start instead
   of falling back to `latest` or `local`.

4. Verify:

   ```bash
   docker compose ps
   docker compose exec queue-gateway id -u   # non-zero
   docker compose exec queue-worker id -u    # non-zero
   docker compose run --rm queue-worker enqueue-ping
   ```

All three containers should report `healthy`. Asynqmon is reachable only on
host loopback `127.0.0.1:8091`; use an SSH tunnel for remote access:

```bash
ssh -L 8091:127.0.0.1:8091 user@YOUR_ECS_HOST
```

Open `http://127.0.0.1:8091`.

## Ports, network and mounts

| Service | Host port | Notes |
|---|---|---|
| `queue-gateway` | none | Health endpoints are container-local only; the delivery API is a later stage. |
| `queue-worker` | none | No inbound network required. |
| `asynqmon` | `127.0.0.1:8091` | Bound to loopback; no public exposure. |

- `configs/config.yaml` is bind-mounted read-only at `/app/configs/config.yaml`
  in gateway and worker. The path is relative to the process working directory
  `/app`, matching `config.DefaultPath`.
- Containers reach the Docker host through `host.docker.internal:host-gateway`.
- Redis must listen on an address reachable from the Docker bridge. If it only
  binds to `127.0.0.1`, the containers cannot connect; adjust Redis bind/firewall
  narrowly or intentionally choose host networking. Do not expose port 6379
  publicly.

## Health checks

- **gateway**: `GET /healthz` always returns 200 while the process is alive.
  `GET /readyz` performs a Redis `PING` with a 1s timeout and returns 200 or 503.
  The Compose probe calls `/healthz` on the default `127.0.0.1:8080`; if
  `gateway.listen_addr` is changed, update the probe in `docker-compose.yml`.
- **worker**: there is no HTTP port, so Compose uses the process-level probe
  `pidof dms-server-queue`. The runtime image includes `procps`.
- **asynqmon**: the pinned upstream image is `FROM scratch` and has no shell or
  curl, and its `--help` exits non-zero. Compose builds a thin image on top of
  `hibiken/asynqmon:0.7.2` with a static TCP probe that checks the Web UI port.
  The probe does not verify Redis; confirm data availability by opening
  `http://127.0.0.1:8091`.

## Redis connectivity

Redis DB 5 is an example. Confirm it is unused and that Redis is standalone:
Redis Cluster generally supports DB 0 only. A logical DB does not isolate memory,
CPU, persistence or eviction policy. Check existing Redis persistence and
`maxmemory-policy` before production use.

Check:
```bash
ss -lntp | grep 6379
```

## Configuration

The gateway and worker read `configs/config.yaml` (path relative to the working
directory). The file is git-ignored; `configs/config.example.yaml` is the
committed template. Unknown fields and invalid values fail fast at startup.
This YAML-only decision is recorded in `docs/adr/0001-config-source-yaml.md`
(amends AD-8).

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
gateway:
  listen_addr: 127.0.0.1:8080  # container-local listener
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
the configuration file. Asynqmon cannot read this file; its CLI flags are
supplied through the `DMS_QUEUE_REDIS_*` variables in `.env` (see
`.env.example`) and must be checked manually against the YAML.

## Rollback

Compose references an immutable SHA tag, so roll back by selecting the previous
SHA instead of rebuilding from a moving tag:

```bash
export DMS_QUEUE_IMAGE_TAG=<previous-commit-sha>
docker compose up -d --no-build
```

Redis data is not versioned with the application. If a release changes the task
protocol, drain or migrate queued tasks before rolling back; see
`docs/architecture.md` §5. Configuration changes are also not reverted by the
image rollback, so restore the matching `configs/config.yaml` separately.

## Security

- Keep `configs/config.yaml` and `.env` out of Git and out of the build context.
- Restrict Redis network access and use ACL/password authentication.
- Asynqmon is loopback-bound. The `--read-only` flag was removed so dead tasks
  can be retried or deleted (story 1.3); dashboard authentication will be
  delivered in story 1.3, so restrict access by network until then.
- `hibiken/asynqmon:0.7.2` supports only `--redis-addr`, `--redis-password` and
  `--redis-db`; Redis ACL username setups need `--redis-url` or a newer image.
- Keep Asynqmon behind SSH/VPN or an authenticated reverse proxy.
- Pin Asynqmon to `0.7.2`; do not use `latest`.

## Scope

This starter includes the worker, the health-only gateway and the `enqueue-ping`
CLI command. Delivery API authentication/rate limiting, business task handlers,
durable idempotency, metrics and automated deployment are future stages.
