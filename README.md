# dms-server-queue

Company-wide asynchronous task platform starter built with Go 1.27, Redis and Asynq.

## Stack

- Go 1.27.3
- Asynq v0.26.0
- Redis (reuse existing instance)
- Asynqmon 0.7.2 (internal dashboard, retry/delete enabled)
- Nginx (`nginxinc/nginx-unprivileged:1.27.3-alpine`) as the authenticated Asynqmon reverse proxy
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

Start the gateway (health probes + delivery API):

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

## Delivery API smoke test

The gateway exposes `POST /v1/tasks`. API keys are stored only as SHA-256 hashes,
so first generate a hash for a local key and put it in
`gateway.auth.producers[].key_sha256`:

```bash
printf 'local-demo-key' | sha256sum
```

Start the gateway, then post a task (`data` carries the task-specific payload):

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/tasks \
  -H 'Authorization: Bearer local-demo-key' \
  -H 'X-Producer-Id: php-dms-server' \
  -H 'Content-Type: application/json' \
  -d '{"task_type":"system:ping","data":{"message":"hello"},"correlation_id":"demo-1","idempotency_key":"demo-1"}'
```

A successful call returns `202` with `task_id`, `queue`, `task_type` and
`producer_id`. Repeating the same `idempotency_key` within
`gateway.idempotency.ttl` returns the same `task_id` and does not enqueue again.
Errors use a unified `{code, message, request_id}` body. See
[`docs/api-contract.md`](docs/api-contract.md) for the full header, payload,
status-code, rate-limit, idempotency and compatibility rules.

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

3. Generate the dashboard Basic Auth credentials. This writes
   `deployments/docker/nginx/htpasswd` by default, or the path in
   `DMS_QUEUE_MONITOR_AUTH_FILE` (relative paths are resolved from the repository
   root). Output is bcrypt, ASCII, LF, no BOM; the file is git-ignored (custom
   paths must be ignored separately) and must never be committed. The PowerShell
   script requires a printable ASCII password because it stages the password as
   ASCII on Windows; non-ASCII characters would be replaced and break the hash:

   ```powershell
   ./scripts/gen-monitor-auth.ps1
   # or:
   make monitor-auth
   ```

   Credential failures have two paths: (a) Compose/container creation fails on
   the bind mount, with no container and no container logs; or (b) the container
   is created but `asynqmon-proxy` exits with code 1 because the mounted path is
   missing, a directory, empty, or unreadable by uid 101. In case (b),
   `docker compose up -d --wait` returns non-zero; plain `up -d` may return 0,
   so check `docker compose ps -a` and `docker compose logs asynqmon-proxy`.
   Never start the dashboard without authentication.

4. Build and start with the current commit SHA as the image tag:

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

5. Verify:

   ```bash
   docker compose ps                                  # four containers healthy
   docker compose exec queue-gateway id -u            # non-zero
   docker compose exec queue-worker id -u             # non-zero
   docker compose exec asynqmon-proxy id -u           # non-zero (uid 101)
   docker port dms-server-queue-asynqmon              # no output: no host port
   docker compose run --rm queue-worker enqueue-ping
   curl -s -o /dev/null -w "%{http_code}\n" http://127.0.0.1:8091/            # 401
   curl -s -o /dev/null -w "%{http_code}\n" -u <user>:<pass> http://127.0.0.1:8091/  # 200
   ```

6. Baseline acceptance (staging): the one-shot suite re-checks container
   health, non-root users, image tag traceability, the ping round trip, log
   fields, health probes, dashboard auth and graceful shutdown, printing
   `[PASS]/[FAIL]/[SKIP]` evidence (exit non-zero on any failure):

   ```bash
   DMS_QUEUE_MONITOR_USER=<user> DMS_QUEUE_MONITOR_PASSWORD=<pass> bash scripts/verify-baseline
   ```

7. Gateway acceptance (staging): the one-shot suite covers the delivery contract —
   status-code matrix (202/400/401/403/413/429/503), idempotent replay and TTL
   expiry, delivery latency and log redaction. The Producer API key is read from
   an environment variable only, the shared Redis is checked read-only, and the
   temporary one-off gateway containers used for the 503 and short-TTL cases are
   removed afterwards (the main stack keeps running for manual review):

   ```bash
   DMS_QUEUE_GATEWAY_API_KEY=<key> DMS_QUEUE_GATEWAY_PRODUCER_ID=<producer> bash scripts/verify-gateway
   ```

All four containers should report `healthy`. Asynqmon no longer publishes a
host port; the authenticated proxy is the only entry point. With the default
`DMS_QUEUE_MONITOR_BIND=127.0.0.1:8091` it is loopback-only, so remote access
still uses an SSH tunnel:

```bash
ssh -L 8091:127.0.0.1:8091 user@YOUR_ECS_HOST
```

Open `http://127.0.0.1:8091` and enter the Basic Auth credentials. For
internal/VPN access, set `DMS_QUEUE_MONITOR_BIND` to a private `IP:PORT`
(e.g. `10.0.0.5:8091`) and restrict the source range at the firewall. A bare
port such as `8091` binds `0.0.0.0:8091` (all interfaces); Compose cannot
detect or prevent that form, so always specify `IP:PORT` explicitly.

## Ports, network and mounts

| Service | Host port | Notes |
|---|---|---|
| `queue-gateway` | `${DMS_QUEUE_GATEWAY_BIND:-127.0.0.1:8090}` | Container listens on `gateway.listen_addr` (`0.0.0.0:8080`); published to loopback by default so host processes can call `http://127.0.0.1:8090/v1/tasks`. Containers on the Compose network may still use `http://queue-gateway:8080`. |
| `queue-worker` | none | No inbound network required. |
| `asynqmon` | none | Only `expose: 8080` on the Compose network; reachable exclusively through the proxy. |
| `asynqmon-proxy` | `${DMS_QUEUE_MONITOR_BIND:-127.0.0.1:8091}` | Sole dashboard entry point. Defaults to loopback; set a private/VPN address to allow internal access. Basic Auth is required on every path. |

- `deployments/docker/nginx/default.conf` and the generated `htpasswd` are
  mounted read-only into `asynqmon-proxy` (`/etc/nginx/conf.d/default.conf` and
  `/etc/nginx/htpasswd`). The credentials file is generated on the host (honoring
  `DMS_QUEUE_MONITOR_AUTH_FILE`), git-ignored, and never enters the image or
  build context. It must be readable by container uid 101: use mode `0644`,
  not `0600`.
- The proxy resolves `asynqmon:8080` at request time through Docker's embedded
  DNS (`resolver 127.0.0.11 valid=10s`) with a variable `proxy_pass`, so an
  Asynqmon container recreation with a new IP recovers within about 10s. If 502
  persists, verify the `asynqmon` container is running, then
  `docker compose restart asynqmon-proxy` to clear the DNS cache.
- `configs/config.yaml` is bind-mounted read-only at `/app/configs/config.yaml`
  in gateway and worker. The path is relative to the process working directory
  `/app`, matching `config.DefaultPath`.
- Containers reach the Docker host through `host.docker.internal:host-gateway`.
- Redis must listen on an address reachable from the Docker bridge. If it only
  binds to `127.0.0.1`, the containers cannot connect; adjust Redis bind/firewall
  narrowly or intentionally choose host networking. Do not expose port 6379
  publicly.
- No public port is added. `DMS_QUEUE_MONITOR_BIND` must be `IP:PORT`; a bare
  port such as `8091` is interpreted as `0.0.0.0:8091` and is not rejected by
  Compose.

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
  The probe does not verify Redis; confirm data availability by opening the
  authenticated dashboard.
- **asynqmon-proxy**: busybox `nc -z 127.0.0.1 8080` checks the proxy listener
  only. When `asynqmon` is not ready, requests return 502 and the cause is
  recorded in the nginx error log; the proxy container can still be healthy.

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
  listen_addr: 0.0.0.0:8080    # required for Compose port publishing
  max_payload_bytes: 1048576   # request body limit; 413 above it
  rate_limit:
    rps: 100                   # per-producer token refill rate
    burst: 100                 # per-producer bucket size (defaults to rps)
  idempotency:
    ttl: 5m                    # duplicate-delivery window
  auth:
    producers:
      - id: php-dms-server
        key_sha256: <64-hex sha256 of the API key>
        active: true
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

The proxy config and `htpasswd` are host-side files, not part of the immutable
image. Rolling back to a release without the proxy re-exposes Asynqmon only on
loopback; remove `asynqmon-proxy` from the Compose file or restore the previous
file together with the matching `DMS_QUEUE_MONITOR_BIND`. The credentials file
can stay on the host and is never versioned.

## Security

- Keep `configs/config.yaml`, `.env` and `deployments/docker/nginx/htpasswd` out
  of Git and out of the build context.
- Restrict Redis network access and use ACL/password authentication.
- Asynqmon publishes no host port. The only entry point is `asynqmon-proxy`,
  which requires Basic Auth on every path. The default bind is loopback; for
  internal/VPN access set `DMS_QUEUE_MONITOR_BIND` to a private `IP:PORT` and
  restrict the source range at the firewall.
- Basic Auth is transported over plain HTTP in the current scope. Keep the
  dashboard on loopback/VPN, or terminate TLS at an upstream gateway; do not
  expose it directly to the public internet.
- Rotate credentials by running `./scripts/gen-monitor-auth.ps1 -Force` again
  and recreating `asynqmon-proxy`
  (`docker compose up -d --force-recreate asynqmon-proxy`). Never commit the
  generated `htpasswd` file.
- Retry/delete are enabled and change queue state. Write operations should be
  limited to authorized operators; Basic Auth provides authentication only, not
  per-user audit or authorization roles.
- `hibiken/asynqmon:0.7.2` supports only `--redis-addr`, `--redis-password` and
  `--redis-db`; Redis ACL username setups need `--redis-url` or a newer image.
- Pin both `hibiken/asynqmon:0.7.2` and
  `nginxinc/nginx-unprivileged:1.27.3-alpine`; do not use `latest`.

## Scope

This starter includes the worker, the gateway (`/healthz`, `/readyz` and the
authenticated delivery API `/v1/tasks` with payload validation, per-producer
rate limiting and delivery idempotency), the `enqueue-ping` CLI command and the
Basic Auth protected Asynqmon dashboard. Business task handlers,
execution-level idempotency for new handlers, metrics and automated deployment
are future stages.
