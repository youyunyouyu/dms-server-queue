# Docker 部署说明

本目录预留给环境相关的 Compose override 与生产部署文档；基础 Compose 文件位于仓库根目录的 `docker-compose.yml`。

## 拓扑

```text
gateway 容器 ──┐
worker  容器 ──┼──> 现有 Redis（默认 db 5，非本项目启动）
asynqmon 容器 ─┘
```

- gateway 与 worker 共用同一个镜像 `${DMS_QUEUE_IMAGE}:${DMS_QUEUE_IMAGE_TAG}`，仅 `command` 不同。
- Asynqmon 以固定 `hibiken/asynqmon:0.7.2` 为基础镜像，追加一个零依赖 TCP 探针后构建为 `dms-queue-asynqmon:${DMS_QUEUE_IMAGE_TAG}`；不做 `--read-only`，以便后续重试/删除 dead 任务。
- Compose 不启动第二套 Redis。

## 前置条件

1. 现有 Redis 可从 Docker 网络访问；5 号 DB 未被其他业务占用（由运维确认）。
2. `configs/config.yaml` 已由 `configs/config.example.yaml` 复制并填入真实值，且不入库。
3. `.env` 已由 `.env.example` 复制，`DMS_QUEUE_REDIS_*` 与 YAML 中的 Redis 参数一致。
4. 部署提交已知，`DMS_QUEUE_IMAGE_TAG` 必须为该 commit SHA。

## 部署

```bash
export DMS_QUEUE_IMAGE_TAG=$(git rev-parse HEAD)
docker compose build
docker compose up -d
docker compose ps
```

PowerShell：

```powershell
$env:DMS_QUEUE_IMAGE_TAG = (git rev-parse HEAD)
docker compose up -d --build
docker compose ps
```

未设置或设置为空时，Compose 会因 `${DMS_QUEUE_IMAGE_TAG:?...}` 直接报错退出，不会回退到 `latest`/`local`。`make compose-up` 会自动使用当前 HEAD。

## 端口与网络

| 服务 | 宿主机端口 | 说明 |
|---|---|---|
| `queue-gateway` | 无 | 只在容器内监听 `gateway.listen_addr`（默认 `127.0.0.1:8080`），投递 API 尚未开放。 |
| `queue-worker` | 无 | 无入站端口。 |
| `asynqmon` | `127.0.0.1:8091` | 仅绑定宿主机回环，不暴露公网；远程访问走 SSH 隧道。 |

- 容器通过 `host.docker.internal:host-gateway` 访问宿主机上的 Redis。
- 不新增公网端口，也不发布 Redis 的 6379。
- Redis 只绑定 `127.0.0.1` 时容器无法连接，需要运维谨慎调整 bind/防火墙，或明确改用 host 网络。

## 挂载

- `configs/config.yaml` 以只读方式挂载到 gateway 与 worker 的 `/app/configs/config.yaml`。
- 镜像构建上下文通过 `.dockerignore` 排除该文件，Redis 凭据不会进入镜像或构建层。
- `.env` 仅由 Compose 读取，不参与构建。

## 健康检查语义

| 服务 | 检查方式 | 说明 |
|---|---|---|
| gateway | 容器内请求 `http://127.0.0.1:8080/healthz` | `/healthz` 只看进程存活；`/readyz` 用 1s 超时 PING Redis。若修改 `gateway.listen_addr` 端口，必须同步改 Compose 探针。 |
| worker | `pidof dms-server-queue` | 无 HTTP 端口，使用进程级探针；运行镜像安装 `procps`。`init: true` 下 tini 为 PID 1，应用为子进程。 |
| asynqmon | `/healthcheck` | 0.7.2 镜像为 `FROM scratch`，无 shell/curl，且 `--help` 退出码为 2；因此在基础镜像上追加静态 TCP 探针，确认 Web UI 端口可连接。该探针不校验 Redis，真实数据可用性需人工访问 `127.0.0.1:8091` 确认。 |

Redis 不可达时：gateway `/healthz` 仍为 200、`/readyz` 为 503；worker 进程仍存活，因此进程级探针仍为 healthy，但实际无法消费任务。

## 验收

```bash
docker compose ps                                  # 三容器 healthy
docker compose exec queue-gateway id -u            # 非 0
docker compose exec queue-worker id -u             # 非 0
docker compose run --rm queue-worker enqueue-ping  # 日志含 task_id/task_type/queue/correlation_id
```

检查新 key 只落在 db 5（Redis Cluster 通常只支持 db 0，需先确认为 standalone）：

```bash
redis-cli -h <host> -p 6379 -n 5 --scan --pattern 'asynq:*' | head
redis-cli -h <host> -p 6379 -n <other-db> --scan --pattern "*<task_id>*"
```

## 回滚

1. 选择上一个可用的 commit SHA：

   ```bash
   export DMS_QUEUE_IMAGE_TAG=<previous-commit-sha>
   docker compose up -d --no-build
   ```

2. 恢复与上一版本匹配的 `configs/config.yaml`；镜像回滚不会回滚挂载的配置文件。
3. 若版本变更触及任务协议，先排空或迁移队列中的旧任务再回滚，避免旧 Worker 消费无法识别的新信封。
4. Redis 中的数据不随镜像回滚；Asynqmon 中残留的 dead 任务需要人工评估。

## 已知限制

- 已在具备 Docker daemon 的环境实测构建、三容器启动、`id -u`、`/healthz`、`/readyz` 与 ping 往返；真实 Redis 地址、ACL/TLS 与 db 5 归属仍需运维确认。
- Asynqmon 健康检查只覆盖 Web UI 端口，不反映 Redis 连接状态。
- `pidof dms-server-queue` 依赖镜像内的 `procps`；二进制名 16 个字符，如目标发行版截断进程名导致探针失败，需改为 `pgrep -f`。
- Asynqmon 与应用配置不同源，Redis 参数需部署时人工核对，存在漂移风险（见 `docs/adr/0001-config-source-yaml.md`）。
- `hibiken/asynqmon:0.7.2` 不支持 `--redis-username`，只有 addr/db/password 生效；若现有 Redis 强制 ACL username，Asynqmon 将无法连接，需要改用 `--redis-url` 或评估升级镜像。
