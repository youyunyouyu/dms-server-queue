# dms-server-queue

基于 Go 1.27、Redis 和 Asynq 构建的公司级异步任务平台脚手架。

## 技术栈

- Go 1.27.3
- Asynq v0.26.0
- Redis（复用现有实例）
- Asynqmon 0.7.2（内部管理面板，启用重试/删除）
- Nginx（`nginxinc/nginx-unprivileged:1.27.3-alpine`）作为带认证的 Asynqmon 反向代理
- Docker Compose

## 首次使用前

将 `go.mod` 以及所有 Go import 中的 `dms-server-queue` 替换为你实际的 GitLab 命名空间，然后运行：

```bash
go mod tidy
```

## 本地冒烟测试

复制配置模板并填写 Redis 连接信息：

```bash
cp configs/config.example.yaml configs/config.yaml
```

启动一个 Worker：

```bash
go run ./cmd/dms-queue worker
```

启动 Gateway（健康探针 + 投递 API）：

```bash
go run ./cmd/dms-queue gateway
curl http://127.0.0.1:8080/healthz   # 进程存活时始终返回 200
curl http://127.0.0.1:8080/readyz    # 仅当 Redis PING 成功时返回 200
```

在另一个终端入队一个测试任务：

```powershell
./scripts/enqueue-ping.ps1
```

Worker 应打印 `task completed` 日志，包含 `task_id`、`task_type`、`queue`、
`producer_id`、`correlation_id` 和 `elapsed_ms` 字段。

## 投递 API 冒烟测试

Gateway 暴露 `POST /v1/tasks`。API Key 仅以 SHA-256 哈希形式存储，
因此先为本地 Key 生成一个哈希，并填入
`gateway.auth.producers[].key_sha256`：

```bash
printf 'local-demo-key' | sha256sum
```

启动 Gateway，然后投递一个任务（`data` 承载任务专属的载荷）：

```bash
curl -sS -X POST http://127.0.0.1:8080/v1/tasks \
  -H 'Authorization: Bearer local-demo-key' \
  -H 'X-Producer-Id: php-dms-server' \
  -H 'Content-Type: application/json' \
  -d '{"task_type":"system:ping","data":{"message":"hello"},"correlation_id":"demo-1","idempotency_key":"demo-1"}'
```

调用成功返回 `202`，响应体包含 `task_id`、`queue`、`task_type` 和
`producer_id`。在 `gateway.idempotency.ttl` 时间窗口内重复使用相同的
`idempotency_key` 会返回同一个 `task_id`，且不会再次入队。
错误使用统一的 `{code, message, request_id}` 响应体。完整的请求头、载荷、
状态码、限流、幂等与兼容性规则参见
[`docs/api-contract.md`](docs/api-contract.md)。

## Docker Compose 部署

`gateway` 和 `worker` 共用同一个镜像，仅启动命令不同。Redis 为外部服务，
本 Compose 文件不会启动它。

1. 复制并编辑应用配置。该配置以只读方式挂载到两个应用容器中，不会被
   烘焙进镜像：

   ```bash
   cp configs/config.example.yaml configs/config.yaml
   ```

2. 复制并编辑部署变量。`DMS_QUEUE_IMAGE_TAG` 为必填项：

   ```bash
   cp .env.example .env
   # 在此处为 Asynqmon 设置相同的 Redis 地址/密码/db=5，
   # 然后手动与 configs/config.yaml 保持一致。
   ```

3. 生成面板 Basic Auth 凭据。默认写入
   `deployments/docker/nginx/htpasswd`，或写入 `DMS_QUEUE_MONITOR_AUTH_FILE`
   指定的路径（相对路径从仓库根目录解析）。输出为 bcrypt、ASCII、LF、
   无 BOM；该文件已被 git 忽略（自定义路径需另行忽略），绝不能提交。
   PowerShell 脚本要求密码为可打印 ASCII，因为它在 Windows 上将密码以
   ASCII 暂存；非 ASCII 字符会被替换并破坏哈希：

   ```powershell
   ./scripts/gen-monitor-auth.ps1
   # 或：
   make monitor-auth
   ```

   凭据失败有两种情况：(a) Compose/容器创建在 bind mount 处失败，没有容器
   也没有容器日志；或 (b) 容器已创建，但 `asynqmon-proxy` 以退出码 1 退出，
   因为挂载的路径缺失、是目录、为空，或 uid 101 无法读取。情况 (b) 下，
   `docker compose up -d --wait` 会返回非零；普通 `up -d` 可能返回 0，
   因此请检查 `docker compose ps -a` 和 `docker compose logs asynqmon-proxy`。
   切勿在无认证的情况下启动面板。

4. 以当前 commit SHA 作为镜像标签进行构建和启动：

   ```bash
   export DMS_QUEUE_IMAGE_TAG=$(git rev-parse HEAD)
   docker compose up -d --build
   ```

   PowerShell：

   ```powershell
   $env:DMS_QUEUE_IMAGE_TAG = (git rev-parse HEAD)
   docker compose up -d --build
   ```

   如果 `DMS_QUEUE_IMAGE_TAG` 缺失或为空，Compose 会拒绝启动，而不是
   回退到 `latest` 或 `local`。

5. 验证：

   ```bash
   docker compose ps                                  # 四个容器健康
   docker compose exec queue-gateway id -u            # 非零
   docker compose exec queue-worker id -u             # 非零
   docker compose exec asynqmon-proxy id -u           # 非零（uid 101）
   docker port dms-server-queue-asynqmon              # 无输出：没有主机端口
   docker compose run --rm queue-worker enqueue-ping
   curl -s -o /dev/null -w "%{http_code}\n" http://127.0.0.1:8091/            # 401
   curl -s -o /dev/null -w "%{http_code}\n" -u <user>:<pass> http://127.0.0.1:8091/  # 200
   ```

6. 基线验收（staging）：一次性套件会重新检查容器健康状态、非 root 用户、
   镜像标签可追溯性、ping 往返、日志字段、健康探针、面板认证和优雅关闭，
   打印 `[PASS]/[FAIL]/[SKIP]` 证据（任一失败则退出码非零）：

   ```bash
   DMS_QUEUE_MONITOR_USER=<user> DMS_QUEUE_MONITOR_PASSWORD=<pass> bash scripts/verify-baseline
   ```

7. Gateway 验收（staging）：一次性套件覆盖投递契约——状态码矩阵
   （202/400/401/403/413/429/503）、幂等重放与 TTL 过期、投递延迟和日志脱敏。
   Producer API Key 仅从环境变量读取，共享 Redis 以只读方式检查，用于 503
   和短 TTL 场景的临时一次性 Gateway 容器会在事后移除（主栈保持运行以便人工
   复查）：

   ```bash
   DMS_QUEUE_GATEWAY_API_KEY=<key> DMS_QUEUE_GATEWAY_PRODUCER_ID=<producer> bash scripts/verify-gateway
   ```

四个容器都应报告 `healthy`。Asynqmon 不再发布主机端口；带认证的代理是
唯一入口。使用默认的 `DMS_QUEUE_MONITOR_BIND=127.0.0.1:8091` 时仅监听
回环地址，因此远程访问仍需使用 SSH 隧道：

```bash
ssh -L 8091:127.0.0.1:8091 user@YOUR_ECS_HOST
```

打开 `http://127.0.0.1:8091` 并输入 Basic Auth 凭据。如需内网/VPN 访问，
将 `DMS_QUEUE_MONITOR_BIND` 设置为私网 `IP:PORT`（例如 `10.0.0.5:8091`），
并在防火墙处限制来源范围。裸端口（如 `8091`）会绑定到 `0.0.0.0:8091`
（所有网卡）；Compose 无法检测或阻止这种形式，因此务必显式指定 `IP:PORT`。

## 端口、网络与挂载

| 服务 | 主机端口 | 说明 |
|---|---|---|
| `queue-gateway` | `${DMS_QUEUE_GATEWAY_BIND:-127.0.0.1:8090}` | 容器监听 `gateway.listen_addr`（`0.0.0.0:8080`）；默认发布到回环地址，以便主机进程调用 `http://127.0.0.1:8090/v1/tasks`。Compose 网络上的容器仍可使用 `http://queue-gateway:8080`。 |
| `queue-worker` | 无 | 无需入站网络。 |
| `asynqmon` | 无 | 仅在 Compose 网络上 `expose: 8080`；只能通过代理访问。 |
| `asynqmon-proxy` | `${DMS_QUEUE_MONITOR_BIND:-127.0.0.1:8091}` | 面板唯一入口。默认仅回环；设置私网/VPN 地址以允许内部访问。每条路径都要求 Basic Auth。 |

- `deployments/docker/nginx/default.conf` 与生成的 `htpasswd` 以只读方式挂载
  到 `asynqmon-proxy`（`/etc/nginx/conf.d/default.conf` 和
  `/etc/nginx/htpasswd`）。凭据文件在主机上生成（遵循
  `DMS_QUEUE_MONITOR_AUTH_FILE`），已被 git 忽略，绝不进入镜像或构建上下文。
  容器 uid 101 必须能读取它：使用 `0644` 权限，而不是 `0600`。
- 代理通过 Docker 内置 DNS（`resolver 127.0.0.11 valid=10s`）在请求时解析
  `asynqmon:8080`，并使用变量形式的 `proxy_pass`，因此 Asynqmon 容器以新 IP
  重建后约 10 秒内即可恢复。若 502 持续存在，请确认 `asynqmon` 容器正在运行，
  然后执行 `docker compose restart asynqmon-proxy` 清除 DNS 缓存。
- `configs/config.yaml` 在 gateway 和 worker 中以只读方式 bind 挂载到
  `/app/configs/config.yaml`。该路径相对于进程工作目录 `/app`，与
  `config.DefaultPath` 一致。
- 容器通过 `host.docker.internal:host-gateway` 访问 Docker 宿主机。
- Redis 必须监听 Docker 网桥可达的地址。如果它只绑定到 `127.0.0.1`，
  容器将无法连接；请收窄范围调整 Redis 绑定/防火墙，或有意选择 host 网络。
  切勿将 6379 端口公开到公网。
- 不添加任何公网端口。`DMS_QUEUE_MONITOR_BIND` 必须为 `IP:PORT`；裸端口
  （如 `8091`）会被解释为 `0.0.0.0:8091`，Compose 不会拒绝。

## 健康检查

- **gateway**：`GET /healthz` 在进程存活时始终返回 200。
  `GET /readyz` 以 1 秒超时执行 Redis `PING`，返回 200 或 503。
  Compose 探针在默认的 `127.0.0.1:8080` 上调用 `/healthz`；如果修改了
  `gateway.listen_addr`，请同步更新 `docker-compose.yml` 中的探针。
- **worker**：没有 HTTP 端口，因此 Compose 使用进程级探针
  `pidof dms-server-queue`。运行时镜像包含 `procps`。
- **asynqmon**：固定的上游镜像为 `FROM scratch`，没有 shell 或 curl，
  且其 `--help` 以非零退出。Compose 在 `hibiken/asynqmon:0.7.2` 之上构建了
  一个薄镜像，使用静态 TCP 探针检查 Web UI 端口。该探针不验证 Redis；
  请通过打开带认证的面板确认数据可用性。
- **asynqmon-proxy**：busybox 的 `nc -z 127.0.0.1 8080` 仅检查代理监听器。
  当 `asynqmon` 未就绪时，请求返回 502，原因记录在 nginx 错误日志中；
  代理容器仍可能处于健康状态。

## Redis 连接

Redis DB 5 仅为示例。请确认它未被使用，且 Redis 为单机模式：
Redis Cluster 通常只支持 DB 0。逻辑库不会隔离内存、CPU、持久化或淘汰策略。
生产使用前请检查现有 Redis 持久化和 `maxmemory-policy`。

检查：
```bash
ss -lntp | grep 6379
```

## 配置

gateway 和 worker 读取 `configs/config.yaml`（路径相对于工作目录）。
该文件已被 git 忽略；`configs/config.example.yaml` 是已提交的模板。
未知字段和无效值会在启动时快速失败。仅使用 YAML 的这一决策记录在
`docs/adr/0001-config-source-yaml.md`（修订 AD-8）。

```yaml
app:
  name: dms-server-queue
  environment: development
  log_level: info          # debug/info/warn/error
redis:
  addr: redis.example.internal:6379
  username: ""
  password: change-me
  db: 5                    # 单机 Redis 支持 0-15
gateway:
  listen_addr: 0.0.0.0:8080    # Compose 端口发布所需
  max_payload_bytes: 1048576   # 请求体上限；超过返回 413
  rate_limit:
    rps: 100                   # 每个 producer 的令牌填充速率
    burst: 100                 # 每个 producer 的桶大小（默认为 rps）
  idempotency:
    ttl: 5m                    # 重复投递窗口
  auth:
    producers:
      - id: php-dms-server
        key_sha256: <API key 的 64 位十六进制 sha256>
        active: true
worker:
  concurrency: 10
  shutdown_timeout: 30s
  default_queue: default   # 必须存在于 queues 中
queues:
  critical: 6
  default: 3
  low: 1
```

关闭时最多等待 `worker.shutdown_timeout` 让在途任务完成。`system:ping`
的重试上限和超时定义在 `domain/task` 注册表中，而非配置文件。Asynqmon
无法读取此文件；其 CLI 参数通过 `.env` 中的 `DMS_QUEUE_REDIS_*` 变量提供
（见 `.env.example`），必须手动与 YAML 核对。

## 回滚

Compose 引用不可变的 SHA 标签，因此回滚时选择上一个 SHA 即可，无需从
可变标签重新构建：

```bash
export DMS_QUEUE_IMAGE_TAG=<上一个 commit sha>
docker compose up -d --no-build
```

Redis 数据不随应用版本化。如果某个版本变更了任务协议，请在回滚前
排空或迁移队列中的任务；参见 `docs/architecture.md` §5。配置变更也不会
随镜像回滚而还原，因此需单独恢复匹配的 `configs/config.yaml`。

代理配置和 `htpasswd` 是主机端文件，不属于不可变镜像。回滚到没有代理
的版本时，Asynqmon 仅在回环地址上重新暴露；请从 Compose 文件中移除
`asynqmon-proxy`，或连同匹配的 `DMS_QUEUE_MONITOR_BIND` 一起恢复上一个文件。
凭据文件可保留在主机上，绝不版本化。

## 安全

- 让 `configs/config.yaml`、`.env` 和 `deployments/docker/nginx/htpasswd`
  远离 Git 和构建上下文。
- 限制 Redis 网络访问，并使用 ACL/密码认证。
- Asynqmon 不发布任何主机端口。唯一入口是 `asynqmon-proxy`，每条路径
  都要求 Basic Auth。默认绑定为回环地址；如需内网/VPN 访问，将
  `DMS_QUEUE_MONITOR_BIND` 设置为私网 `IP:PORT`，并在防火墙处限制来源范围。
- 当前范围内 Basic Auth 通过明文 HTTP 传输。请将面板保持在回环/VPN，
  或在上游网关处终止 TLS；切勿直接暴露到公网。
- 轮换凭据：再次运行 `./scripts/gen-monitor-auth.ps1 -Force` 并重建
  `asynqmon-proxy`
  （`docker compose up -d --force-recreate asynqmon-proxy`）。
  绝不要提交生成的 `htpasswd` 文件。
- 重试/删除已启用，会改变队列状态。写操作应仅限授权操作员；Basic Auth
  仅提供认证，不提供逐用户审计或授权角色。
- `hibiken/asynqmon:0.7.2` 仅支持 `--redis-addr`、`--redis-password` 和
  `--redis-db`；Redis ACL 用户名场景需要 `--redis-url` 或更新版本的镜像。
- 同时固定 `hibiken/asynqmon:0.7.2` 和
  `nginxinc/nginx-unprivileged:1.27.3-alpine`；不要使用 `latest`。

## 范围

本脚手架包含 worker、gateway（`/healthz`、`/readyz` 和带认证的投递 API
`/v1/tasks`，具备载荷校验、按 producer 限流和投递幂等）、`enqueue-ping`
CLI 命令以及受 Basic Auth 保护的 Asynqmon 面板。业务任务 Handler、
新 Handler 的执行级幂等、指标和自动化部署属于后续阶段。
