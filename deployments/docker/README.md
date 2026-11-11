# Docker 部署说明

本目录预留给环境相关的 Compose override 与生产部署文档；基础 Compose 文件位于仓库根目录的 `docker-compose.yml`。

## 拓扑

```text
gateway 容器 ──┐
worker  容器 ──┼──> 现有 Redis（默认 db 5，非本项目启动）
asynqmon 容器 ─┘
        ▲
        │ 仅内部网络
asynqmon-proxy 容器（Nginx，非 root，全部路径 Basic Auth）
        ▲
        │ 默认宿主机 127.0.0.1:8091，可用 DMS_QUEUE_MONITOR_BIND=IP:PORT 改为内网/VPN 地址
内网 / VPN 运维人员
```

- gateway 与 worker 共用同一个镜像 `${DMS_QUEUE_IMAGE}:${DMS_QUEUE_IMAGE_TAG}`，仅 `command` 不同。
- Asynqmon 以固定 `hibiken/asynqmon:0.7.2` 为基础镜像，追加一个零依赖 TCP 探针后构建为 `dms-queue-asynqmon:${DMS_QUEUE_IMAGE_TAG}`；不做 `--read-only`，以便重试/删除 dead 任务。
- asynqmon 容器不再发布宿主机端口，只在 Compose 内部网络 `expose: 8080`。
- asynqmon-proxy 固定 `nginxinc/nginx-unprivileged:1.27.3-alpine`，以 uid 101 非 root 运行，是管理面唯一入口。
- Compose 不启动第二套 Redis。

## 前置条件

1. 现有 Redis 可从 Docker 网络访问；5 号 DB 未被其他业务占用（由运维确认）。
2. `configs/config.yaml` 已由 `configs/config.example.yaml` 复制并填入真实值，且不入库。
3. `.env` 已由 `.env.example` 复制，`DMS_QUEUE_REDIS_*` 与 YAML 中的 Redis 参数一致。
4. 已生成 `deployments/docker/nginx/htpasswd`（bcrypt，不入库）；缺失时反代无法启动。
5. 部署提交已知，`DMS_QUEUE_IMAGE_TAG` 必须为该 commit SHA。

## 生成监控凭据

```powershell
./scripts/gen-monitor-auth.ps1
# 或
make monitor-auth
```

- 脚本使用固定 `httpd:2.4-alpine` 执行 `htpasswd -niB`，密码经 stdin 传入，不出现在命令行参数中；Windows 下先写入用户临时文件并以 stdin 重定向，用后立即删除（Docker CLI 会在 PowerShell 管道 stdin 前注入 UTF-8 BOM，直接管道会导致哈希错误）。
- PowerShell 脚本要求口令为可打印 ASCII：脚本按 ASCII 编码暂存口令，非 ASCII 字符会被替换为 `?`，导致登录 401。
- 脚本遵循 `DMS_QUEUE_MONITOR_AUTH_FILE`；相对路径以仓库根目录为基准。自定义路径需自行加入 `.gitignore`。
- 输出为单行 `用户名:bcrypt哈希`，ASCII 编码、LF 换行、无 BOM；宿主机文件需对容器 uid 101 可读（建议 `0644`，不要设为 `0600`）。
- 文件已写入 `.gitignore`；不得提交、复制进镜像或放进构建上下文。
- 轮换凭据：`./scripts/gen-monitor-auth.ps1 -Force`，然后重建反代容器。

无 PowerShell 的 Linux 部署机可用 bash 等价执行（口令不进入历史或进程参数）：

```bash
AUTH_FILE="${DMS_QUEUE_MONITOR_AUTH_FILE:-./deployments/docker/nginx/htpasswd}"
read -rp 'Asynqmon 登录用户名: ' MONITOR_USER
read -rsp 'Asynqmon 登录密码: ' MONITOR_PASSWORD; echo
printf '%s\n' "$MONITOR_PASSWORD" | docker run --rm -i httpd:2.4-alpine htpasswd -niB "$MONITOR_USER" > "$AUTH_FILE"
unset MONITOR_PASSWORD
```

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

凭据失败有两种路径，需要分别排查：

1. **Compose 建容器阶段失败**：Docker 无法完成 bind 挂载（例如宿主路径类型不匹配）时，Compose 直接报错退出，容器没有创建，也没有容器日志可看。
2. **容器已创建但 entrypoint 拒绝启动**：宿主文件缺失、为空或被容器 uid 101 判定不可读时，入口脚本以退出码 1 退出。`docker compose up -d --wait` 返回非零；普通 `up -d` 可能仍返回 0，但 `docker compose ps -a` 显示 `Exited (1)`，`docker compose logs asynqmon-proxy` 会输出拒绝原因。修复文件后需 `docker compose up -d --force-recreate asynqmon-proxy`，否则错误类型的 bind 挂载不会被替换。

## 端口与网络

| 服务 | 宿主机端口 | 说明 |
|---|---|---|
| `queue-gateway` | `${DMS_QUEUE_GATEWAY_BIND:-127.0.0.1:8090}` | 容器内监听 `gateway.listen_addr`（必须为 `0.0.0.0:8080`），默认只发布到宿主机回环 `127.0.0.1:8090`，供宿主机程序调用 `POST /v1/tasks` 与健康端点。 |
| `queue-worker` | 无 | 无入站端口。 |
| `asynqmon` | 无 | 只在 Compose 内部网络 `expose: 8080`，不发布宿主机端口。 |
| `asynqmon-proxy` | `${DMS_QUEUE_MONITOR_BIND:-127.0.0.1:8091}` | 管理面唯一入口；默认绑定宿主机回环。全部路径要求 Basic Auth。 |

- 容器通过 `host.docker.internal:host-gateway` 访问宿主机上的 Redis。
- 不新增公网端口，也不发布 Redis 的 6379；gateway 默认只发布到宿主机回环 `127.0.0.1:8090`。
- gateway 内网访问：在 `.env` 设置 `DMS_QUEUE_GATEWAY_BIND=<内网地址>:8090`，并在防火墙/安全组限制来源网段。
- 内网/VPN 访问：在 `.env` 设置 `DMS_QUEUE_MONITOR_BIND=<内网地址>:8091`，并在防火墙/安全组限制来源网段；未设置时只监听 `127.0.0.1:8091`。
- `DMS_QUEUE_MONITOR_BIND` 必须写成 `IP:PORT`。裸端口如 `8091` 会绑定到 `0.0.0.0:8091`（所有网卡），Compose 无法识别并阻止这种写法。
- 端口格式非法时 Compose 在 `config`/启动阶段报错；地址不可用（网卡不存在）时 Docker 在启动阶段失败，不会回退到回环或公网监听。
- Redis 只绑定 `127.0.0.1` 时容器无法连接，需要运维谨慎调整 bind/防火墙，或明确改用 host 网络。

## 挂载

- `configs/config.yaml` 以只读方式挂载到 gateway 与 worker 的 `/app/configs/config.yaml`。
- 镜像构建上下文通过 `.dockerignore` 排除该文件，Redis 凭据不会进入镜像或构建层。
- `.env` 仅由 Compose 读取，不参与构建。
- `deployments/docker/nginx/default.conf` 以只读方式挂载到反代容器 `/etc/nginx/conf.d/default.conf`。
- `deployments/docker/nginx/htpasswd`（或 `DMS_QUEUE_MONITOR_AUTH_FILE` 指向的文件）以只读方式挂载到 `/etc/nginx/htpasswd`。必须挂在已存在的 `/etc/nginx` 下：若挂到镜像中不存在的子目录，Docker 会把目标建成目录并导致挂载失败。
- 凭据挂载使用 `bind: {create_host_path: false}`，但不同 Docker 实现行为不同：可能在 Compose 创建容器阶段因挂载失败直接报错（无容器、无日志）；也可能把缺失的宿主路径建成空目录或空文件，容器创建成功但 entrypoint 以退出码 1 拒绝启动。entrypoint 会校验 `/etc/nginx/htpasswd` 必须是普通、非空且容器 uid 101 可读的文件（`-f`/`-s`/`-r`），不会启动无认证服务。
- `deployments/` 已被 `.dockerignore` 排除，nginx 配置与凭据都不会进入应用镜像构建上下文。

## 健康检查语义

| 服务 | 检查方式 | 说明 |
|---|---|---|
| gateway | 容器内请求 `http://127.0.0.1:8080/healthz` | `/healthz` 只看进程存活；`/readyz` 用 1s 超时 PING Redis。若修改 `gateway.listen_addr` 端口，必须同步改 Compose 探针。 |
| worker | `pidof dms-server-queue` | 无 HTTP 端口，使用进程级探针；运行镜像安装 `procps`。`init: true` 下 tini 为 PID 1，应用为子进程。 |
| asynqmon | `/healthcheck` | 0.7.2 镜像为 `FROM scratch`，无 shell/curl，且 `--help` 退出码为 2；因此在基础镜像上追加静态 TCP 探针，确认 Web UI 端口可连接。该探针不校验 Redis，真实数据可用性需人工登录反代确认。 |
| asynqmon-proxy | `nc -z 127.0.0.1 8080` | 镜像自带 busybox `nc`。只验证反代监听端口；Asynqmon 未就绪时请求返回 502，原因写入 nginx error log。 |

反代使用 `resolver 127.0.0.11 valid=10s`（Docker 内嵌 DNS）和变量化 `proxy_pass http://$asynqmon_upstream`，在请求时解析上游。Asynqmon 重建并更换容器 IP 后，最多 10s 自动恢复，不会持续 502。若仍返回 502：先确认 `asynqmon` 容器处于运行状态，再执行 `docker compose restart asynqmon-proxy` 清理解析缓存，并检查 `docker compose logs asynqmon` 与 `docker compose logs asynqmon-proxy`。

Redis 不可达时：gateway `/healthz` 仍为 200、`/readyz` 为 503；worker 进程仍存活，因此进程级探针仍为 healthy，但实际无法消费任务。asynqmon 的探针仍为 healthy，但页面内的数据请求会失败。

## 验收

```bash
docker compose ps                                          # 四容器 healthy
docker compose exec queue-gateway id -u                    # 非 0
docker compose exec queue-worker id -u                     # 非 0
docker compose exec asynqmon-proxy id -u                   # 非 0（uid 101）
docker port dms-server-queue-asynqmon                      # 无输出：无宿主机端口
curl -s -o /dev/null -w "%{http_code}\n" http://127.0.0.1:8091/                    # 401
curl -s -o /dev/null -w "%{http_code}\n" -u <user>:<pass> http://127.0.0.1:8091/   # 200
docker compose run --rm queue-worker enqueue-ping          # 日志含 task_id/task_type/queue/correlation_id
```

认证后进入 Asynqmon 应能看到 `system:ping` 任务；worker 运行时可在 Workers 页面看到心跳。重试/删除 dead 任务属于写操作，需限定给授权运维人员。

检查 401 响应头包含 `WWW-Authenticate`：

```bash
curl -sI http://127.0.0.1:8091/ | grep -i 'www-authenticate'
```

检查新 key 只落在 db 5（Redis Cluster 通常只支持 db 0，需先确认为 standalone）：

```bash
redis-cli -h <host> -p 6379 -n 5 --scan --pattern 'asynq:*' | head
redis-cli -h <host> -p 6379 -n <other-db> --scan --pattern "*<task_id>*"
```

## 凭据轮换与操作规范

1. 轮换：`./scripts/gen-monitor-auth.ps1 -Force` 重新生成 htpasswd，再执行
   `docker compose up -d --force-recreate asynqmon-proxy`；只重启反代，不影响 gateway/worker。
2. 失败即关闭：htpasswd 缺失、路径不可读或为空时，反代不会放行请求；先修复文件再启动。
3. Basic Auth 只提供认证，不区分角色，也没有逐用户审计；重试/删除等写操作会影响队列状态，应只授予授权运维人员，并按需在反代前置审计或跳板机。
4. 当前不终止 TLS：Basic Auth 凭据在 HTTP 上传输，必须限制在回环、内网或 VPN 内；如需公网入口，应在上游网关终止 TLS 并使用 HTTPS。

## 回滚

1. 选择上一个可用的 commit SHA：

   ```bash
   export DMS_QUEUE_IMAGE_TAG=<previous-commit-sha>
   docker compose up -d --no-build
   ```

2. 恢复与上一版本匹配的 `configs/config.yaml`；镜像回滚不会回滚挂载的配置文件。
3. 若版本变更触及任务协议，先排空或迁移队列中的旧任务再回滚，避免旧 Worker 消费无法识别的新信封。
4. Redis 中的数据不随镜像回滚；Asynqmon 中残留的 dead 任务需要人工评估。
5. nginx 配置与 htpasswd 是宿主机文件，不随镜像回滚；回到无代理版本时 Asynqmon 只恢复回环端口（`127.0.0.1:8091`），需同步恢复 Compose 与 `DMS_QUEUE_MONITOR_BIND`。凭据文件可保留在宿主机，不入库。

## 已知限制

- 已在具备 Docker daemon 的环境实测构建、四容器启动、`id -u`、`/healthz`、`/readyz` 与 ping 往返；真实 Redis 地址、ACL/TLS 与 db 5 归属仍需运维确认。
- asynqmon 与 asynqmon-proxy 的健康检查只覆盖各自端口，不反映 Redis 连接状态或上游业务可用性。
- `pidof dms-server-queue` 依赖镜像内的 `procps`；二进制名 16 个字符，如目标发行版截断进程名导致探针失败，需改为 `pgrep -f`。
- Asynqmon 与应用配置不同源，Redis 参数需部署时人工核对，存在漂移风险（见 `docs/adr/0001-config-source-yaml.md`）。
- `hibiken/asynqmon:0.7.2` 不支持 `--redis-username`，只有 addr/db/password 生效；若现有 Redis 强制 ACL username，Asynqmon 将无法连接，需要改用 `--redis-url` 或评估升级镜像。
- Basic Auth 账号由 htpasswd 单文件维护，无角色、无审计；增加账号需追加 bcrypt 行并重启反代。
- 反代使用 `restart: unless-stopped`，主机/守护进程重启后会自动拉起。凭据错误时 entrypoint 退出 1 会触发 Docker 重启退避；若宿主路径被建成了目录，修复后必须 `docker compose up -d --force-recreate asynqmon-proxy` 才能替换挂载。
- `DMS_QUEUE_MONITOR_BIND` 改变后需要重建反代容器才会生效；绑定到内网地址前须确认主机网卡与防火墙规则。
