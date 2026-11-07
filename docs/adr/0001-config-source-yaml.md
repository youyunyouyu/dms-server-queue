# ADR 0001：应用配置以 YAML 为唯一来源

- 状态：已采纳（2026-11-07）
- 修订：AD-8「配置约定」、AD-4「进程与部署：连接参数单一配置源」、AD-13「管理面：Asynqmon 只读」
- 关联：`docs/technology-stack.md`、`docker-compose.yml`、`.env.example`

## 背景

架构基线 AD-8 要求应用配置使用 `DMS_QUEUE_` 前缀的环境变量。但在条目 1（骨架）实现时，配置落成了强类型的 `configs/config.yaml`：`internal/config` 只读取 YAML，启动时严格拒绝未知字段，`docs/technology-stack.md` 也已声明“应用只读取 `configs/config.yaml`”。

条目 2（镜像与三容器部署）需要 gateway、worker、Asynqmon 同时连接同一 Redis。若应用继续保留环境变量覆盖，则 worker 会出现 YAML 与 env 两个配置源，无法确定实际生效值；这与 AD-8 的初衷（避免配置漂移）相冲突。因此必须显式修订 AD-8，而不是让双源状态继续存在。

同一部署工作还触及另外两条基线决策：

- AD-4 要求“Redis 连接参数单一配置源”，但 Asynqmon 作为第三方镜像无法读取应用的 YAML，只能通过 CLI 参数或环境变量接收 Redis 参数。
- AD-13 与 R13 要求 Asynqmon 只读部署，但条目 1.3 需要对其中的 dead 任务执行重试与删除，只读模式与该验收目标冲突。

## 决策

1. gateway 与 worker 的唯一应用配置源是 `configs/config.yaml`。
   - 配置结构强类型化，启动时校验未知字段、必填字段、取值范围和相互约束。
   - 默认值（并发 10、关闭 30s、默认队列 `default`、`gateway.listen_addr` 为 `127.0.0.1:8080`）写入代码并同步文档。
   - 不实现 `DMS_QUEUE_*` 环境变量对应用配置的覆盖，避免出现第二配置源。
2. 敏感值（Redis 密码、ACL 用户名）只存在于不入库的 `configs/config.yaml`，通过只读挂载或 Secret 文件注入；`.env.example` 只放占位值。
3. Asynqmon 是必须在 AD-8 与 AD-4 中单列的例外。
   - 第三方镜像以 CLI 参数启动，不支持读取应用的 YAML；继续使用 `DMS_QUEUE_REDIS_ADDR`、`DMS_QUEUE_REDIS_PASSWORD`、`DMS_QUEUE_REDIS_DB`。
   - `hibiken/asynqmon:0.7.2` 不支持 ACL username；启用 username 的 Redis 必须改用 `--redis-url` 或升级镜像，Compose 不提供没有消费者的 username 环境变量。
   - Compose 不引入自动同步机制，部署时由运维人工核对 addr/password/db 三项与 YAML 一致（默认 db 5）。
4. 环境变量仍可用于部署编排，但不再作为应用配置来源：`DMS_QUEUE_IMAGE_TAG`（镜像 tag，必填）、`DMS_QUEUE_IMAGE`、`ASYNQMON_IMAGE` 以及 `.env` 中的 Asynqmon 参数。
5. 新增配置项必须同时更新 `configs/config.example.yaml`、校验逻辑、测试与文档；删除或改名配置项按不兼容变更处理。

## 对 AD-8 的修订文本

原规则：

> 环境变量统一 `DMS_QUEUE_` 前缀；强类型配置结构 + 启动校验 + 默认值文档化；敏感值仅 Secret/env 注入；`.env.example` 只含占位值。

修订为：

> 应用配置统一由 `configs/config.yaml` 提供：强类型结构、启动校验未知字段与非法值、默认值文档化；该文件不入库，敏感值通过只读挂载或 Secret 文件注入；`.env.example` 只含占位值。环境变量仅用于部署编排与 Asynqmon 等第三方容器，不作为应用配置覆盖来源；`DMS_QUEUE_` 前缀继续用于部署变量命名。

AD-8 中“payload 大小限制可配置、默认 1MB”的约定属于 Gateway 投递 API 范围，仍然有效，落地时作为新的 YAML 配置项加入。

## 对 AD-4 的修订文本

原规则：

> 进程与部署：单代码库单二进制 `gateway`/`worker` 子命令、三容器；Redis 不进 Compose，连接参数单一配置源，隔离只走独立 DB（默认 5），HA 用 Sentinel；非 root、多阶段构建、distroless 或 alpine、tag = commit SHA。

修订为：

> 进程与部署：单代码库单二进制 `gateway`/`worker` 子命令、三容器；Redis 不进 Compose，隔离只走独立 DB（默认 5），HA 用 Sentinel；非 root、多阶段构建、alpine、tag = commit SHA。gateway/worker 的 Redis 参数以 `configs/config.yaml` 为单一来源；Asynqmon 因第三方镜像限制改用 `DMS_QUEUE_REDIS_ADDR`/`DMS_QUEUE_REDIS_PASSWORD`/`DMS_QUEUE_REDIS_DB`，部署时必须人工核对与 YAML 一致。

影响：

- 不再追求“三容器自动共享同一配置源”；Asynqmon 参数漂移是显式接受的运维风险，必须写入部署检查清单。
- 若未来 Asynqmon 支持配置文件或改为自研管理面，应重新评估能否回归单一配置源。

## 对 AD-13 的修订文本

原规则：

> 管理面：镜像固定 `hibiken/asynqmon:0.7.2`，仅内网/VPN/反代认证可达，不暴露公网；Asynqmon 只读部署。

修订为：

> 管理面：镜像固定 `hibiken/asynqmon:0.7.2`（本项目仅追加 healthcheck 探针），仅内网/VPN/反代认证可达，不暴露公网；不再声明只读部署，允许对 dead 任务执行重试与删除。

决定与理由：

- R13（PRD FR-13）要求 dead 任务可手动重试或删除，`--read-only` 与该验收目标冲突，因此移除该启动参数，为条目 1.3 的重试/删除能力让路。
- 移除只读不等于放开公网：Compose 仍只绑定宿主机 `127.0.0.1:8091`，远程访问必须经 SSH/VPN 或反向代理。
- 管理面的认证与授权由条目 1.3 落地；在其交付前，只能依赖网络边界限制访问。
- 风险：重试/删除属于写操作，误操作会改变队列状态，运维文档必须明确操作规范。

## 后果

正面：

- 应用只有一个可审计的配置源，启动校验可以覆盖全部字段。
- Redis 凭据可通过只读挂载或 Secret 注入，不进入镜像和构建上下文。
- 未知字段直接失败，拼写错误不会被静默忽略。

负面与风险：

- 容器必须挂载 `configs/config.yaml`；缺少挂载时启动直接失败。
- 修改配置需要重启进程，不支持热更新。
- Asynqmon 与应用配置不同源，存在人工核对遗漏导致 addr/password/db 漂移的风险；部署检查清单和运维文档必须包含核对步骤。
- Asynqmon 不再是只读部署，重试/删除操作在条目 1.3 认证落地前仅靠网络边界保护，存在误操作风险。
- K8s 等环境需要用 Secret 文件挂载代替 Compose 的 bind mount，但配置格式保持不变。

## 迁移与回滚

- 现有实现已经是 YAML 单源，本 ADR 是对现状的追认与 AD-8 的正式修订，不需要代码迁移。
- 若未来确需环境变量覆盖，应先提出新的 ADR，说明覆盖优先级、校验方式和部署影响，不能在代码中静默加入。
- 回滚 AD-13 修订需恢复 `--read-only` 并同步调整条目 1.3 的重试/删除需求；回滚 AD-4 修订需重新设计三容器 Redis 参数的同步方式。
- 回滚本次修订意味着恢复 AD-8 的环境变量方案，需要同时改造 `internal/config`、Compose 挂载和部署文档，属于不兼容变更。
