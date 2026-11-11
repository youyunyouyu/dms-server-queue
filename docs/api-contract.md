# dms-server-queue API 契约（v2）

> 版本：v2；最后更新：2026-11-10。v2 在 v1 基础上新增 `email:send` 与 `http:post` 两种任务类型及其数据 schema、执行语义与错误分类，未修改 v1 已有路径、字段、错误码语义。
> 本文件是 Gateway 与 Producer 之间的版本化契约。`_bmad-output/` 下的 PRD/addendum 属于规划材料且不入库，不作为跨服务契约的唯一载体；实现与本文档冲突时以本文档和仓库测试为准，并需同时修正文档与代码。

## 1. 范围与基址

| 方法 | 路径 | 说明 |
|---|---|---|
| `POST` | `/v1/tasks` | 投递任务 |
| `GET` | `/healthz` | 进程存活探针 |
| `GET` | `/readyz` | Redis 就绪探针 |

- 本地运行 gateway 时基址为 `http://127.0.0.1:8080`（`gateway.listen_addr` 默认值）。
- Docker Compose 中 gateway 把容器内 `8080` 发布到宿主机 `${DMS_QUEUE_GATEWAY_BIND:-127.0.0.1:8090}`，宿主机程序可访问 `http://127.0.0.1:8090`；同网络容器仍可用 `http://queue-gateway:8080`。
- 除健康端点外，`/v1/*` 一律要求认证，且经过 payload 大小限制与速率限制。

## 2. 认证

请求必须同时提供以下两个头：

| 请求头 | 必填 | 说明 |
|---|---|---|
| `Authorization` | 是 | `Bearer <api-key>`，方案名大小写不敏感 |
| `X-Producer-Id` | 是 | 生产者 ID，必须与 API Key 的绑定一致 |

- API Key 只以 SHA-256 哈希形式存放在 `configs/config.yaml` 的 `gateway.auth.producers[].key_sha256`，不存明文。
- 缺失任一凭据、非 Bearer 方案、空 Token、未知或已吊销 Key 均返回 `401 AUTH_FAILED`；未知与吊销对调用方表现一致，避免探测 Key 状态。
- Key 有效但 `X-Producer-Id` 与其绑定不一致返回 `403 PRODUCER_MISMATCH`。
- 认证失败日志只记录原因、调用方声明的 `producer_id` 与远端地址，不记录 Key 明文、哈希或完整认证头。

## 3. 请求

### 3.1 请求头

| 请求头 | 必填 | 说明 |
|---|---|---|
| `Authorization` | 是 | 见第 2 节 |
| `X-Producer-Id` | 是 | 见第 2 节 |
| `Content-Type` | 否 | 建议 `application/json`；服务端始终按 JSON 解析请求体 |
| `X-Request-ID` | 否 | 调用方请求标识；缺省时服务端生成 16 字节 hex |

### 3.2 请求体

```json
{
  "task_type": "system:ping",
  "data": { "message": "hello" },
  "queue": "default",
  "idempotency_key": "demo-1",
  "correlation_id": "req-abc456",
  "schedule_in_seconds": 0,
  "max_retry": 5
}
```

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `task_type` | string | 是 | 必须是已注册任务类型；v2 支持 `system:ping`、`email:send`、`http:post` |
| `data` | JSON object | 是 | 任务业务载荷；不能为空或 `null`，按任务类型的 schema 校验 |
| `queue` | string | 否 | 目标队列；缺省为任务类型默认队列。三种任务类型均允许 `critical`/`default`/`low` |
| `idempotency_key` | string | 否 | 幂等键；提供时同一 producer + task_type 在窗口内抑制重复投递 |
| `correlation_id` | string | 否 | 调用方追踪 ID；缺省由服务端生成 16 字节 hex，并写入任务信封与日志 |
| `schedule_in_seconds` | integer | 否 | 延迟秒数，≥ 0；`0` 或缺省为即时投递，`> 0` 为延迟投递 |
| `max_retry` | integer | 否 | 最大重试次数，取值 `0..100`；缺省使用任务类型注册表默认值（`system:ping` 为 5） |

请求体总大小不得超过 `gateway.max_payload_bytes`（默认 1 MiB），超过返回 `413 PAYLOAD_TOO_LARGE`。

## 4. 成功响应

状态码 `202 Accepted`：

```json
{
  "task_id": "01a2b3c4-...",
  "queue": "default",
  "task_type": "system:ping",
  "producer_id": "php-dms-server"
}
```

| 字段 | 类型 | 说明 |
|---|---|---|
| `task_id` | string | 队列任务 ID；同一个幂等键在窗口内返回同一个 `task_id` |
| `queue` | string | 实际入队队列 |
| `task_type` | string | 任务类型 |
| `producer_id` | string | 认证通过的生产者 ID |

- 响应头始终带 `X-Request-ID`。
- `202` 只表示任务已进入队列，不表示任务已执行完成；任务为至少一次执行语义，Worker 处理器仍需保证幂等。

## 5. 错误响应

所有 4xx/5xx（健康端点除外）返回统一错误体：

```json
{
  "code": "TASK_TYPE_NOT_ALLOWED",
  "message": "task_type \"unknown:xxx\" not allowed",
  "request_id": "req-abc456"
}
```

| HTTP | Code | 触发条件 | 客户端建议 |
|---|---|---|---|
| 400 | `INVALID_REQUEST` | 请求体不是合法 JSON、缺少必填字段、`queue` 不在允许名单、`schedule_in_seconds`/`max_retry` 越界 | 修正请求后重试 |
| 400 | `TASK_TYPE_NOT_ALLOWED` | `task_type` 未注册 | 不要重试，联系平台方确认任务类型 |
| 400 | `INVALID_PAYLOAD` | `data` 不符合任务类型 schema | 不要重试，修正 payload |
| 401 | `AUTH_FAILED` | 缺失/非法凭据、Key 未知或已吊销 | 不要重试，检查 Key 与吊销状态 |
| 403 | `PRODUCER_MISMATCH` | `X-Producer-Id` 与 Key 绑定不一致 | 不要重试，修正 Producer 绑定 |
| 413 | `PAYLOAD_TOO_LARGE` | 请求体超过 `gateway.max_payload_bytes` | 不要原样重试，裁剪 payload |
| 429 | `RATE_LIMITED` | 超过该 producer 的速率配额 | 按 `Retry-After` 秒数退避后重试 |
| 503 | `REDIS_UNAVAILABLE` | Redis/队列暂时不可用，或幂等存储读写失败 | 可指数退避重试；服务端不会在失败时写入幂等记录 |

- `message` 面向人阅读，不作为稳定契约；客户端必须依据 `code` 分支。
- `request_id` 与响应头 `X-Request-ID` 一致，用于日志关联。
- 错误响应不包含堆栈、内部路径或 Redis 错误细节。

## 6. 限流

- 每个 active producer 独立令牌桶，配额由 `gateway.rate_limit.rps`（补充速率）与 `gateway.rate_limit.burst`（桶容量）配置，默认 `rps=100`、`burst=rps`。
- 超限返回 `429 RATE_LIMITED`，并带 `Retry-After`（等待下一个令牌的正整数秒数）。
- 一个 producer 超限不影响其他 producer。
- 限流为进程内实现：多副本部署时每个副本各自限流，总配额随副本数放大（v1 已接受的局限，未引入 Redis 分布式限流）。
- `/healthz`、`/readyz` 不受限流影响。

## 7. 幂等

- 仅当请求提供 `idempotency_key` 时启用；不提供则每次请求独立入队。
- 作用域为 `producer_id + task_type`；不同 producer 或不同任务类型即使使用相同 key，也互不影响。
- Redis key 形式：`dmsq:idem:{producer_id}:{task_type}:{idempotency_key}`，前缀 `dmsq:idem:` 为固定契约。
- 窗口由 `gateway.idempotency.ttl` 配置，默认 `5m`，必须为正 duration。
- 窗口内重复投递返回 `202` 与首次投递完全相同的响应体（同一 `task_id`、`queue`、`task_type`、`producer_id`），且队列不新增任务。
- 实现顺序：先查已有结果（命中直接返回、不再入队）→ 未命中先入队 → 成功后 `SET NX` 写入映射；并发竞争写失败方读取胜者结果返回。
- 入队或幂等存储失败返回 `503 REDIS_UNAVAILABLE`，且不写入幂等记录，使失败后的重试仍可正常投递。
- 幂等只抑制「重复投递」，不替代 Worker 处理器的执行幂等；如任务执行会改变外部状态，处理器仍需自行保证幂等。

## 8. 任务类型（v2）

### `system:ping`

- `data` 必须是 JSON 对象：`{ "message": "string" }`；`message` 缺省时视为空字符串，提供时必须是 string 类型。
- 默认队列 `default`，允许 `critical`/`default`/`low`，执行超时 30s，默认最大重试 5。
- 执行成功时 Worker 输出 `task completed` 日志，包含 `task_id`、`task_type`、`queue`、`producer_id`、`correlation_id`（存在时）与 `elapsed_ms`。

### `email:send`

`data` schema：

```json
{
  "business_id": "order-1001-welcome",
  "to": ["customer@example.com"],
  "template_id": "welcome",
  "vars": { "name": "Alice" }
}
```

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `business_id` | string | 是 | 业务幂等标识；同一 `business_id` 在幂等窗口内只实际发送一次（`dmsq:biz:{business_id}`） |
| `to` | string[] | 是 | 收件人列表，至少 1 个；每个地址必须是「本地@域且域含点」的基本邮箱格式，非法即 `400 INVALID_PAYLOAD` |
| `template_id` | string | 是 | 模板文件名（不含扩展名），从 `email.template_dir` 下以 `<template_id>.html` 加载 |
| `vars` | JSON object | 否 | 模板变量；键值会注入 HTML 模板渲染 |

- 默认队列 `default`，允许 `critical`/`default`/`low`，执行超时 60s，默认最大重试 5。
- **禁止**在 `data` 中放 SMTP 凭据、密码、Token、证件号等敏感信息；凭据只存在于服务端 `config.email`。
- 模板不存在或渲染失败视为业务输入错误，直达 dead（不重试）。
- 同一 `business_id` 重复投递时 Worker 直接跳过（返回成功、不二次发送）。

### `http:post`

`data` schema：

```json
{
  "business_id": "order-1001-callback",
  "url": "https://partner.example.com/hooks/order",
  "body": { "order_id": "1001", "status": "paid" },
  "headers": { "X-Signature": "..." }
}
```

| 字段 | 类型 | 必填 | 说明 |
|---|---|---|---|
| `business_id` | string | 是 | 业务幂等标识；同一 `business_id` 在幂等窗口内只实际投递一次（`dmsq:biz:{business_id}`） |
| `url` | string | 是 | 目标地址，长度 ≤ 2048；必须通过 SSRF 校验（见下） |
| `body` | JSON object | 否 | 以 `application/json` 发送的请求体；缺省发送 `null` |
| `headers` | string map | 否 | 附加请求头；`Authorization`/`Cookie`/`X-API-Key` 在日志中脱敏为 `***` |

- 默认队列 `default`，允许 `critical`/`default`/`low`，执行超时 60s，默认最大重试 5。
- **SSRF 防护**：URL scheme 必须属于 `http_outbound.allowed_schemes`（默认 `http`/`https`）；`localhost` 别名直接拒绝；Host 经 DNS 解析后的任一 IP 命中内网/保留地址段（`127/8`、`10/8`、`172.16/12`、`192.168/16`、`169.254/16`、`0.0.0.0/8`、`::1/128`、`fc00::/7`、`fe80::/10`、`::/128`）即拒绝。命中 SSRF 属于永久错误，直达 dead。
- Worker 对 `url` 中 `token`/`secret`/`key`/`access_token`/`api_key` 查询参数与敏感请求头做日志脱敏。

### 执行结果分类

| 场景 | 分类 | Asynq 行为 |
|---|---|---|
| `email:send` SMTP dial timeout / DNS 失败 / 对端拒信 | 可恢复 | 指数退避重试 |
| `email:send` SMTP 认证失败 | 永久 | SkipRetry 直达 dead |
| `email:send` 收件人非法 / 模板不存在 / 渲染失败 | 永久 | SkipRetry 直达 dead |
| `http:post` 对端 5xx / 408 / 429 | 可恢复 | 指数退避重试 |
| `http:post` 对端 4xx（408/429 除外） | 永久 | SkipRetry 直达 dead |
| `http:post` SSRF 命中 / 非法 scheme | 永久 | SkipRetry 直达 dead |
| 任意出站业务幂等 `Mark` 读写 Redis 失败 | 可恢复 | 指数退避重试 |

## 9. 健康端点

| 端点 | 响应 | 说明 |
|---|---|---|
| `GET /healthz` | `200` | 进程存活即返回，不依赖 Redis |
| `GET /readyz` | `200` | Redis `PING` 成功（1s 超时） |
| `GET /readyz` | `503` | Redis `PING` 失败 |

健康端点无响应体、不要求认证、不受限流影响。

## 10. 配置摘要

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `gateway.listen_addr` | `127.0.0.1:8080` | Gateway 监听地址（容器内） |
| `gateway.max_payload_bytes` | `1048576` | 请求体上限 |
| `gateway.auth.producers[]` | 无（必填） | `id`/`key_sha256`/`active`；`key_sha256` 为 64 位小写十六进制且唯一 |
| `gateway.rate_limit.rps` | `100` | 每 producer 令牌补充速率 |
| `gateway.rate_limit.burst` | 等于 `rps` | 每 producer 桶容量 |
| `gateway.idempotency.ttl` | `5m` | 投递幂等窗口 |
| `email.host` | 无（必填） | SMTP 服务器地址；未配置时 `email:send` 无法工作 |
| `email.port` | `587` | SMTP 端口 |
| `email.username` / `email.password` | 空 | SMTP 认证凭据；为空时不执行 AUTH；仅经 Secret/本地配置注入 |
| `email.from_addr` | 无（必填） | 发件人地址 |
| `email.template_dir` | 无（必填） | HTML 模板目录 |
| `email.idempotency_ttl` | `24h` | `email:send` 业务幂等窗口 |
| `email.ssl` | `false` | `true` 使用隐式 TLS（SMTPS，典型端口 465）；`false` 明文连接后按需 STARTTLS（典型端口 587） |
| `http_outbound.timeout` | `30s` | `http:post` 请求超时 |
| `http_outbound.allowed_schemes` | `http,https` | 允许的目标 URL 协议 |
| `http_outbound.ssrf_blacklist` | 空（用代码默认黑名单） | 覆盖 SSRF IP 黑名单（CIDR 或纯 IP） |
| `http_outbound.idempotency_ttl` | `24h` | `http:post` 业务幂等窗口 |

完整示例见 `configs/config.example.yaml`；该示例由 `internal/config` 的 `TestLoadExampleConfig` 校验可被 `config.Load` 接受。

## 11. 兼容规则

1. **稳定项**：路径、请求头名称、请求/响应字段名、错误码、`dmsq:idem:` 与 `dmsq:biz:` 前缀、`X-Request-ID`/`Retry-After` 语义、各任务类型的 `data` 字段名与业务幂等键作用域。
2. **可增量项**：新增可选请求字段、新增任务类型、新增错误码、新增响应字段。客户端应忽略未知响应字段，并对未知错误码做通用失败处理。
3. **破坏性变更**：删除/重命名字段、改变字段类型或语义、将可选字段改为必填、改变错误码对应的 HTTP 状态。破坏性变更必须升版（`v2`）并提供迁移期。
4. 新增任务类型必须同时提供成功、失败、重试、幂等与参数校验测试，并在本文档第 8 节登记。
5. 本文档与实现、测试必须同步演进；仅改代码不改文档视为契约变更未完成。

## 12. 状态码与测试对应关系

| 契约项 | 自动化测试 |
|---|---|
| 202 + 字段与执行贯通 | `TestGatewayPostExecutesTaskAgainstRedis`（集成） |
| 202 响应体含 `task_id`/`queue`/`task_type`/`producer_id` | `TestPostTasksReturns202`、`TestAuthHappyPathPasses` |
| 400 `INVALID_REQUEST` / `TASK_TYPE_NOT_ALLOWED` / `INVALID_PAYLOAD` | `handler_test.go`、`enqueue_task_test.go` |
| 401 `AUTH_FAILED`、403 `PRODUCER_MISMATCH` | `TestGatewayAuthFailuresAgainstRedis`（集成）、`handler_test.go` 认证矩阵 |
| 413 `PAYLOAD_TOO_LARGE` | `TestGatewayPayloadTooLargeAgainstRedis`（集成）、`TestPayloadTooLargeReturns413` |
| 429 `RATE_LIMITED` + `Retry-After` | `TestGatewayRateLimitAgainstRedis`（集成）、`TestRateLimitExceededReturns429WithRetryAfter` |
| 503 `REDIS_UNAVAILABLE` | `TestGatewayRedisUnavailableReturns503`（集成）、`TestPostTasksPublisherFailureReturns503` |
| 幂等重复与 TTL | `TestGatewayIdempotentDuplicateAgainstRedis`、`TestGatewayIdempotencyExpiresAfterTTLAgainstRedis`（集成） |
| `email:send` 参数校验 | `TestValidateEmailPayload`、`TestEmailHandler_ParamValidation_NoBusinessID`、`TestEmailHandler_ParamValidation_BadEmailAddress`、`TestEmailHandler_BrokenJSON` |
| `email:send` 成功 / 失败 / 重试 / 幂等 | `TestEmailHandler_Success`、`TestEmailHandler_Failure_SMTPTimeout`、`TestEmailHandler_Retry_DNSFailure`、`TestEmailHandler_Idempotency_DuplicateSkipped`、`TestEmailHandler_Idempotency_RedisFailure` |
| `email:send` 永久错误分类 | `TestEmailHandler_AuthFail_Permanent`、`TestEmailHandler_TemplateMissing_Permanent` |
| `http:post` 参数校验 | `TestValidateHTTPPayload`、`TestHTTPPostHandler_ParamValidation_NoBusinessID`、`TestHTTPPostHandler_BrokenJSON` |
| `http:post` 成功 / 失败 / 重试 / 幂等 | `TestHTTPPostHandler_Success`、`TestHTTPPostHandler_Failure_5xx`、`TestHTTPPostHandler_Retry_408`、`TestHTTPPostHandler_Retry_429`、`TestHTTPPostHandler_Idempotency_DuplicateSkipped` |
| `http:post` 永久错误分类 | `TestHTTPPostHandler_Failure_4xxPermanent` |
| SSRF 防护 | `TestSSRFCheckSchemeWhitelist`、`TestSSRFCheckLocalhostRejected`、`TestSSRFCheckIPBlacklist`、`TestSSRFCheckIPv6Blacklist`、`TestSSRFCheckCustomBlacklist`、`TestSSRFCheckValidIPPasses`、`TestHTTPPostHandler_SSRF_LocalhostBlocked`、`TestHTTPPostHandler_SSRF_IPBlocked` |
| 出站类型注册 | `TestRegistryLookupNewOutboundTasks` |
| 日志脱敏 | `TestSanitizeURL`、`TestSanitizeHeaders` |
| 示例配置可加载 | `TestLoadExampleConfig`（`internal/config`） |
