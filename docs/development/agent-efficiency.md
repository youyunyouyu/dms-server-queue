# Agent 会话效率与 Token 节约约定

> 来源：Story 1.8 Refactor sweep 后补充（2026-11-07）。
> 适用范围：本仓库所有 AI Agent 会话，尤其是 `/bmad-continue` 类连续开发会话。

为降低连续会话的 Token 消耗，所有 Agent 必须遵守以下约定。本文件不替代 `AGENTS.md` 中的架构与编码规范，只约束读取、验证与文档产出的效率行为。

## 1. 读取策略

- **以 handoff 为唯一入口**：`docs/development/handoff.md` 已列出 Pending Tasks / Known Issues / Deferred 项时，直接定向处理，不再扫描所有 plan 文件的 Review Triage Log。
- **长文档按需取片段**：`docs/architecture.md`、`docs/technology-stack.md`、部署类 README 等长文档，用 `Grep -C 3` 提取决策段落，禁止通读全文。仅当任务本身需要理解完整设计时才 Read 全文。
- **Grep 结论足够即不二次 Read**：若 Grep 上下文已能判定文件性质（如过期分析文档），直接决策，不再 Read 全文确认。
- **不重复读取已确认未变化的文件**：同一会话内已读过且内容稳定的文档，不重复加载。

## 2. 验证策略

- **按变更范围裁剪验证**：仅改 `.md` 文档时，只跑 `gofmt -l .` 确认格式未受影响；改 `.go` 时才跑完整 `go vet / go build / go test`。完整验证（gofmt + vet + build + test）每个 Story 最后跑一次即可，不在中间步骤重复。
- **Shell 命令合并**：PowerShell 下用 `;` 串联 gofmt / vet / build / test 为单次调用，减少往返轮次。
- **缓存结果可复用**：上一轮 `go test` 已全绿且本轮未改 `.go`，不必重跑。

## 3. 文档产出策略

- **低风险 Story 的 plan 精简**：risk=low 且 review=none 的 Story（如 Refactor sweep），plan 文件只保留 Intent / Tasks / Verification 三段，省略 I/O 矩阵、Code Map 等重型结构。
- **复用已知格式**：同 epic 内已有 plan 文件可参照时，不重新展开全部段落。
- **决策记录只写索引**：`docs/development/decisions.md` 只做决策索引与补充说明，正式修订架构基线（AD-x）仍以 `docs/adr/` 下的 ADR 为准，不重复 ADR 全文。

## 4. 状态维护

- **handoff 维护 Deferred 清单**：在 `docs/development/handoff.md` 中集中维护「Deferred Items」列表，每条标注来源故事与状态（已修复 / 待处理 / 已拒绝），避免后续会话重新扫描各 plan 文件汇总。
- **handoff 顶部声明**：本文件效率约定的引用放在 handoff.md 顶部，后续会话优先阅读 handoff 而非本文件全文。
