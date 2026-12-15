# 变更记录

[English](./CHANGELOG.md) | [中文](./CHANGELOG.zh-CN.md)

本文件记录公开版本的重要变化。未发布内容放在 `Unreleased`，版本号遵循 Semantic Versioning。

## Unreleased

## 0.5.1 - 2026-12-15

- 新增 `cursor-use skill`（`--path`、`--install`、`--uninstall`、`--dest`、`--force`、`--json`），在编译期将 `skills/cursor-use/SKILL.md` 直接内嵌进 `dist/main.js` 与 `bun build --compile` 单文件二进制中，并对非受管目录或外部技能管理器软链提供默认防覆盖保护（`SKILL_DEST_EXISTS` / `SKILL_NOT_MANAGED`）。
- 升级 `skills/cursor-use/SKILL.md`：明确区分需 `CURSOR_API_KEY` 的控制面宿主与零密钥无状态 Tailnet 数据面宿主（`vm list/exec/push/pull/ssh`），补齐多 VM 并发命名集群与内网免参 SSH/`rsync` 协同范式，并清理公开文档中的私网服务名。

## 0.5.0 - 2026-12-15

- 新增跨休眠与换 IP 的持久化身份命名（`--name`、`--label key=val` 原子双写 `~/.cursor-use-vm.json` `0600`），覆盖全部 10 个 `vm` 子命令并提供 `DUPLICATE_VM_NAME` / `AMBIGUOUS_VM_NAME` fail-closed 保护，同时实现 `WAITING_FOR_BACKGROUND_WORK` 24h 零额外 Turn 守锁。
- `vm list` 新增四档确定性冻结置信度预测（`LOCKED` / `LEASE_EXPIRING` / `HOT_IDLE` / `FREEZE_IMMINENT`），并新增 `vm pin`、`vm unpin`、`vm reconcile` 托管保活状态机（0-pin 零网络短路与 23.5h 无缝热换班接力）。

## 0.4.0 - 2026-12-14

- 新增 `cursor-use vm` 命令组（`up`、`list`、`exec`、`push`、`pull`、`ssh`、`down`），提供租约保活热云主机闭环：
  - `vm up` 三合一幂等确保云端 VM 在线并锁定租约（防 15 分钟 Firecracker 冻结）：新建默认优先选用 `@flash`，对已锁定可达 VM 走 SSH 在 0.2s 内零 Token 热顺延，对休眠或已归档 VM 自动解档并 `follow-up` 唤醒重锁；自动探测本地 Tailscale SSH / `rsync` 可达性，无 Tailscale 环境平滑降级为 `control-plane-only`。
  - `vm list` 支持基于 `vm.tailscaleTag`（`tailscale status --json`）的无状态跨机器在线发现与并发 SSH 租约探测，跨宿主机实时展示剩余秒数与 `agentId` / `requestId`。
  - `vm exec`、`vm push`、`vm pull`、`vm ssh`、`vm down` 在唯一在线 VM 场景下支持省略 ID 自动选中（多台在线时严格返回 `AMBIGUOUS_VM` 拒绝盲猜），并在执行命令或交互 SSH 期间自动每 120s 滑动续期（`max(current, now + 600)`）。
- 新增 `agents delete --agent-id <id> --confirm`、跨 Run 实时流 `agents stream --agent-id <id>` 与 `agents usage --agent-id <id> [--run-id <id>]`。
- `receipts list` 新增 `--limit`、`--state`、`--operation` 过滤；`runs stream` 与 `agents stream` 支持 `--cursor` 作为 `--after-event` 别名。

## 0.3.0 - 2026-12-14

- 新增 `cursor-use run` 一体式批处理原语：幂等发车/续接、`runs wait`、`--pull-artifacts` 自动拉取校验、`EMPTY_RESULT` 空结果拦截与 `--archive-on-finish` 自动软归档。
- 支持 `WAITING_FOR_BACKGROUND_WORK` 活跃运行态，修复 `--scratch` 在服务端省略 `agent.repos` 时的校验误报。
- `~/.cursor-use/config.json` 支持 `version: 2` OMP 同构 `modelRoles`（`@role` 指针、有序回退数组、`defaultThinkingLevel` 与 `:<level>[:fast|slow]` 自动变体匹配）。
- 新增 `--pr` PR 靶向、带主干保护（拒绝 `main`/`master`）的 `--push-to-ref`、`--skip-reviewer-request`、`agents steer` 运行中纠偏与 `agents archive` / `unarchive`。
- `envs list` / `envs show` / `envs rebuild` 全面切换至官方权威 `/v1/environments` 与 `/builds` 接口。
- 本地回执自动记录 Token 与费用遥测（`rawCostCents`、`chargedCents`），新增 `cursor-use stats [--remote]` 算力统计。

## 0.2.3 - 2026-09-21

- 忙碌续派明确从不排队：`agents follow-up --wait` 等到空闲后再 POST 一次；`409 agent_busy` JSON 带 `activeRunId`、`nextStep=wait-then-new-request-id`。
- 增加 `envs show --name`；`--observed` 与 `envs list` 可显示 last-seen snapshot `repos[]`。公开 v1 没有环境 catalog，`--env` 仍不与 `--repo`/`--ref` 组合。
- `--env` dry-run 输出 `git` 约束：prompt 不能替换 snapshot 仓库，launch/`agents show` 的 `repos` 才是云端 git。
- `agents result` 增加 `emptyResult`；`FINISHED` 且 result 为空不再被包装器误当成已验收。
- 变更记录拆成英文 `CHANGELOG.md` 和中文 `CHANGELOG.zh-CN.md`，与 README 一致。

## 0.2.2 - 2026-09-20

- 发布包用 Bun 打 tarball，再交给 npm 发布，避免 `catalog:` 进入 registry。
- 后续版本通过 GitHub Actions Trusted Publishing 发版。
- 面向用户的双语 README 和英文 skill。

## 0.2.1 - 2026-09-20

- 增加用户级配置 `~/.cursor-use/config.json`。
- 支持模型、等待和 SSE 流默认值，并严格拒绝损坏或未知字段。
- 保持命令行显式参数优先于用户配置。
- 完善配置相关测试和 CLI dry-run 验证。

## 0.2.0 - 2026-09-19

- 增加 SSE 流、有限重连、事件续读和历史过期快照。
- 增加安全产物下载、大小限制、主机白名单和 SHA-256 校验。
- 增加有界分页、scratch、plan、多仓库、明确 ref 和模型参数。
- 增加结果汇总、Run 归属和未知结果恢复保护。

## 0.1.0 - 2026-09-19

- 建立官方 Cursor Cloud Agents v1 REST CLI。
- 增加 SQLite 回执、Agent/Run 查询、续派、等待、取消和 usage 查询。
- 增加外部 Agent skill 和基础真实云端验收。
