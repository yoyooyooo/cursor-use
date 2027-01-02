# CLI 契约

适用于 cursor-use `0.9.x`。实现与参数由 [src/host/cli.ts](../../src/host/cli.ts) 和 `--help` 提供，业务行为由[产品范围](../product/scope.md)与[领域模型](../ssot/domain-model.md)约束。此处只描述已经实现的命令；早期真实验收见[0.2 证据](../evidence/2026-09-19-cloud-v02.md)。

## 调用与输出

构建后通过 `bun dist/main.js` 执行，本地 `bun link` 或 `bun build --compile` 后可用 `cursor-use`。业务输出始终是 JSON，`--json` 是可选兼容标志。帮助、版本、`--completions <bash|zsh|fish|powershell>` 静态补全脚本以及未传 `--json` 的 `skill` / `skill --path` 保持纯文本。在 `vm exec` 与 `vm cluster exec` 等带可变位置参数的命令中，若位置参数前紧跟布尔开关（如 `--stdin`），应使用 `--` 显式分隔后续命令参数（如 `vm exec --stdin -- cmd ...`）。

成功写 stdout，退出码 0。错误写 stderr，退出码 1。根据 `error.code` 判断恢复动作，不解析人类消息文本。成功 envelope 为 `{ok:true,data:...}`，错误为 `{ok:false,error:{code,message,status?,uncertain?,providerCode?,retryAfterSeconds?,providerRequestId?,nextStep?,details?}}`。`providerCode`、`retryAfterSeconds` 和 `providerRequestId` 是提供方机器错误码、建议等待秒数和 HTTP 追踪标识，不是本地 request ID。`nextStep` 是稳定的机器后续动作，例如忙碌续派的 `wait-then-new-request-id`。

普通命令只输出一个 JSON 结果，不混入日志。`runs wait` 到终态或本地超时后返回；`runs stream` 是下文单独定义的 JSONL 事件通道。查询成功不代表任务成功，尤其要检查 result 查询里的 executionSucceeded、taskAccepted 和 emptyResult。

## 已实现命令

| 命令 | 主要参数 | 行为 |
| --- | --- | --- |
| skill | 可选 --path、--install、--uninstall、--dest、--force、--json | 输出或安装随当前 CLI 二进制内嵌的同版 `SKILL.md`（对非受管目录或外部软链默认保护不覆盖） |
| capabilities | 无 | 离线报告本版本的实现与缺口 |
| doctor | 无 | 只读核验 API Key 身份、运行时与能力 |
| models / repos | 无 | 读取账号模型或可访问 GitHub 仓库 |
| run | 目标、prompt、--request-id，可选 --pull-artifacts、--archive-on-finish | 一体式幂等发车/续等、非空结果门禁、拉取全部产物并可选完活软归档 |
| vm up | 目标或 --name/--agent-id/--request-id，可选 --label、--ttl、--timeout（默认 360s，最高 900s）、--verify-agent、--ssh-user、--tailscale-tag、--delegate-pool、--delegate-hard-ttl（最短 60s，默认 24h）、--max-hours、--no-auto-pin、--rollover-after、--caller-key-label、--caller-key-ttl、--caller-key-helper | 创建、唤醒或零 Token 热顺延租约锁定的 Linux/macOS 云端 VM；`--delegate-pool` 仅 Linux 主机且默认自动 pin；传入 `--caller-key-label` 时在 `vm up` 返回前铸造并安装调用方密钥 |
| vm list | 可选 --name、--label、--concurrency、--tailscale-tag、--ssh-user、--all | 基于 Tailscale Tag 与有界并发多候选用户 SSH 探测零密钥跨机器发现在线云端 VM、逻辑名、标签与四档冻结置信度 |
| vm exec | 可选 --lease-id/--name/--agent-id/--request-id、--cwd、--detach、--stdin/--stdin-file、--release，`-- <cmd...>` 或 `--command` | 走 Tailscale SSH 零 Token 远程执行命令（传入 `--lease-id` 时在本地强制校验租约仍 `ACTIVE` 防越权串台，且默认进入租约隔离 `workDir`；支持 `--detach` 后台脱钩返回 `remotePid` 及最大 16 MiB 标准输入流透传免落盘），附带 120s 滑动租约续期协程 |
| vm push / vm pull | `<src> <dst>`，可选 --lease-id/--name/--agent-id/--request-id、--delete | 支持 `--lease-id` 本地租约栅栏校验；`vm push` 走 `rsync --partial`（瞬态错误最多 3 次自动重试）/scp（需 SSH）；`vm pull` 走 rsync/scp，无 SSH 时支持拉取 `/opt/cursor/artifacts/*` S3 产物 |
| vm ssh | 可选 --lease-id/--name/--agent-id/--request-id、--print | 支持 `--lease-id` 本地租约栅栏校验；交互式接入 Tailscale SSH（带滑动续租）或输出连接元数据 JSON |
| vm down | 可选 --lease-id/--name/--agent-id/--request-id、--keep-warm、--pull-artifacts、--require-finished-artifacts、--wait-timeout（最高 1800s）、--archive | 默认删除租约锁令 Run 自然结束、回写算力遥测、可选校验终态非空 S3 产物或拉取产物并归档；传入 `--keep-warm <dur>` 时执行强制用户态复位并将干净 `RUNNING` VM 同构登记入 `IDLE_WARM` 温池供跨项目复用 |
| vm pin / vm unpin | 可选 --name/--agent-id/--request-id，pin 支持 --ttl、--max-hours、--rollover-after、--rollover-jitter；unpin 支持 --all | 在本地 SQLite `vm_pins` 表登记或解除跨天托管保活策略（自动计算确定性错峰换班偏移防惊群） |
| vm reconcile | 可选 --name/--agent-id、--rollover-after、--extend-below、--concurrency、--verify-agent、--dry-run | 有界并发幂等托管巡检：0-pin 零网络短路、`IDLE` 幻影租约热窗口自愈、0-Token SSH 热续租、错峰 23.5h 无缝换班接力与意外冻结唤醒 |
| vm cluster up | 目标、--prefix、--count，可选 --concurrency、--allow-partial、--pin、--label、--request-id | 有界并发批量拉起或复用 `<prefix>-01..NN` 命名集群，支持 `--allow-partial` 触及配额上限优雅收敛 |
| vm cluster exec | --prefix 或 --label，`-- <cmd...>` 或 `--command`，可选 --concurrency、--cwd、--stdin/--stdin-file | 零密钥单次扫描并对所有分片并发执行 SSH 命令（支持将最大 16 MiB 标准输入广播透传至各分片），自动注入 `CURSOR_VM_SHARD_*` 与 `CURSOR_VM_PEERS` 拓扑变量 |
| vm cluster down | --prefix 或 --label，可选 --archive、--concurrency、--allow-partial | 并发释放集群所有分片租约、自动解除 pin 并可选软归档，确保零孤儿残留 |
| agents list | --limit, --cursor, --all, --max-pages, --exclude-archived, --pr-url | 有界分页和提供方过滤 |
| agents show | --agent-id | 读取 Agent，包含服务端返回的环境和查看入口 |
| agents result | --agent-id, 可选 --run-id | 汇总 Agent、Run、usage 和 Agent 级产物；`emptyResult` 在 result 文本为 null 或空白时为 true；任一查询失败都不伪造完整结果 |
| agents launch | 目标、prompt、--request-id | 保存回执后创建付费 Agent 和首个 Run |
| agents follow-up | --agent-id、prompt、--request-id，可选 --wait | 在原 Agent 创建付费 Run。忙碌时从不排队；`--wait` 等到空闲后再 POST 一次 |
| agents steer | --agent-id、prompt、--request-id | 向活跃或待命 Agent 注入 `delivery=steer` 指令并落本地回执 |
| agents archive / unarchive | --agent-id | 幂等软归档或恢复 Agent |
| agents delete | --agent-id, --confirm | 永久删除 Agent、会话记录及产物（必须显式传 `--confirm`） |
| agents stream | --agent-id, --after-event/--cursor, --timeout, --reconnects | 订阅跨所有 Run 的 Agent 级 SSE 实时事件流 |
| agents usage | --agent-id, 可选 --run-id | 读取 Agent 或指定 Run 的官方 v1 用量与费用明细 |
| agents reconcile | --request-id | 回查创建结果，不再次派发 |
| runs list | --agent-id, --limit, --cursor, --all, --max-pages | 有界 Run 分页 |
| runs show | --agent-id, --run-id | 读取指定 Run |
| runs wait | --agent-id, --run-id, --timeout, --interval | 轮询指定 Run，超时不取消云端任务 |
| runs cancel | --agent-id, --run-id | 请求取消，不自动创建替代 Run |
| runs stream | --agent-id, --run-id, --after-event/--cursor, --timeout, --reconnects | 消费 SSE，输出 JSONL，断线有限重连 |
| receipts list / show | list 可选 --limit/--state/--operation；show 使用 --request-id | 查询本地回执，不需要 Key |
| receipts bind-run | --request-id, --run-id, --confirm | 人工确认未知提交的 Run 归属；只修改本地回执 |
| envs list | --limit, --cursor, --all, --max-pages, --query, --owner, --named, --repo | 从官方权威 `/v1/environments` 分页读取保存环境 |
| envs show | --name 或 --id | 读取权威环境配置、snapshot `repos` 与当前 `activeBuild` 状态 |
| envs create | --name，可选 --owner，(`--repo` / `--repos-file` / `--no-repos`)，(`--config` / `--config-file` / `--empty-config`)，可选 --dry-run | 通过 `POST /v1/environments` 创建命名环境（同一仓库可挂载多个不同配置的命名环境） |
| envs update | --name 或 --id，可选 --rename、--config/--config-file、--repo/--repos-file、--pull-latest-code、--staleness-hours、--install-timeout-minutes、--dry-run | 通过 `PATCH /v1/environments/{id}` 原子更新配置、多仓列表或 `buildSettings`（同时传入配置与构建参数时自动拆分为两次有序 PATCH） |
| envs delete | --name 或 --id，--confirm | 永久删除保存环境（必须显式传 `--confirm`） |
| envs history | --name 或 --id，可选 --limit、--cursor、--all、--max-pages | 分页读取环境配置变更审计历史 |
| envs builds | --name 或 --id，可选 --cursor、--all、--max-pages | 分页读取环境快照构建记录 |
| envs rebuild | --name 或 --id，可选 --draft、--wait | 触发环境快照重建并可选轮询至构建完成 |
| envs secrets list | --name 或 --id | 读取环境级密钥与环境变量元数据（绝不返回明文值） |
| envs secrets set | --name 或 --id，--secret-name，(`--value-stdin` 或 `--from-env`)，可选 --raw-stdin、--type、--repo、--version-id | 通过标准输入或进程环境变量零命令行参数写入 `runtime_secret` 或 `environment_variable` |
| envs secrets delete | --name 或 --id，--secret-name，可选 --version-id，--confirm | 删除环境密钥或指定版本（必须显式传 `--confirm`） |
| usage | --agent-id, 可选 --run-id | 查询服务端提供的用量及费用信息 |
| stats | --days, 可选 --remote, --limit | 聚合本地回执或远端近期 Agent 的 Token 与费用遥测（含 `overageDetected`） |
| quota | 可选 --reset, --bar, --trip, --cooldown | 读取或重置双低成本额度条断路器（`bar1`/`bar2` 非越级保护）及 `240/min, 4800/hr` 共享令牌桶 |
| artifacts list / url | --agent-id，url 另需 --path | 列出 Agent 产物或获取临时下载 URL |
| artifacts download | --agent-id, --path, --output, --sha256, --max-bytes, --timeout | 下载到新文件，计算并可核对 SHA-256，不覆盖已有文件 |
| artifacts bundle push / pull | push: --src, --dest, --name, --chunk-mb；pull: --agent-id, --name, --dest, --concurrency | 跨平台非压缩 `90 MiB` POSIX USTAR `.tar.partNN` 流式分卷与并发 SHA-256 校验拉取 |
| job submit / status / resume / pull / ls / cancel | submit: 目标, --cmd, 可选 --tier, --push, --chunk-mb, --drain-after, --max-epochs | Exit-0 单回合确定性脱机作业执行器、禁自续链安全窗、同 Agent 受控 `job resume` 与校验后归档拉取 |
| pool acquire / release / status / ls / renew / reconcile / heartbeat / complete | acquire: --env, --quota-lane, --min, --max, --keep-warm, --warm-only, --fresh-cold, --affinity, --purpose, --delegate-pool；release: --slot-id/--agent-id/--lease-id/--owner-id（兼容 `sys-rot:` 位置参数）, --keep-warm, --archive, --wait-artifacts-timeout（最高 1800s）, --require-finished-artifacts；renew: --slot-id/--agent-id/--lease-id, --ttl, --purpose, --recommend-rollover-after；reconcile: --env, --keyless-only, --rotate-after, --dry-run | 双车道（`standard`/`storage`）温池抢锁与宿主机配额单一扣减守恒、先验 Key 且支持 `ARCHIVING`/`ARCHIVE_PENDING` 幂等重入的安全归档释放、`.lock.guard` 双歧零 Token 续租与无钥/有钥池对账 |
| trace | `<selector>`，可选 --limit、--event-type | 按时间顺序读取脱敏后的 `lifecycle_events` 飞行记录 |
| projects list | 无 | 明确返回 UNSUPPORTED，不返回伪造空列表 |

## 创建与续派输入

Prompt 必须从 `--prompt` 与 `--prompt-file` 二选一，非空且不超过 512 KiB。文件必须是常规文件，不接受目录或命名管道；不自动读取当前仓库上下文。

创建目标从 `--env`、`--repo`、`--repos-file` 和 `--scratch` 四选一。repo 限定 GitHub HTTPS URL，不接受用户信息、自定义端口、查询或 fragment。`--ref` 只对单个 --repo 有效，可传明确分支或 SHA，不假设 main；命名环境不与 repo/ref 组合。空字符串不是合法目标，也不会静默回退。prompt 中的 clone URL 不能替换 named environment 的 snapshot 仓库。launch / `agents show` 返回的 `repos` 才是云端实际使用的 git。

`--model` 显式值优先于用户配置。没有 `--model` 时，如果存在 `~/.cursor-use/config.json` 的 `model.id`，CLI 使用该值；两者都没有时才把模型选择交给 Cursor 服务端。`--model-params-file` 显式值优先于配置参数；显式指定另一个 model 时不会继承原配置的 params。

### 用户级配置

CLI 可读取 `~/.cursor-use/config.json`。文件不存在时保持现有默认行为。文件必须是 64 KiB 以内的普通 JSON 文件，顶层支持 `version: 1` 或 `version: 2`（含角色别名 `modelRoles`、`@role` 指针、有序回退数组与 `defaultThinkingLevel`）；损坏、超限、循环引用或多余字段会在派发前返回 `INVALID_CONFIG`，不会静默忽略。

当前支持模型默认值和等待默认值：

```json
{
  "version": 1,
  "model": {
    "id": "example-model",
    "params": [
      { "id": "effort", "value": "xhigh" },
      { "id": "fast", "value": "false" }
    ]
  },
  "wait": {
    "timeoutSeconds": 900,
    "intervalSeconds": 5
  },
  "stream": {
    "timeoutSeconds": 900,
    "reconnects": 3
  }
}
```

配置只保存本地偏好，不保存 `CURSOR_API_KEY`、环境、仓库、request ID 或 SQLite 状态目录。命令行优先于配置，配置优先于内置默认值。配置模型的参数只跟随配置模型；命令行切换模型时必须自行提供适用参数，避免把一个模型的参数错误套到另一个模型。`--dry-run` 会读取并校验配置，但仍不读 Key、不访问远端、不创建回执。

示例中的模型值只是格式示例，实际模型和参数必须先通过当前账号的 `models` 目录确认。

可选 `--mode` 为 agent 或 plan，`--name` 长度 1-100，`--auto-pr` 显式允许自动 PR。默认 `autoCreatePR=false`、`workOnCurrentBranch=false`，后者不代表提供方绝不会向新分支推送提交。

`agents follow-up --wait` 使用与 `runs wait` 相同的超时/间隔默认值（配置或 600/5），先等到最新 Run 离开 `CREATING`/`RUNNING`，再 POST 一次。忙碌续派从不排队。未加 `--wait` 时，若最新 Run 仍在执行，CLI 在 POST 前返回 `409`/`providerCode=agent_busy`，`details.followUpQueued=false`，`nextStep=wait-then-new-request-id`，`activeRunId` 与 `activeRunStatus` 指向现有 Run；此时尚未消耗 request ID。若 POST 已发出并被拒绝，回执为 `rejected`，必须换新 request ID，不得用同一 ID 静默重试。

两个 JSON 输入文件最多 64 KiB，拒绝未声明字段。repos-file 为 1-20 个仓库，顺序决定主仓库，不能重复：

```json
[
  { "url": "https://github.com/example/one", "startingRef": "release" },
  { "url": "https://github.com/example/two" }
]
```

model-params-file 是最多 30 个唯一参数的数组，value 必须是目录返回的字符串，不把 true 布尔值当作 "true" 字符串。有效模型可以来自 `--model` 或 config.json：

```json
[{ "id": "fast", "value": "false" }]
```

`--dry-run` 只做本地校验，输出规范化选项、prompt 字节数和哈希，不输出正文，不读 Key、不访问远端，也不创建回执。remoteValidated=false 表示环境、仓库访问和模型目录尚未远端验证。针对 `--env` 的 dry-run 带有 `git`：`reposProvenance=unavailable`、`promptDoesNotReplaceSnapshotRepos=true`，并指出应使用 `envs show --observed` 与 launch/`agents show` 的 `repos`。

没有开放 envVars：提供方 beta 可能静默忽略它，且与 client agentId 互斥。也未开放任意 MCP 配置、环境管理或永久删除接口。

`--request-id` 为 1 至 128 个简单标识字符。建议调用方在提交前固定它。省略时 CLI 生成 ID 并写入本地回执，不应在响应丢失后另生成新 ID 重试。

成功的 launch 通常返回 agent、run 和 receipt。相同 request ID 已成功提交时返回 receipt 与 `replayed:true`，不重新发送 POST。调用方以 receipt 中的 Agent/Run ID 为稳定追踪入口，不要求所有成功结果都重复完整提供方对象。

创建响应会核对预期 Agent ID、cloud 环境、仓库顺序与显式 ref，或无仓库目标。回查也沿用这些条件。提交后无法确认目标时保留未知结果和返回标识，不静默改投。

## 回执与恢复

SQLite 保存 request ID、账号、操作类型、请求摘要哈希、Agent/Run ID、状态和时间，不保存 Key 或 prompt 正文。通过事务把 prepared 改为 dispatching，只有取得本地提交权的进程能发 POST。

状态为 prepared、dispatching、submitted、unknown 或 rejected。dispatching 中断后可能已经远端执行，不能当作失败重发。相同 request ID 不允许更换账号或任务内容。

去重范围是同一状态库。不同机器或不同 CURSOR_USE_STATE_DIR 不共享提交权，不得通过换目录或换机器重试未知结果。CLI 没有宣称提供方的重复 POST 本身具有幂等性。

JSON GET 的 5xx 最多自动重试两次；GET 及无请求体幂等生命周期 POST（`/archive`、`/unarchive`、`/cancel`）遭遇 429 时在 `Retry-After <= 30s` 范围内执行最多 4 次有界指数退避重试。其他限流直接返回等待提示。付费创建/续派 POST 绝不自动重试；HTTP 408、5xx 和 agent_id_conflict 也不能当作确定未创建。创建前生成 client agentId，恢复时查询该 ID。

receipt.runAttribution 持续保留 Run 来源：confirmed 是创建/续派响应确认，latest-observed 只是回查时看到的最新 Run，operator-selected 是人工指定。旧回执缺失该字段时不补造证明。晚到的超时或较弱观察不能覆盖已提交回执；较晚的确切响应可以纠正此前的观察归属。

bind-run 必须有 --confirm，只用于 unknown/dispatching 或 latest-observed 回执；会验证当前账号、Agent/Run 配对，并拒绝把 baselineRunId 当成未知续派的新 Run。它不证明服务端幂等，也不发送云任务。

`RECEIPT_UPDATE_FAILED` 表示服务端已接受，但本地更新失败；错误保留远端 IDs。原生 provider 的 git 分支快照属于 Agent，不是可靠的单 Run 归因。

完整异常操作步骤见[请求恢复](../runbook/request-recovery.md)。

## 范围与限制

`runs wait` 默认从 `~/.cursor-use/config.json` 的 `wait.timeoutSeconds` 和 `wait.intervalSeconds` 读取，未配置时分别为 600 秒和 5 秒；最长 3600 秒，间隔默认限制在实现允许范围内。`runs stream` 同理读取 `stream.timeoutSeconds` 和 `stream.reconnects`，未配置时分别为 600 秒和 3 次。命令行显式参数优先。

Agent/Run 单页 limit 默认 20、范围 1-100。--all 才会自动翻页，max-pages 默认 10、范围 1-100；触及上限返回 truncated=true、nextCursor 和 complete=false。重复 cursor 是协议错误，跨页相同 ID 保留首次记录。complete 仅在无起始 cursor 且读到最后一页时成立，snapshot=false 表示不是原子时间点快照。后续页失败时错误保留已读部分，不返回伪造空列表。

环境观察扫描明确选择的 Agent 页，以最多 4 个并发请求补详情，并带上该 Agent 上看到的 `repos[]`。即使读完所有 Agent，也不能证明得到所有保存环境，所以 envs 的 complete 始终为 false，`catalogAvailable` 始终为 false。原生 Projects 和全量环境配置仍未支持。

凭据仅从 `CURSOR_API_KEY` 读取。API host 固定为 api.cursor.com，拒绝重定向，没有任意 base URL 参数。仓库目录限额严格，repos 只应按需调用，不作为轮询接口。

## 事件流

runs stream 默认最长 600 秒、最多 3600 秒，断线最多重连 3 次，可用 --reconnects 设置 0-10。每个事件一行：

```json
{"ok":true,"type":"event","agentId":"bc-example","runId":"run-example","event":"assistant","id":"opaque-id","data":{"text":"delta"}}
```

成功结束后另输出普通 `{ok:true,data:...}` 汇总，包括 status、lastEventId、events、connections、historyComplete、retentionSeconds、taskAccepted。失败写 stderr 并非零退出，之前已输出的事件不会撤回。消费管道必须检查 CLI 退出码，不能只看下游工具是否成功。

- --after-event 使用不解析的 opaque ID，通过 Last-Event-ID 续读。进程内重连使用最后成功交给输出通道的 ID；跨进程由调用方保留该 ID，不使用多个消费者共享的全局游标。
- 交付不是 exactly-once；重连会再次收到无 ID 的 status。result 和 done 可能共享 ID，不能仅按 ID 丢弃事件。
- assistant/tool_call 等简化事件与 interaction_update 是重复的信息投影。应用选择其中一组消费，不重复拼接两者。
- 410 表示历史过期：输出明确的 snapshot，并查询 Run 终态；historyComplete=false，不伪造重放历史。仍在运行时报告 STREAM_EXPIRED，改用 show/wait。
- error 事件、错配 Run、错误 JSON、未知终态都明确失败。事件最多 1 MiB，单连接接收最多 64 MiB；超限不会继续无限缓冲。
- WAIT_TIMEOUT 只停止本地流消费，错误带 lastEventId，不取消云任务。输出到 OS 不等于下游已经处理，需要下游自行维护业务确认。

## 下载与结果验收

artifacts download 必须显式给 --output，父目录必须已存在。默认上限 64 MiB，可用 --max-bytes 调整至最多 2 GiB（`2147483648` 字节，流式落盘不占内存）；timeout 默认 120 秒、最多 3600 秒。--sha256 可指定预期摘要。

下载只接受文档或实测确认的 cloud-agent-artifacts / agent-stores S3 HTTPS 主机及对应 S3 path-style URL，不发送 API Authorization、Cookie 或 referrer，不跟随重定向。成功返回本地绝对路径、字节数和 SHA-256，不输出临时签名 URL。

使用独占创建和 0600 权限，不覆盖已有文件或符号链接。失败可能保留未验证或部分写入的文件，并在错误 details 中给出位置和已记录字节数。不会自动删除、覆盖或盲目续写；需要重试时使用新路径，旧文件按废纸篓策略处理。

对于大于单文件传输阈值的大目录或媒体归档，`artifacts bundle push` 在云端以流式非压缩 POSIX USTAR/PAX 格式切分为默认 `90 MiB` 的 `<name>.tar.partNN` 分片并最后原子写入 `<name>.bundle.json` 提交清单（自动过滤 macOS `._*` 与 `.DS_Store` 元数据）；`artifacts bundle pull` 在客户端默认以 `512 MiB` 单片上限、`900s` 超时与有界并发拉取分片，执行分片级与整包级双重 `SHA-256` 校验后解压，并通过 `Effect.ensuring` 保证清理 `.dl-*` 暂存目录。

`cursor-use quota` 在本地状态库维护双低成本额度条（`bar1` 与 `bar2`）断路器冷却态与跨进程共享令牌桶（默认 `240 req/min`、`4,800 req/hr`）；显式指定 `--tier cheap` / `--tier tiny`（或 `@cheap` / `@tiny`）时严禁越级回退至高价 `@worker` 模型，额度耗尽时返回 `QUOTA_EXHAUSTED`（静态模型冲突则返回不可重试的 `TIER_ESCALATION_BLOCKED`）。所有 `stderr` 错误统一携带 `schema: "v1"`、`error.retryable` 与 `hints`（可恢复场景按需附带可选字段 `nextCommand` 与 `pollAfterSec`）。

agents result 省略 --run-id 时选择 latestRunId，并标为 latest-observed；它不代表首轮。artifact 和 git 信息属于 Agent，不能冒称某个 Run 的独立产物或提交。`emptyResult` 在 `result` 为 null 或空白文本时为 true；`ok:true` 且 `FINISHED` 并不表示任务已被接受。最终业务验收仍由调用方根据要求完成。

## 0.9.0 扩展契约

- 远端控制面转发：支持 `--host ssh://[user@]host[:port]`、`CURSOR_USE_HOST` 与 `config.json` 的 `host` 字段，优先级为 `--local > --host > CURSOR_USE_HOST > config.host > 本地`。转发时自动流式透传 `--prompt-file`，并对 `job submit --push` / `job pull --out` 使用临时中转目录并在结束时清理。
- 热池委托 RPC：`cursor-use pool serve` 通过 stdio JSON-RPC 提供 `acquire/release/status/ls/heartbeat/renew/complete`。`--delegate-pool` 仅允许 Linux 主机、深度为 1，并默认自动 pin。子进程每次读取 `pool-delegation.env`，反向桥自愈后无需重启。`pool renew` 推进租约并在 22h 给出换班提示。
- 脏工作树守卫与持久化暂存：`vm down --archive` 检测未提交修改与未推送提交（含无远端 `git init` 仓库）并抛出 `VM_DIRTY_WORKTREE`；传入 `--save-bundle <dir>` 可导出可克隆的 `.bundle`、补丁与未提交文件归档。`job.ts` 将暂存目录持久化至 `$HOME/.cursor-use-jobs/$JOB_ID/stage`，打包失败时保留原文件并在 `job_result.json` 记录 `hasBundle: false` 与 `bundleError`。
- 三系统 Windows 快速失败：识别 `parsedConfiguration.platform: "windows"`（`inboundSsh: false`）后，`pool acquire`、`vm ssh`、`vm exec`、`vm push` 与 `job submit --push` 确定性返回 `UNSUPPORTED` 与 `nextCommand`。瞬态 `GET` `NETWORK_ERROR` 自动重试 2 次，`POST` 零重试。
- 人性化时长与分节 Skill：时长参数支持 `30m`、`2h`、`23h30m`、`3d` 与整数秒；`config.json` 支持 `quota.pools` 自定义分池规则；`cursor-use skill --section <vm-pool|jobs-artifacts|envs-models|recovery|all>` 按需输出精简手册（主文件 `SKILL.md <= 8000` 字节）。
