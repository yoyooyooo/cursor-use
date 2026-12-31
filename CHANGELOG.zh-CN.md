# 变更记录

[English](./CHANGELOG.md) | [中文](./CHANGELOG.zh-CN.md)

本文件记录公开版本的重要变化。未发布内容放在 `Unreleased`，版本号遵循 Semantic Versioning。

## Unreleased

- `src/workflows/job.ts`：Windows 单轮批处理包装器在落盘 `workload.ps1` 时改为写入带 UTF-8 BOM 的 `System.Text.UTF8Encoding($true)`，确保 Windows PowerShell 5.1（`powershell.exe -File`）按 UTF-8 解析 `--cmd` 中的多字节字符（如 `—` 或中文字符）而不再回退至系统 ANSI / Windows-1252 触发引号误闭合解析崩溃，同时保持 `job_result.json` 与 `bundle_push.py` 为无 BOM UTF-8。

## 0.12.1 - 2026-12-27

- `actions/burst`：在 `cargo_burst.py` 中对大体积（`>= 64 MiB`）Slot-0 本地测试二进制施加并发信号量限流以消除冷编译落盘期多引擎并发抢核抖动，对本地并发波次中失败的测试单元执行单次独占隔离复核重试（无损区分并发资源抖动与真实确定性故障），并在任一目标失败时仍将已通过目标的实测耗时持久化写入 `$CURSOR_BURST_SLOT_CACHE/cargo-burst-ledger.json`。

## 0.12.0 - 2026-12-27

- `actions/burst`：新增热池贪婪并发利用策略（`warm-utilization: greedy | sla`，默认 `greedy`），使 `sharding: auto` 在温池已有空闲 `HOT_IDLE` 机器时无需人为调低 `target-duration-sec` 即可按实际批次并行度贪婪吃满零冷启热机，同时让 `target-duration-sec` 严格回归冷启动扩容（`wave2Count`）的净收益判定；内置基于历史耗时与二进制体积的零白名单通用 Rust/Cargo 自动 ROI 测试分片引擎（`actions/burst/cargo_burst.py`，以工作区外 `$CURSOR_BURST_CARGO_HELPER`、`$CURSOR_BURST_DYNAMIC_SHARDS_FILE` 与 `$CURSOR_BURST_PRIOR_TIMINGS_FILE` 自动下发），跨 CI 运行与跨 VM 轮换持久化每个测试产物的 `(ewmaSlotCostSec, rawBytes, strippedBytes, testCount)` 账本，自动模拟 Slot-0 多核 LPT 完工时间与 `strip --strip-unneeded` + `zstd` 归档传输成本的盈亏平衡点，将大体积中短耗时二进制留在 Slot-0 本地并发执行，并将净收益为正的重测试二进制自动拆分为 `1..N` 份 `--exact` 取模跨机分片（`rust-test:*`）。

## 0.11.5 - 2026-12-27

- `src/modules/pool/service.ts` 与 `actions/burst`：阻止 Tailscale 被动发现在未经显式入池的情况下将用户自定义命名的交互式开发机（非 `pool-*` 前缀的 `vm up --name <custom>` 实例）卷入共享温池账本，并在 `reapInline` 中自动将历史遗留的非 `pool-*` 无租约记录迁出为 `ARCHIVED`（不触碰原开发机工作区）；在 `actions/burst` 新增坏机瞬败熔断隔离机制（当多机池中某台辅机首批次在 `<2s` 内瞬败且此前零通过记录时，立即以 `keepWarm: "0s"` 隔离淘汰该槽位并将分片重排至健康节点，杜绝单台失配机器吸干共享工作窃取队列）。

## 0.11.4 - 2026-12-27

- `actions/burst`：在启用 `canonical-build-slot` 时为 `prepare-cmd` 注入受 `0700` 与 `flock` 保护的工作区外持久化缓存目录 `CURSOR_BURST_SLOT_CACHE`（`/tmp/<slug>-build-slot-<uid>/cache`），使 `CARGO_TARGET_DIR` / `.fingerprint` / `build.rs` 等增量编译产物跨 CI 运行常驻保留且完全不进入跨机广播归档；在拉取与分发 `prepare-cmd` 产物包时自动协商多线程 `zstd -1 -T0` 流式压缩（基于文件魔数自动识别 `zstd` / `gzip` 并在缺失 `zstd` 时无损回退 `gzip`）；在从 Slot-0 拉取产物包的同时并发预热辅分片机 SSH `ControlMaster` 复用连接与工作目录；并在多批次队列下启用零屏障流式开跑（Slot-0 在拉包结束瞬间立即抢跑首个最重分片，各辅机解压完成即刻独立入列窃取分片）。

## 0.11.3 - 2026-12-27

- `src/modules/pool/service.ts` 与 `src/modules/vm/service.ts`：彻底封死 `HOT_IDLE` / `IDLE_WARM` 槽位在超过 `vmLeaseExpiresAtMs` 后的 15m–31m 平台冻结临界窗口（结合 `POOL_HOLD_SAFETY_MARGIN_MS = 15s` 账本安全余量与远端 `/tmp/cursor-use-lease.expires` 的 `HOLD_EXTENDED` / `HOLD_EXPIRED` / `HOLD_ABSENT` 实盘核验），拒绝仅凭裸 SSH 探活直接下发无锁临界 VM，自动走 `vmUp`（含 `verifyAgent: true` 零 Token 续期快路径与 `waitForUnleasedWindDown: true` 收尾平滑等待）重新建立保活租约并重置运行纪元；同时在 `pool release` 确认 `HOLD_CONFIRMED` / `HOLD_MISSING` 时精确写回 `vmLeaseExpiresAtMs`，在候选打分中让有效持锁热槽严格优先于过租约临界槽，并在 `pool status` / `pool ls` 活体探测前先行回收已过期租约。

## 0.11.2 - 2026-12-27

- `src/modules/pool/service.ts`：并发唤醒与校验已认领的 `FROZEN`/温热槽位（`concurrency: 6`），对无法唤醒的失效休眠槽位执行单槽故障隔离与自动归档（不拖垮 `--min < --max` 弹性获取批次），休眠同分槽位按最近探测活跃时间倒序择优，并在 `reapInline` 中自动归档失活超过 24 小时的过期槽位。

## 0.11.1 - 2026-12-27

- `actions/burst`：兼容滚动升级期间旧版 UDS 温池 Broker 对 `affinity` 字段返回的 `UNKNOWN_FIELD` 错误码并自动无损回退。

## 0.11.0 - 2026-12-27

- 温池僵尸热槽自动降温、历史归档自动清理、失联隔离降级与仓库软亲和（`src/modules/pool/`）：`reapInline` 自动将无租约且超过 30 分钟未探测续温的 `HOT_IDLE` / `IDLE_WARM` 槽位降级为 `FROZEN`，并自动回收超过 72 小时的历史 `ARCHIVED` / `DEAD` 槽位记录；`pool release --keep-warm 0s --allow-dirty` 在目标 VM SSH 失联时安全将其降级为 `FROZEN`（`reason = "quarantined"`）防止假热回流；`pool acquire --affinity <key>` 支持按仓库标签对携带本地磁盘缓存的热槽（`+45` 分）与休眠槽执行无阻塞软亲和加权。
- 正式发布 `actions/burst`（`yoyooyooo/cursor-use/actions/burst@v0.11`）零密钥自适应多 VM 工作窃取 CI 分片 Action：支持 `prepare-cmd` 编译完成后延迟租用辅分片机（消除编译期辅机空转占槽）、跨 `actions/checkout` `clean: true` 的工作区外持久化 EWMA 耗时账本、`exclude-git` 源码包瘦身与 Git 元数据环境变量透传、内置 `canonical-build-slot`（`0700` `flock` + `O(1)` 原子目录切换）与 `sccache-webdav-port`（`127.0.0.1` SSH `-R` 二级共享编译缓存），以及失败分片在日志最末尾与 `$GITHUB_STEP_SUMMARY` 的错误堆栈集中重放。

## 0.10.0 - 2026-12-21

- 全仓零裸墙钟与零裸定时器收口（`effect@4.2.1`）：清除 `src/modules/bridge/delegation.ts`、`test/pool-delegation.test.ts` 与 `verify-cursor-use` 中全部裸 `setTimeout` / `clearTimeout` / `socket.setTimeout` / `Bun.sleepSync`（全面收编为 `Effect.callback` + `Effect.timeoutOrElse`、`Effect.sleep` 及 `FiberMap` 托管的空闲套接字生命周期），通过 `src/kernel/clock.ts` 将 `src/` 内全部 45 处 `Date.now()` 与 18 处无参 `new Date()` 统一收编至 Effect `Clock`，并在 `test/architecture-dag.test.ts` 固化零裸定时器与零裸墙钟静态架构门禁。
- 环境变量配置、机密类型级脱敏、可观测追踪与确定性测试时钟原生化（`effect@4.2.1`）：新增 `src/platform/env-config.ts` 基于 `Config` + `ConfigProvider` 统一收编 `CURSOR_API_KEY`、`CURSOR_USE_POOL_TOKEN` 及 `CURSOR_USE_*` 环境变量解析与有界校验，将 API 密钥、委托令牌及 `mk_ephem_*` 内存脉冲令牌全面封装为 `Redacted.Redacted<string>`（并在 SSH `stdin` 注入完成后立即执行 `Redacted.wipeUnsafe` 内存擦除），为核心工作流与模块入口统一标注 `Effect.fn("module.operation")` 分层追踪 Span，并将轮询/退避等待单测迁移至 `effect/testing` `TestClock` 确定性虚拟时钟。
- 状态存储、SQLite 资源门禁与温池结构化并发原生化（`effect@4.2.1`）：新增 `StateDb`（`src/platform/sqlite.ts`）统一托管 `bun:sqlite` WAL/PRAGMA、单次 schema 迁移、进程内 `Semaphore` 写串行与跨进程 `LOCAL_STORE_BUSY` 重试，在 `src/host/layers.ts` 提供统一 `RuntimeLiveLayer` 与纯内存 `:memory:` / 隔离目录 `makeRuntimeTestLayer`（涵盖 `IdGen`、`TraceStore`、`ReceiptStore`、`QuotaStore`、`PoolStore`、`PoolDelegationStore`、`JobStore`、`PoolBridgeRegistry`），以 `Semaphore` 与 `Effect.uninterruptibleMask` 收编 `vm reconcile` 有界并发、换班与 `cascade_reap` 收束，以 `SynchronizedRef` + `Effect.onExit` 保障 Fiber 中断时原子回滚温池租约与 `tier_preempted_by_high` 抢占标记，并以 `Scope` + `Latch` + `FiberMap.makeRuntime` 托管反向桥看门狗与入站 RPC Fiber。
- 将 HTTP 传输、SSE/NDJSON 流式管道与子进程托管收编至 `effect@4.2.1` 原生原语（`effect/http` `HttpClient.withScope` + `FetchHttpClient` + 严守付费 POST 零重试红线的声明式 `Schedule`、`effect/encoding` `Sse` / `Ndjson` 有界流式编解码，以及 `effect/process` `ChildProcess` + `ChildProcessSpawner` 作用域化子进程生命周期与 Fiber 中断阶梯清理）。
- 将 `src/host/cli` 深度原生化为 `effect/cli` 4.2.1 声明式组合子架构（`Flag.Literals` 封闭枚举、有界整数/人性化时长/受限文件与 JSON Flag 组合子、`Flag.withAlias` 与 `Command.withAlias("ls")`、`CURSOR_USE_COMPACT` / `CURSOR_USE_HOST` / `CURSOR_USE_POOL_ENDPOINT` 的 `Flag.withFallbackConfig`、`GlobalFlag.Setting` 与 `--completions <shell>`、`CommandSpec` 技能零漂移契约自省以及基于 `Command.runWith` + `Stdio.layerTest` 的进程内快速单测）。
- 将 `src/` 重组为严格五层单向无环依赖拓扑（`host -> workflows -> modules -> platform -> kernel`），彻底破除 `operations <-> pool <-> vm <-> run-task` 循环依赖簇并新增 `test/architecture-dag.test.ts` 架构门禁单测。
- 将 `effect`、`@effect/platform-bun` 与 `@effect/platform-node-shared` 升级至稳定版 `4.2.1`（收敛至 `effect/cli` 与 `CliOutput.Presenter`、`effect/encoding` `Sse`、`Schema.StructWithRest` 前向兼容响应解码，并同步零外部依赖核心下的 `THIRD_PARTY_NOTICES.md`）。
- 委托级联回收静态引用 `poolComplete`，使 `bun build --compile` 独立二进制能够解除父级 pin、释放子租约并写入 `cascade_reap`，不再因 `/$bunfs` 内无法加载 `pool.ts` 而静默漏收。
- `vm down`、`job` 收尾/取消与 `run --delegate-pool` 静态引用 `cascadeRevokeDelegationsForParent`，使编译二进制在吊销父级委托时不再运行时相对导入 `pool.ts` 或 `vm.ts`。
- `pool complete` 与委托吊销回退在释放暖子 VM 租约后清除远端 `$HOME/.cursor-use/lock`，避免下一次 `pool acquire` 被仍未过期的围栏锁拒绝。
- 实机 E2E-B 桥接自愈预算放宽到 75 秒；E2E-E 磁盘扫描改为匹配真实凭据值，并跳过只读技能文档。

## 0.9.4 - 2026-12-20

- 委托池心跳在替换 `/tmp/cursor-use-lease.expires` 之前重新检查 `rollover-in-progress`，避免 60-90 秒压缩换班删除租约文件与正在执行的心跳出现竞态。
- 将仓库内 `verify-cursor-use` 验证套件扩展为 Pstack 六段技能、五份用户视角功能地图、11 个离线 Wire-Twin，以及不写死控制面主机名的可选实机 E2E 驱动。

## 0.9.3 - 2026-12-20

- 在云端 VM 启动委托池心跳守护进程时显式通过 `/bin/sh` 解释执行脚本并补齐用户级 CLI `PATH`，兼容 Linux Firecracker 容器以 `noexec` 挂载 `/dev/shm` 内存盘的场景。
- SSH `-R` 反向桥接隧道保持 `stdin` 管道并在吊销时立即关闭（远端 `cat >/dev/null` 即刻感知 `EOF` 退出），消除远端 `sleep` 残留进程。
- 为 `job submit --wait` 与 `job resume --wait` 增加有界 `FINISHED` 后 S3 产物索引宽限轮询（`1.5s`、`2.5s`、`4s`），吸收跨平台容器退出后数秒内的对象存储入库延迟。

## 0.9.2 - 2026-12-20

- 云端 VM 内委托池心跳守护进程改用 `close_fds=True, start_new_session=True`（及 `3>&-..9>&-` POSIX 兜底）完全关闭继承描述符并在 SSH `-R` 反向桥中显式禁用 `ControlMaster`，避免 Tailscale SSH 会话因后台进程持有额外描述符而等待超时。
- 修复 Windows `job submit` 工作负载脚本对 PowerShell 5.1 只读自动变量 `$HOME` 的赋值错误（改为仅在缺失时补充 `$env:HOME`）。

## 0.9.1 - 2026-12-20

- 为 `vm up --delegate-pool` 与 `pool acquire --delegate-pool` 默认启用零密钥 SSH `-R` 回环反向 RPC 桥接（`--delegate-endpoint reverse`，通过 `tcp://127.0.0.1:<port>` 承载 `cursor-use.pool.rpc.v1` 并在 `revokeForParent` 时自动回收桥接守护进程），无需向云端 VM 开放指向控制面主机的入站 SSH 权限。
- 为 Windows 云端环境（`platform: "windows"`）的 `job submit` 与 `job resume` 提供原生 PowerShell 5.1 单回合入口脚本并默认将产物写往 `C:/opt/cursor/artifacts`，规避 Windows 容器内 MSYS2 `bash.exe` 崩溃并保持纯明文可读脚本以防低成本模型转写损坏。

## 0.9.0 - 2026-12-19

- 新增远端控制面转发（`--host ssh://[user@]host[:port]`、`--local`、`CURSOR_USE_HOST`、`config.host`），支持 `--prompt-file` 标准输入流式传输、`job submit --push` 与 `job pull --out` 中转暂存与强清理。
- 新增 `cursor-use pool serve` stdio JSON-RPC 服务与父任务绑定 `--delegate-pool <N>`（`--delegate-envs`、`--delegate-endpoint`），使受托云任务仅通过 `CURSOR_USE_POOL_TOKEN` 与 `CURSOR_USE_POOL_ENDPOINT` 申请/释放配额内子 VM，SQLite 不落盘原始 `cupd_` 令牌，支持滑动续期、跨租户隔离（`POOL_DELEGATION_FORBIDDEN` / `POOL_DELEGATION_QUOTA_EXCEEDED`）与父任务释放级联回收。
- 新增 `vm down --archive` 脏工作树与无远端未推送提交守卫（`VM_DIRTY_WORKTREE`）及 `--save-bundle <dir>`（导出可克隆 `.bundle`、补丁与未提交文件归档），并将任务暂存路径持久化为 `$HOME/.cursor-use-jobs/$JOB_ID/stage` 防止打包失败丢数据。
- 新增三系统 Windows 环境识别（`parsedConfiguration.platform: "windows"`、`inboundSsh: false`），对 `pool acquire`、`vm ssh/exec/push`、`job submit --push` 确定性快速失败并返回 `UNSUPPORTED` + `nextCommand`；同时对瞬态 `GET` `NETWORK_ERROR` 自动重试 2 次（`POST` 零重试）。
- 新增人性化时长解析（`30m`、`2h`、`23h30m`、`3d`）、自定义 `config.json` `quota.pools` 分池及 `followUp`/`steer`/`jobResume` 额度断路器拦截，并将 `cursor-use skill` 精简为按需加载的 `--section <vm-pool|jobs-artifacts|envs-models|recovery|all>`（`SKILL.md <= 8000` 字节）。
- 新增仓库内离线 Pstack Wire-Twin 验证技能（`.agents/skills/verify-cursor-use` 与 `test/verify-skill.test.ts`），零付费 API 调用覆盖 8 项端到端场景。

## 0.8.0 - 2026-12-19

- 新增 `cursor-use quota`（`--reset`、`--bar bar1|bar2|all`、`--trip`、`--cooldown`）、双低成本额度条 SQLite 断路器（`bar1` 自家 `composer-*` 池与 `bar2` 非自家低成本 `haiku`/`luna`/`flash`/`mini` 池）、`--tier cheap|tiny|auto` 非越级硬护栏（严禁向高价 `@worker` 编码模型越级回退，耗尽时快速返回 `QUOTA_EXHAUSTED`），以及跨进程共享 SQLite 滑动窗口令牌桶（默认 `240 req/min`、`4,800 req/hr`）。
- 新增跨平台（Ubuntu Linux + macOS Darwin）`cursor-use artifacts bundle push` 与 `cursor-use artifacts bundle pull`：流式直出非压缩 `90 MiB` POSIX USTAR/PAX `.tar.partNN` 分卷（免二次压缩 CPU 开销与双倍临时磁盘占用、自动剔除 macOS `._*` / `.DS_Store` 噪声、Write-Ahead 原子提交 `<name>.bundle.json` 清单），支持 `512 MiB` / `900s` 有界并发拉取、瞬态网络重试、分片与整包双重 `SHA-256` 校验及 `Effect.ensuring` `.dl-*` 临时目录强清理。
- 标准错误输出（`stderr`）统一升级为 `schema: "v1"` 机器可读错误恢复信封（含 `error.retryable`、`hints[]`、`nextCommand`、`pollAfterSec`）。

## 0.7.0 - 2026-12-19

- 新增 Linux（`ubuntu`）与 macOS（`lume`）双平台 Cloud VM 原生适配：
  - `~/.cursor-use/config.json` 支持 `vm.sshUsers` 候选登录用户列表（未显式强传 `--ssh-user` 时默认自动按序探测 `ubuntu` 与 `lume`），自动采信 `CURSOR_USE_VM_READY` 回传的实机 `user` 并将 `sshUser` 持久化至本地 SQLite 回执与 `vm_pins`，实现 Linux / macOS 混部集群免手传 `--ssh-user` 无感切换。
  - 远端租约初始化、续租探测与 `vm exec` 全面去 Linux 硬编码（自动补齐 `/opt/homebrew/bin` 与 `/usr/local/bin` `PATH`、非致命创建 `/opt/cursor/artifacts`、兼容 `/run/cursor-tailscale` 与 `/tmp/cursor-tailscale` 双套接字路径及 `$HOME/agent/repos/*` 检出目录，并在 Darwin 休眠唤醒时自动触发 `profiles/macos/start.sh` 自愈，移除 GNU `timeout` 依赖）。
- `vm push` / `vm pull` 在瞬态 `rsync` 重试时自动执行 `disableMux: true` 拆除僵死 OpenSSH `ControlPersist` 复用套接字，将 `vm up --timeout` 默认值提升至 `360s`（超时附带 `mayStillBecomeReady`），并将 `GET` 与无请求体幂等生命周期 `POST` 的 `429 Retry-After` 自动退避窗口提升至 `30s`。

## 0.6.6 - 2026-12-19

- 纯算力 VM 租约（`vm up` / `vm cluster up`）默认模型优先级升级为 `@cheap` -> `@tiny` -> `@flash` 最低成本档位，并将 `modelRoles` 额度耗尽自动回退条件扩展至 `usage_limit_exceeded`、`quota_exceeded`、`resource_exhausted` 与 HTTP `402`。
- 对 `GET` 读取及幂等生命周期接口（`archive`、`unarchive`、`cancel`）新增 HTTP `429` 有界指数退避重试（无 `Retry-After` 或 `<= 15s` 时最多重试 4 次），并在 `vm cluster up` 中区分瞬时 `rate_limit_exceeded` 与账号并发槽位上限，防止误短路后续分片。
- 加固 `vm push` / `vm pull`：启用 `rsync --partial` 断点续传与瞬断自动重试（`--retries` 默认重试 2 次），并对本地目录推送做幂等路径规范化与远端父目录预建，消除重试时嵌套生成 `/remote/dir/dir` 的歧义。
- `vm exec` 新增 `--detach [--log-file <remote-path>]` 后台脱离执行模式（无标准输入时默认追加 `ssh -n`），关闭继承的 SSH 文件描述符并立即返回 `remotePid`，彻底解决远端后台任务挂起本地通道超时。
- `vm up` 默认握手/冷解冻超时提升至 `300s`（最高支持 `900s`），`artifacts download --max-bytes` 流式下载上限放宽至 `2 GiB`（`2147483648` 字节）。

## 0.6.5 - 2026-12-16

- 补齐 `cursor-use envs` 云端命名环境全生命周期管理：
  - `envs create`（`POST /v1/environments`）：支持 `--name`、`--owner personal|team`、`--repo` / `--repos-file` / `--no-repos`、`--config` / `--config-file` / `--empty-config` 以及离线零密钥 `--dry-run` 校验，支持同一仓库挂载多个不同 `environmentJson` 的命名环境。
  - `envs update`（`PATCH /v1/environments/{id}`）：支持 `--rename`、`--config` / `--config-file`、多仓列表替换（未传新配置时自动读取并保留原 `environmentJson`）以及 `buildSettings`（`--pull-latest-code`、`--staleness-hours`、`--install-timeout-minutes`，与配置更新同传时自动拆分为两次有序 `PATCH`），支持 `--dry-run`。
  - `envs delete --confirm`、`envs history` 与 `envs builds`。
- 新增环境级密钥安全管理命令组（`cursor-use envs secrets list`、`envs secrets set --value-stdin | --from-env`、`envs secrets delete --confirm`），强制禁止明文命令行参数传值，内置保留变量名拦截与错误消息敏感值自动脱敏。

## 0.6.4 - 2026-12-16

- 新增陈旧 OpenSSH `ControlPersist` 复用套接字自愈：当幂等租约与发现探测（`probePeerOverSsh`、`stampVmLeaseOverSsh`、`bumpSlidingLeaseOverSsh`）遭遇挂起超时或复用断连时，自动执行 `ssh -O exit` 拆除僵死主连接并以 `-o ControlMaster=no -o ControlPath=none`（`disableMux: true`）单次无复用重试，消除跨洋 Tailscale 链路切换引发的假断连重锁。
- `vm up` 与 `vm reconcile` 新增 `dead-ssh-active-run` 活锁二次保护：当重锁仅由前期 SSH 探测失败触发、且二次无复用 SSH 探测确认远端租约与云端活跃 Run 均健康在线时，直接走 0-Token SSH 热续租（`action: "extended"`），严禁误删 `.expires` 或误杀存活守锁进程。
- `cursor-use vm exec` 与 `cursor-use vm cluster exec` 新增 `--stdin` 与 `--stdin-file <path>`（上限 16 MiB）标准输入透传，支持通过 SSH 管道向单机或全集群分片并发广播补丁、配置载荷或瞬态凭证，无需落盘或暴露于命令行参数。

## 0.6.3 - 2026-12-16

- 修复跨数小时休眠唤醒后 `buildVmLeasePrompt` 的 Tailscale 就绪误判：改用 `tailscale status --peers=false --json` 校验本机 `BackendState == "Running"` 与 `Self.Online == true`（避免被 Tailnet 内其他在线节点的 `"Online": true` 误导而锁死已被控制面 GC 回收的旧临时 IP），并在唤醒后本机持续离线时自动调用 `ops/hosts/cursor-cloud/start/tailscale.sh`（含 `t+12s` 清理陈旧 `tailscaled.state` 重新申请 OAuth 临时节点）。
- `vm reconcile` 与 `vm up` 新增断链僵尸 Run 自愈（`reason: "dead-ssh-active-run"`）：当已登记 `pin.host` 的受管 VM 在 Tailscale SSH 不可达且当前活跃 Cloud Run 已超过 120 秒启动宽限期时，自动取消失联旧 Run 并补发 `follow-up` 重新入网锁租、回写最新 `vm_pins.host`。

## 0.6.1 - 2026-12-15

- 合并 `buildVmLeasePrompt` 初始化与租约守锁为单次前台 `run_terminal_cmd` 脚本（显式约束 `is_background: false` 与 `timeout: 84600000` = 23.5h，严禁 `is_background: true` 及在 `/tmp/cursor-use-lease.expires` 尚存时提前结束回复），从根源消除 `@flash` 随机后台化第二段脚本引发的 15 分钟幻影租约休眠。
- `vm reconcile` 与 `vm up` 新增控制面幻影租约检测与 15 分钟热窗口自愈（首 30 分钟窗口自动启用，支持 `--verify-agent` 强制全时段核验）：当磁盘 `.expires` 未过期但云端 `GET /v1/agents/:id` 已变为 `IDLE` / `ARCHIVED` 时，自动清理旧锁并在热窗口内补发 `follow-up` 无损重锁（`reason: "phantom-lease-idle"`）。

## 0.6.0 - 2026-12-15

- 新增多 VM 集群原生批量编排命令组（`cursor-use vm cluster up`、`vm cluster exec`、`vm cluster down`）：
  - `vm cluster up --prefix <p> --count <N>` 以有界并发（`--concurrency`）批量拉起或热顺延 `<p>-01 .. <p>-NN`（自动注入 `cluster=<p>,shard=<NN>` 标签与单次前置重名扫描），支持 `--allow-partial` 在触及账号并发/配额上限时自动短路后续未发车分片并返回已就绪算力池，支持 `--pin` 一键托管。
  - `vm cluster exec --prefix <p>` 支持零密钥单次 Tailnet 扫描与全分片有界并发 SSH 执行（带 120s 滑动续租），自动向各节点注入 `CURSOR_VM_CLUSTER_SIZE`、`CURSOR_VM_SHARD_INDEX`、`CURSOR_VM_SHARD_NUMBER`、`CURSOR_VM_NAME`、`CURSOR_VM_HOST`、`CURSOR_VM_PEERS` 与 `CURSOR_VM_PEER_MAP` 集群拓扑环境变量。
  - `vm cluster down --prefix <p> [--archive]` 并发释放全部在线/离线匹配分片的租约、解除 `vm_pins` 并可选软归档，确保峰值压测后零孤儿残留。
- 消除大规模集群冷启动 $O(N^2)$ SSH 探测风暴：`waitForVmReady` 新增异己节点（`agentId`/已有租约）记忆剔除、新上线节点优先排序与有界并发探测；`vm list` 默认并发提升至 12（支持 `--concurrency 1..32`）。
- `vm pin` 新增基于 `agentId` 哈希的确定性错峰换班抖动（`--rollover-jitter`，默认 `2700s` 将 `23.5h` 换班均匀打散至 `22h45m..23h30m`），`vm reconcile` 升级为有界并发巡检（`--concurrency`，默认 `5`），彻底消除 15–20 台规模下的 23.5h 换班惊群与串行超时风险。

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
- `~/.cursor-use/config.json` 支持 `version: 2` 角色化 `modelRoles`（`@role` 指针、有序回退数组、`defaultThinkingLevel` 与 `:<level>[:fast|slow]` 自动变体匹配）。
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
