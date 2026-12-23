下面是一份可直接喂给 **Antigravity** 或 **DeepSeek Harness** 执行的完整重构方案（建议命名为 `syncd-insync-alt`）。核心原则是：**用 REA 抽行为契约、用 Headless Daemon 锁死同步状态机、用 rclone 或自研驱动做后端、用 GPUI/CPUI/MyGo 做瘦 UI 壳**，并把每个阶段拆成可验收的 Agent 任务。

---

### 1. Monorepo 目录结构

```text
syncd-workspace/
├── docs/
│   ├── rea-evidence/              # REA 抓到的状态机、冲突命名、重试特征（脱敏）
│   └── spec/
│       ├── ipc-protocol.md        # JSON-RPC / gRPC 契约与事件流
│       └── sync-state-machine.md  # 冲突判定、幂等计划、退避策略
├── proto/                         # 或 schemas/jsonrpc/（建议先用 JSON-RPC 2.0 + NDJSON 推事件）
├── daemon/                        # Headless 同步守护进程（Go + rclone 适配优先，或 Rust）
│   ├── cmd/syncd/
│   ├── internal/watcher/          # 文件监听 + 防抖合并
│   ├── internal/state/            # SQLite 快照、file_id/inode、冲突表
│   ├── internal/planner/          # 增量比对与冲突生成
│   ├── internal/backend/          # rclone 驱动 / 自研 Drive 驱动
│   └── internal/rpc/              # Unix Socket / Named Pipe 服务端
├── ui/                            # 瘦客户端（三选一先起 MVP，后续可替换）
│   ├── gpui-app/                  # Rust GPUI（GPU 加速多账号/日志面板）
│   ├── cpui-app/                  # Rust CPUI（低内存常驻托盘/设置）
│   └── mygo-app/                  # Go MyGo（与 Go Daemon 生态对齐）
├── tests/
│   ├── mock-drive/                # 模拟网盘 API（支持 429/503、重命名、并发冲突）
│   └── contract/                  # Daemon IPC 契约与断网恢复测试
└── harness/
    ├── RUNBOOK.md                 # 给 Antigravity / DeepSeek Harness 的执行规约
    └── ACCEPTANCE.md              # 各阶段门禁与回滚条件

```

---

### 2. IPC 契约草案（Headless 分离核心）

UI 只做**命令下发 + 事件订阅**，不碰文件系统锁与 OAuth 刷新：

* **传输层：** Unix Domain Socket（macOS/Linux）或 Named Pipe（Windows），消息格式为 `JSON-RPC 2.0` + 服务端主动推送的 `NDJSON` 事件。
* **核心 Method：**
* `account.list` / `account.auth_status`
* `sync.get_status` / `sync.pause` / `sync.resume` / `sync.trigger_scan`
* `selective_sync.set_rules`（包含/排除目录、忽略模式）
* `conflict.list` / `conflict.resolve`（`keep_local` / `keep_remote` / `keep_both`）


* **核心 Event：**
* `state.changed`（`idle` / `indexing` / `syncing` / `paused` / `degraded` / `conflict`）
* `transfer.progress`（文件级字节进度、速率、ETA）
* `conflict.detected`（本地路径、远端 revision、冲突副本路径）



---

### 3. 五阶段执行路线图与 Agent 门禁

| 阶段 | 目标 | Agent 任务输入 | 通过门禁（Exit Criteria） |
| --- | --- | --- | --- |
| **M0 证据与契约** | 形成 `docs/rea-evidence/` 与 `ipc-protocol.md` | 运行 REA 探测 Insync 行为；整理状态枚举、冲突后缀、限流表现 | 契约文档冻结，无明文 Token/隐私路径残留 |
| **M1 底座与状态库** | 跑通 `watcher` + `state` + `mock-drive` | 实现 SQLite 快照表、防抖监听、幂等 Planner | 1 万文件扫描 + 改名/移动/连击保存测试通过 |
| **M2 后端接入** | 接通 `rclone` 适配层（或单网盘自研驱动） | 封装增量拉取、分块上传、429/503 指数退避 | 断网重连、半截断续传、配额受限降级均不丢数据 |
| **M3 Headless 闭环** | `syncd` 独立运行，支持 CLI 控制 | 完成 IPC 服务端、冲突队列、Systemd/launchd 托管 | 无 GUI 环境下跑完 24h  soak 或故障注入脚本 |
| **M4 瘦 UI 壳** | 接入 GPUI / CPUI / MyGo 之一 | 实现状态栏、暂停/恢复、冲突解决弹窗、日志流 | UI 进程 kill/重启后，重连 `syncd` 恢复完整状态 |

---

### 4. 可直接复制的 Harness 执行规约（`harness/RUNBOOK.md`）

把下面整段贴进 Antigravity 或 DeepSeek Harness 作为系统/任务指令：

```markdown
# Harness Execution Runbook: syncd-insync-alt

## Role & Constraints
- You are implementing a headless-first cloud sync daemon (`daemon/`) and a thin UI shell (`ui/`).
- NEVER put sync state machines, OAuth token refresh, or conflict resolution inside `ui/`.
- Treat `docs/spec/ipc-protocol.md` as the source of truth; update tests whenever RPC schemas change.
- For reverse-engineering evidence from REA (`morluto/rea`), extract behavioral contracts only (state enums, conflict naming, retry patterns); do not embed proprietary binaries or secrets.

## Execution Loop (Per Milestone)
1. Read `docs/spec/*` and current `ACCEPTANCE.md` gate for M0..M4.
2. Implement one isolated module at a time (`watcher`, `state`, `planner`, `backend`, `rpc`, then `ui`).
3. Write deterministic tests against `tests/mock-drive/` (include 429 rate limits, 503 transient errors, rename+edit races, Unicode NFC/NFD paths).
4. Run lint, unit tests, and race/sanitizer checks before marking a task done.
5. Output a concise diff summary, uncovered edge cases, and exact next command.

## Failure & Escalation Rules
- If upstream API or `rclone` behavior diverges from `sync-state-machine.md`, stop coding, record aADR note in `docs/spec/`, and ask for confirmation before altering schema migrations.
- Prefer small, reversible PR-sized commits over bulk rewrites.

```

---

### 5. 落地时的三个高危坑位

1. **Unicode 归一化与大小写：** macOS（APFS 默认不区分大小写、NFD 倾向）与 Linux/网盘服务端混用时，必须在 `state` 层统一归一化键并显式处理冲突。
2. **远端变更与本地移动竞态：** 先算“三方快照（base / local / remote）”再出执行计划，避免把“本地移出同步目录”误判为“远端删除”。
3. **UI 框架绑定风险：** GPUI / CPUI / MyGo 迭代较快，务必把渲染层包在 `ui/<choice>/src/view/` 下，IPC 客户端单独成包，方便随时换壳。