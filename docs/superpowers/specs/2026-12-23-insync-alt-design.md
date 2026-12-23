# insync-alt 架构设计文档

> **状态**：已确认（M0，含选项 1 团队盘字段预留）  
> **参考证据**：[insync-3.9.11-behavior.md](../rea-evidence/insync-3.9.11-behavior.md)  
> **目标平台**：Windows（x86_64/arm64）、Linux（x86_64/arm64）

---

## 1. 背景与目标（Intent & Why）

现有主流跨平台桌面网盘方案各自存在明显痛点：
- **Insync**：商业闭源收费；实测 3.9.11 Linux 版安装包展开后约 **413 MB**，基于 PyInstaller + Python 3.9 + PySide2 + QtWebEngine，进程笨重、内存占用与响应速度欠佳。
- **rclone**：协议覆盖与传输可靠性极强，但缺少面向桌面日常使用的**持续性本地文件系统监控（Watcher）**、增量三方状态机与交互式冲突队列；现有第三方 UI 普遍缺少真正的 Windows + Linux 原生跨平台体验。

本项目旨在构建一个**开源、轻量、高性能的现代化桌面多网盘同步工具（暂定工程名 `syncd` / `insync-alt`）**：让用户在 **Windows 与 Linux** 上，将**本机任意多个不同位置的目录**同时映射到 **OneDrive、Google Drive、Dropbox、WebDAV** 等多个网盘账号的指定目录中，获得低开销实时双向同步、单向备份与可控冲突管理体验。

---

## 2. 目标、非目标与反目标（Goals, Non-Goals, Anti-Goals）

### 2.1 目标（Goals）
1. **跨平台原生交付**：覆盖 Windows 与 Linux，纯 Go 无 CGO 构建（`CGO_ENABLED=0`），单语言工具链，告别几百 MB 的 Python/Chromium 运行时。
2. **多网盘与多账号**：一期支持 **OneDrive、Google Drive、Dropbox、WebDAV**，允许同时登录多个账号并复用统一后端适配接口继续扩展。
3. **任意多目录自由映射**：无需强行收敛到单一根文件夹；用户可选择任意本机文件夹映射到对应账号下的任意云端目录。
4. **双同步模式**：每个映射独立选择 **实时双向同步（`two_way`）** 或 **单向备份（`backup`，本地 → 云端）**。
5. **选择性同步与忽略规则**：支持按子目录树精确包含/排除（Selective Sync）以及 `.gitignore` 风格路径/文件名忽略规则。
6. **灵活的冲突处理**：支持全局默认 + 单映射覆盖两种策略：
   - **冲突队列（`queue`）**：暂挂冲突文件入队，由用户逐项或批量选择 `keep_local` / `keep_remote` / `keep_both`；
   - **自动改名（`auto_rename`）**：自动保留双方版本不中断同步。
7. **Headless 优先分层**：同步状态机、文件锁、OAuth 刷新完全收敛在独立后台守护进程 `syncd`；配套 CLI（`syncctl`）与薄原生桌面 UI（`syncui`，含系统托盘与弹出面板）。

### 2.2 非目标（Non-Goals）
1. **按需加载虚拟盘 / 占位符（Files On-Demand）**：涉及 Windows Cloud Filter API 与 Linux FUSE 内核/权限体系，v1 明确不做，专注真实本地文件同步。
2. **Google Docs/Sheets/Slides 在线文档同步与格式转换**：不处理 `.gdoc` ↔ `.docx` 转换或虚拟导出（实例化 Google Drive 后端时强制启用 `skip_gdocs = true` 跳过云端原生在线文档）。
3. **Google Shared Drives / SharePoint 多文档库**：**[设计决策（选项 1）]** v1 聚焦各网盘个人/账号主驱动器根目录与子目录（Google My Drive、OneDrive 主盘、Dropbox 个人空间、WebDAV 指定路径），暂不上线团队盘与 SharePoint 文档库发现 UI/RPC；但已在数据库 `mappings` 表预留可选字段 `remote_drive_id` / `remote_drive_type`（空字符串表示主盘），并在 `rcloneadapter` 中按 `(account_id, remote_drive_id)` 缓存后端 `Fs` 实例，后续增量接入团队盘时**无需改表也无需重构同步引擎**。
4. **系统文件管理器角标扩展**：v1 不开发 Windows Explorer Shell Overlay 或 Linux Nautilus/Dolphin 插件。
5. **macOS 首发打包支持**：保持路径与平台抽象整洁以便未来移植，但 v1 交付、测试与打包门禁聚焦 Windows 与 Linux。

### 2.3 反目标（Anti-Goals）
即使功能看似“能跑”，出现以下任一情况即视为设计失败：
1. **静默丢数据**：把“取消同步/本地移出映射目录/不区分大小写碰撞”误判为“远端删除”，或在未上传/含忽略文件时误删本地目录。
2. **状态机泄漏进 UI**：把 SQLite 直连、文件系统监听、OAuth 刷新或冲突判定写进 GUI 进程，导致关闭或崩溃 UI 后同步中断或数据库损坏。
3. **伪轻量重客户端**：引入 WebView/Electron/Chromium 导致包体积与常驻内存回到老路。
4. **数据库锁死与卡顿**：因 SQLite 并发写锁（`SQLITE_BUSY`）或逐文件同步 `fsync` 拖垮大量小文件扫描与写入吞吐。

---

## 3. 约束与工程原则（Constraints）

1. **纯 Go 单仓（`CGO_ENABLED=0`）**：使用 Go 统一开发 `syncd`、`syncctl`、`syncui`，消除多语言构建与 CGO 交叉编译摩擦；在 `go.mod` 中锁定 `github.com/egoist/mygo` 的精确版本（鉴于其处于 `v1.0.0-beta.x` 阶段）。
2. **严格遵守洁净实现边界**：绝对不在仓库中嵌入或分发 `vendor/` 下的专有代码或二进制文件；仅将 [insync-3.9.11-behavior.md](../rea-evidence/insync-3.9.11-behavior.md) 作为行为契约参考。
3. **模块化与分层生长**：M1 先在确定性本地 + `mockdrive` 环境下把三方快照状态机跑稳，再接 M2 真网盘适配、M3 无界面守护闭环与 M4 原生 UI。不为假设的远期需求提前引入冗余抽象或兼容层。

---

## 4. 架构方案对比与最终选型（Approaches Considered & Chosen）

### 4.1 备选方案评估

| 方案 | 引擎与网盘层 | UI 壳 | 关键权衡 |
| --- | --- | --- | --- |
| **方案 A（早期备选）** | Go `syncd` 直嵌 `rclone/fs` | Tauri v2 (WebView2/WebKitGTK) + TS | UI 生态最成熟，但需维护 Go + Rust + TS 三语言栈，且仍依赖系统 WebView。 |
| **方案 B** | Go `syncd` 直嵌 `rclone/fs` | Rust `iced` / `GPUI` | 无 WebView、性能极强，但跨语言跨进程 IPC 维护成本高；`GPUI` 跨平台控件与 IME 成本高。 |
| **方案 C** | 全 Rust 引擎 + OpenDAL / `rclone rcd` 子进程 | Tauri / Rust 原生 | OpenDAL 缺 OneDrive Delta / GDrive FileID 等网盘语义；挂 `rclone rcd` 多进程保活与 HTTP 序列化损耗大。 |
| **OpenList 路线（排除）** | 借鉴/挂载 OpenList 网关 | 任意 | OpenList 面向 Web 在线文件代理与挂载，缺乏各网盘原生增量变更游标（`ChangeNotify`/Delta）与桌面双向状态机原语。 |
| **最终选定：纯 Go 栈（方案 A 引擎 + `egoist/mygo` 原生 UI）** | **Go `syncd` 直嵌 `rclone/fs` 驱动** + 纯 Go SQLite（`modernc.org/sqlite`） | **`github.com/egoist/mygo` 原生 GPU UI（`package ui`）** | **单一 Go 语言栈**，共享 `pkg/ipc` 协议结构；零 WebView/Chromium；`CGO_ENABLED=0` 跨平台直编；同时用进程边界隔离 `mygo` 上游 beta 风险。 |

### 4.2 最终选型依据
1. **为什么直嵌 `rclone/fs` Go 库，而不调 `rclone` CLI / `bisync`？**
   - 直接 import `github.com/rclone/rclone/fs` 及其 `backend/{drive,onedrive,dropbox,webdav}`，可复用 `rclone` 十年沉淀的 OAuth2 刷新、分块断点续传、429/503 限流退避与原生 `ChangeNotify` 通道，编译进单一二进制 `syncd`。
   - 同时**不采用 `rclone bisync`**（它是批处理脚本式全量比对），而由我们自己控制实时 `fsnotify`、本地 `file_id` 移动识别、SQLite 三方快照与交互式冲突队列。
2. **为什么选 `egoist/mygo` 原生 UI，且必须严格隔离？**
   - `mygo` 支持纯 Go 无 CGO 原生 GPU 渲染（Windows Direct3D 11 / Linux OpenGL），原生自带跨平台托盘 `NewTray`、弹出面板 `NewFlyout`、系统文件选择框 `Dialog` 与弹窗 `ui.Modal`，契合桌面网盘客户端全部交互需求。
   - **风险对冲**：`mygo` 当前仍处 `v1.0.0-beta.x` 演进期。我们把所有界面渲染严格锁在 `internal/ui/view/` 下，通过 `internal/ui/ipcclient/` 与 `syncd` 通信。即便未来需要换壳（如换成 `Fyne`、`Gio` 或 Tauri），同步引擎与用户数据模型一行不用改。

---

## 5. 系统架构与仓库结构（System Architecture & Monorepo Layout）

```text
insync-alt/
├── go.mod / go.sum
├── cmd/
│   ├── syncd/                    # Headless 同步守护进程入口（系统托盘外独立运行）
│   ├── syncctl/                  # CLI 管理工具（状态查询、添加映射、解决冲突、排障）
│   └── syncui/                   # 瘦原生桌面 UI + 系统托盘（基于 egoist/mygo）
├── pkg/
│   └── ipc/                      # 共享 IPC 线协议模型、JSON-RPC 2.0 + NDJSON 编解码、Named Pipe/Unix Socket 拨号封装
├── internal/
│   ├── state/                    # 纯 Go SQLite (WAL) 存储、单写者批处理、快照与冲突持久化
│   ├── watcher/                  # 跨平台 fsnotify 递归监听、防抖/事件折叠、OS file_id/inode 提取
│   ├── ignore/                   # .gitignore 风格规则解析与默认忽略清单
│   ├── planner/                  # 三方快照比对、移动/改名关联、双向/单向计划生成、冲突生成
│   ├── backend/                  # RemoteStore 抽象接口 + rcloneadapter (drive/onedrive/dropbox/webdav) + Keyring 凭据管理
│   ├── engine/                   # 映射调度器、并发传输 Worker 池、内存进度总线、指数退避与恢复
│   ├── rpc/                      # syncd 侧 IPC 服务端与事件 Pub/Sub 广播
│   └── ui/
│       ├── ipcclient/            # syncui 专用的长连接 IPC 客户端与断线重连状态缓存
│       └── view/                 # egoist/mygo 视图层（Tray/Flyout/主窗口/设置/冲突弹窗）
├── tests/
│   ├── mockdrive/                # 可编程模拟网盘（注入 429/503、重命名、Case 碰撞、并发冲突）
│   └── contract/                 # IPC 契约测试、断网/杀进程恢复、10k 文件基准与并发竞态测试
└── docs/
    ├── rea-evidence/
    └── superpowers/specs/
```

---

## 6. 核心技术设计（Core Technical Design）

### 6.1 SQLite 写性能、并发架构与数据表设计

针对“SQLite 写性能能否支撑同步服务”的关键问题，本架构采用以下经验证模式确保**绝对不成为瓶颈**：

1. **驱动与 PRAGMA 调优**：
   - 使用纯 Go 驱动 `modernc.org/sqlite`（`CGO_ENABLED=0`）。
   - 初始化强制开启：
     - `PRAGMA journal_mode = WAL;`（读写完全并发，读不阻塞写、写不阻塞读）
     - `PRAGMA synchronous = NORMAL;`（WAL 模式下无需每次提交等磁盘全量刷盘，保证崩溃一致性同时写入吞吐提升数倍）
     - `PRAGMA busy_timeout = 5000;`
     - `PRAGMA foreign_keys = ON;`
     - `PRAGMA temp_store = MEMORY;`
     - `PRAGMA cache_size = -32000;`（约 32 MB 页缓存）
2. **单写多读双连接池（杜绝 `SQLITE_BUSY`）**：
   - **写连接池**：`dbWrite.SetMaxOpenConns(1)`，所有写操作通过单写通道串行化进入。
   - **读连接池**：`dbRead.SetMaxOpenConns(4)`，供 IPC 查询树、冲突列表、历史日志与 Planner 只读检索并发使用。
3. **微批事务提交（Write Coalescing）**：
   - **绝不逐文件 autocommit**。扫描结果与完成事件进入写队列，由单写协程按 **“最多 1000 条记录 或 最多 100 ms 窗口”** 合并为一个 `BEGIN IMMEDIATE ... COMMIT` 事务。
   - 在此模式下，SQLite 写入吞吐可达 **50,000–150,000 行/秒**，而桌面网盘同步受限于磁盘 IO 与云端 API 速率，典型峰值在几十到几百文件/秒，SQLite 负载余量超过两个数量级。
4. **热数据与持久数据分离**：
   - **纯内存高频数据（不落库）**：正在传输的字节进度、实时网速、ETA、防抖队列状态全部驻留内存，通过 `event.transfer_progress`（节流至 ~10 Hz）直接走 IPC 推送给 UI。
   - **SQLite 持久化数据（8 张核心表）**：
     - `accounts`：账号 ID、网盘类型（`onedrive`/`gdrive`/`dropbox`/`webdav`）、展示名、凭据索引键（**绝不存明文 Token**）、状态。
     - `mappings`：映射 ID、`account_id`、`remote_drive_id`（可选，空表示主盘）、`remote_drive_type`（可选）、`local_root`、`remote_root`、`mode`（`two_way`/`backup`）、`backup_delete_remote`、`conflict_policy`（`inherit`/`queue`/`auto_rename`）、`poll_interval_sec`、`paused`、`status`。
     - `selective_rules`：`mapping_id`、`rel_path`、`rule`（`include`/`exclude`）、`auto_sync_new_children`。
     - `ignore_rules`：`scope`（`global` 或 `mapping_id`）、规则行文本。
     - `entries`（三方基线快照）：`(mapping_id, rel_path)` 主键、`norm_key`（小写 NFC）、`kind`（`file`/`dir`）、`local_file_id`、`remote_id`、`size`、`local_mtime_ns`、`remote_mtime_ns`、`content_hash`、`remote_etag`、`sync_state`。
     - `conflicts`：`id`、`mapping_id`、`rel_path`、`kind`、`local_meta_json`、`remote_meta_json`、`status`（`pending`/`resolved`）、`created_at`。
     - `mapping_sync_state`：`mapping_id`、最近一次对账模式（`change_notify`/`poll`/`full_reconcile`）、最后成功对账时间、连续退避失败计数、最后错误信息。（说明：v1 不在库中持久化 provider 原生增量游标，原因见 6.5.2。）
     - `activity_events`：最近 N 条同步结果、冲突改名与错误记录（按保留条数/天数定期裁剪，**[设计决策]** 默认保留最近 10,000 条或 30 天）。
5. **崩溃恢复与损坏兜底**：
   - 下载远端文件一律先写 `<local_root>/.insync-alt.tmp.<uuid>`，校验大小/哈希成功后再原子 `os.Rename` 覆盖目标文件，随后才更新 `entries` 表；重启后自动清理残留临时文件。
   - 启动时执行 `PRAGMA quick_check`。**[设计决策]**：若检测到底层数据库损坏，绝不静默清空本地文件，而是将损坏库备份重命名为 `state.db.corrupt.<timestamp>`，重建空快照库后以“本地 + 远端双端核对（保守冲突模式）”重新建立基线并向用户发出提示。

---

### 6.2 多目录映射、同步模式与不变量

1. **映射配置模型**：
   - 允许同一账号绑定多个不重叠的本地目录，也允许不同账号绑定各自独立的本地目录；所有配置、日志与缓存路径随用户系统目录走（Windows `%LocalAppData%\insync-alt` / `%AppData%\insync-alt`；Linux `$XDG_DATA_HOME/insync-alt` / `$XDG_CONFIG_HOME/insync-alt`）。
   - **[设计决策]** `backup_delete_remote` 默认值设为 **`false`**（即本地删除文件时，单向备份默认保留云端已有备份副本，除非用户显式勾选“同步删除远端副本”），防止误删本地文件连带毁掉备份。
2. **目录重叠不变量**：
   - 添加或修改映射时强校验：禁止任一新映射的 `local_root` 与已有启用映射存在**相等或父子嵌套关系**（Windows 下按不区分大小写规范化路径判断）。这从根本上杜绝环形同步和“同一目录下混用单/双向同步”的歧义。
   - **[设计决策]**：若用户通过 `selective_sync` 取消勾选某个已同步的本地子目录，而该子目录内部仍包含**被忽略文件**或**尚未上传的本地修改**，引擎**拒绝自动删除该本地目录**，仅停止同步并写入活动/注意提示（对齐 Insync 3.9.11 保护逻辑）。
3. **两种模式语义**：
   - **`two_way`（双向同步）**：以基线 `entries` 为锚点执行完整三方比对，支持选择性子目录（`selective_rules`）与双向增删改移。
   - **`backup`（单向备份，Local → Remote）**：
     - **本地绝对权威原则**：本地新建、修改、重命名/移动均同步上传到云端；云端的新增、修改或删除**绝不**反向下载、改名或删除本地文件。
     - **[设计决策]** 若云端目标路径在首次备份时已存在同名异内容文件，或已备份文件在云端被外部修改，依据映射冲突策略处理（详见 6.4 的单向备份冲突分支），绝不静默覆盖；若已备份文件在云端被意外删除而本地文件仍在，下次扫描/对账将其视为远端缺失项重新上传以保持备份完整性。

---

### 6.3 三方快照状态机与竞态处理（Planner）

Planner 每次针对单个 `mapping_id` 运行，以 **Base（SQLite `entries`）× Local（本机磁盘/Watcher）× Remote（网盘变更流/列表）** 三态求差集并生成幂等计划（`Action` DAG：先创建父目录 / 先移出占用路径 / 再上传下载 / 最后删除）。

1. **Unicode 归一化与大小写碰撞**：
   - 所有跨平台存储路径 `rel_path` 统一使用 `/` 分隔并规范化为 **UTF-8 NFC**。
   - 同时计算小写规范键 `norm_key = strings.ToLower(NFC(rel_path))`。在 Windows（NTFS 默认大小写不敏感）同步来自 Linux/云端仅大小写不同的两个同名文件（如 `Report.txt` 与 `report.txt`）时，Planner 立即识别 `path_case_collision` 并按冲突策略处理，防止静默互相覆盖。
2. **移动 / 重命名识别**：
   - **本地识别**：提取底层文件系统唯一标识 `local_file_id`（Windows 使用 `GetFileInformationByHandle` 的 `VolumeSerialNumber + FileIndexHigh/Low`；Linux 使用 `syscall.Stat_t` 的 `Dev + Ino`）。当路径 `A` 消失且路径 `B` 出现且 `local_file_id` 一致时，识别为**移动/重命名**而非“删除+新建”。
   - **常见编辑器原子保存兼容**：**[设计决策]** 针对部分编辑器（如 VS Code/Vim）采用“写临时文件 → 替换目标”导致 `inode`/`FileIndex` 变化的情况，在防抖窗口内若同一父目录下同名文件新旧内容或时序紧邻，退化为“原地内容更新（Modify）”而非无意义的删除再新建。
   - **远端识别**：依据网盘返回的恒定 `remote_id`，确保远端重命名/移动后即使本地尚未感知或同时发生编辑，也能精确关联到同一对象，不会产生幽灵重复文件。
3. **本地监听防抖、折叠与全量兜底**：
   - `watcher` 基于 `fsnotify` 构建递归监听（Windows 利用系统目录递归监听，Linux 自动遍历并管理子目录 watch，且监听 `ignore` 规则匹配的目录如 `.git`/`node_modules` 跳过挂载 watch 以节省 inotify 句柄）。
   - **事件折叠窗口（500 ms）**：
     - 同一路径连续写入合并为单次变更，并检查文件大小与 `mtime` 在短窗口内不再变化后才放行（避免上传被办公软件/编译器写了一半的半截文件）。
     - 同一路径的 `Create/Modify -> Delete` 直接折叠为 `Delete`（若 Base 不存在则直接消除为空操作），避免假冲突。
     - 自动屏蔽引擎自身生成的临时文件（`.insync-alt.tmp.*`）与默认忽略列表（如 `.dropbox`、`.dropbox.attr`、`~$*` Office 锁文件、`.~*`、`.DS_Store`、`Thumbs.db`、`desktop.ini`）。
   - **低频全量对账兜底**：**[设计决策]** 由于 Windows `ReadDirectoryChangesW` 高并发时可能缓冲区溢出、Linux `inotify` 可能受句柄上限影响且网络挂载点无内核事件，每个启用映射每 **15 分钟**（可配置）执行一次轻量增量对账扫描以捕获任何遗漏变更。
4. **目录不变式**：目录本身绝不生成文件内容冲突；当目录在两端同时被创建或重命名时，按路径/ID 合并目录树。

---

### 6.4 冲突策略（队列人工裁决 + 自动改名）

覆盖四类冲突场景：
1. `local_edit_remote_edit`：基线之后本地与远端同时修改了同一文件（且哈希/ETag 不同；若内容哈希完全一致则自动消除为已同步，**[设计决策]**）。
2. `local_edit_remote_delete`：基线之后本地修改了文件，但远端已删除。
3. `local_delete_remote_edit`：基线之后本地删除了文件，但远端修改了新版本。
4. `path_case_collision`：本地大小写不敏感文件系统无法同时容纳远端大小写不同的两个路径。

两种可配策略（全局默认 + 每个映射可单独覆盖，**[设计决策]** v1 保持简单的“冲突队列 / 自动改名”二选一模型，不引入按四类冲突拆分的默认自动覆盖矩阵）：

#### 6.4.1 `two_way`（双向同步）冲突行为
- **策略 1：`queue`（冲突队列，默认安全策略，[设计决策]）**：
  - 将冲突记录写入 `conflicts` 表，**仅挂起该冲突路径**（同目录下其他正常文件继续无阻塞同步），通过 IPC 推送 `event.conflict_detected`。
  - 用户通过 UI 或 `syncctl` 选择裁决动作 `conflict.resolve`：
    - `keep_local`：`local_edit_remote_edit`/`local_edit_remote_delete` 上传本地覆盖/恢复远端；`local_delete_remote_edit` 执行删除远端。
    - `keep_remote`：`local_edit_remote_edit`/`local_delete_remote_edit` 下载远端覆盖/恢复本地；`local_edit_remote_delete` 删除本地。
    - `keep_both`：保留双方版本（按下方统一改名规则保存冲突副本后同步）。
- **策略 2：`auto_rename`（自动改名保留双方）**：
  - 统一命名格式（Windows/Linux 文件名合法，不含冒号 `:`）：
    `<stem> (conflict <hostname> <YYYY-MM-DD HHMMSS>)<ext>`（若碰撞则追加 `_2`、`_3`）。
  - 执行行为：
    - `local_edit_remote_edit` / `path_case_collision`：把本地冲突文件改名为上述冲突副本并上传，原始路径下载/保留远端最新文件。
    - `local_edit_remote_delete`：将本地修改文件改名为上述冲突副本并上传保留，原始路径保持已删除状态。
    - `local_delete_remote_edit`：从远端重新拉取新版到本地原始路径（宁可恢复也不静默丢新版，**[设计决策]**）。
  - 所有自动改名操作均写入 `activity_events` 以便用户事后回溯。

#### 6.4.2 `backup`（单向备份）冲突行为
- 当远端目标已存在异内容文件或云端已备份副本被外部修改时，严禁修改本地文件：
  - `queue`：挂起该路径并仅允许 `keep_local`（覆盖远端）或 `keep_both`（将**云端**冲突文件改名保留副本后上传本地）；`conflict.resolve` 明确拒绝 `keep_remote` 请求。
  - `auto_rename`：**[设计决策]** 自动通过 `RemoteStore.Move` 将**云端**旧/冲突文件改名为 `<stem> (cloud conflict <YYYY-MM-DD HHMMSS>)<ext>`（碰撞追加 `_2`、`_3`），再将本地文件上传至原始路径，本地文件零改动，并记入 `activity_events`。

---

### 6.5 网盘后端抽象与 `rclone/fs` 适配

1. **隔离接口 `RemoteStore`**：
   - `internal/planner` 与 `internal/engine` 只依赖自有接口 `RemoteStore`（包含 `Capabilities`, `List`, `Stat`, `Upload`, `Download`, `Move`, `Mkdir`, `Delete`, `WatchChanges`），绝不直接 import `rclone` 类型。这样 `tests/mockdrive` 可以 100% 替代真网盘进行确定性故障测试。
2. **`rcloneadapter` 精准裁剪与变更订阅模型**：
   - 仅空白导入（blank import）所需的 4 个驱动包：`drive`（Google Drive，强制设置 `skip_gdocs = true` 跳过云端原生在线文档）、`onedrive`（OneDrive）、`dropbox`（Dropbox）、`webdav`（WebDAV），避免把 `rclone` 全量百余种后端拖进二进制；底层以 `(account_id, remote_drive_id)` 为键缓存实例化后的 `fs.Fs`（`remote_drive_id` 为空即主盘）。
   - **增量变更监听（[设计决策] v1 简化模型）**：因 `rclone` 的 `fs.ChangeNotifier`（`ChangeNotify`）仅在进程内存维护变化状态而不向外部暴露可持久化游标，且只发送 `(relPath, EntryType)` 失效信号，v1 **不手写三套 Google/OneDrive/Dropbox 独立 REST 增量客户端**：
     - 运行期优先订阅 `fs.ChangeNotifier` 作为实时变化唤醒信号（局部刷新对应目录/路径）；
     - 服务启动、断线重连及定期对账时执行远端 `List` 与本地 `entries` 比对，确保不漏离线期间的任何变更；
     - 对不支持 `ChangeNotify` 的后端（如 WebDAV），回退到可配置的自适应轮询（**[设计决策]** 默认 60 秒，空闲降频、本地活跃期短间隔）。
     - （后续演进边界：若十万级文件场景下重启全量 `List` 延迟不可接受，可在 `RemoteStore` 后方按单网盘补齐持久化 delta 轮询，上层 Planner 无需改动。）
   - **大文件分块与限流退避**：利用 `rclone` 驱动内置分块上传与 Range 断点下载；遇到 `429 Too Many Requests` / `503 Service Unavailable` / 瞬时网络中断时执行带抖动（jitter）的指数退避并优先尊重 `Retry-After` 响应头；连续超出重试上限后将映射置为 `degraded` 状态并推送可读错误信息，支持一键 `sync.retry_all`。
3. **OAuth 授权与凭据隔离（核心工程约束）**：
   - **不读取也不修改用户的 `~/.config/rclone/rclone.conf`**：我们在内存中构造 `rclone` `configmap.Simple` 来实例化 `fs.NewFs`，并通过自定义 `ConfigSet` 回调把 `rclone` 自动刷新后的 OAuth2 Access/Refresh Token 实时回写到我们的加密凭据存储。
   - **OAuth App 凭证策略（[设计决策]）**：默认使用内嵌 `rclone` 驱动自带公共 OAuth 参数实现开箱即用，同时在账号创建与编辑流程中原生支持用户可选填自有 `client_id` / `client_secret`（BYOCID，方便高并发用户绕开公共共享配额限流）；不在开源仓库中嵌入项目专属保密密钥，也不搭建外部 OAuth 中转代理。
   - **OAuth 登录与回调流程**：桌面端调用 `account.start_oauth` 优先监听固定回环地址 **`127.0.0.1:53682`**（匹配 `rclone` 在 Google Drive / OneDrive / Dropbox 注册的固定 Redirect URI）并生成授权 URL 调起浏览器；若 `53682` 端口被占用（如 Windows Hyper-V/WSL2 端口保留）或处于无浏览器 SSH/无头 Linux 环境，自动提供手动粘贴授权码/回调参数完成绑定的兜底接口 `account.complete_oauth`。
   - **凭据存储与无头免交互解锁（[设计决策]）**：优先写入系统原生密钥链（Windows Credential Manager / Linux Secret Service D-Bus）；针对无 D-Bus 密钥链的无头 Linux 服务器环境，使用 `AES-256-GCM` 加密文件存储并采用**免交互自动解锁**（同 UID 可读的 `0600` 本地密钥文件，或读取 `systemd` `LoadCredential` / 环境变量密钥），以保障 `systemd --user` 开机自启后无需人工输入口令即可直接恢复同步。

---

### 6.6 本地 IPC 契约（JSON-RPC 2.0 + NDJSON）

1. **传输通道与安全权限**：
   - **Windows**：Named Pipe `\\.\pipe\insync-alt-syncd-<user-sid>`（通过 `github.com/Microsoft/go-winio` 创建，ACL 限定仅当前登录用户 SID 可访问）。
   - **Linux**：Unix Domain Socket `$XDG_RUNTIME_DIR/insync-alt/syncd.sock`（若 `XDG_RUNTIME_DIR` 未设置则回退 `/tmp/insync-alt-<uid>/syncd.sock`），目录权限 `0700`、socket 文件权限 `0600`。
2. **协议帧格式（NDJSON）**：
   - 同一双工连接上按行（`\n`）传输 UTF-8 JSON：
     - **请求 / 响应**：标准 JSON-RPC 2.0（含 `jsonrpc: "2.0"`, `id`, `method`, `params` / `result` / `error`）。
     - **服务端推送事件**：无 `id` 的 JSON-RPC 2.0 Notification（`method` 以 `event.` 开头），客户端通过调用 `daemon.subscribe` 开启流式事件推送。
3. **核心方法清单**：
   - 守护进程：`daemon.ping`、`daemon.status`、`daemon.subscribe`、`daemon.shutdown`
   - 账号管理：`account.list`、`account.start_oauth`、`account.complete_oauth`、`account.add_webdav`、`account.remove`、`account.reauth`
   - 目录映射：`mapping.list`、`mapping.create`、`mapping.update`、`mapping.delete`、`mapping.pause`、`mapping.resume`
   - 远端浏览与规则：`remote.list_tree`、`selective_sync.get`、`selective_sync.set`、`ignore.get`、`ignore.set`
   - 冲突与活动：`conflict.list`、`conflict.resolve`、`conflict.set_policy`、`activity.list`
   - 同步控制：`sync.trigger_scan`、`sync.pause_all`、`sync.resume_all`、`sync.retry_all`
4. **核心推送事件**：
   - `event.state_changed`（`idle` | `scanning` | `syncing` | `paused` | `degraded` | `conflict` | `offline`）
   - `event.transfer_progress`（文件列表、已传字节、总字节、实时速率、ETA；引擎侧节流至最高 ~10 Hz）
   - `event.conflict_detected` / `event.conflict_resolved`
   - `event.activity_added`

---

### 6.7 瘦原生 UI 壳（`egoist/mygo`）

1. **进程生命周期耦合**：
   - **[设计决策]** `syncd` 是真正的一等公民，支持独立随系统自启（Linux systemd user unit / Windows 计划任务或自启注册表）；当用户手动打开 `syncui` 而发现 IPC 未连通时，`syncui` 自动以分离后台进程拉起 `syncd` 再连接。
   - 关闭 `syncui` 主窗口仅隐藏到系统托盘；即使强制杀掉 `syncui` 进程，同步依然毫秒不停；重新启动 `syncui` 后通过 `daemon.status` + `conflict.list` + `daemon.subscribe` 无缝恢复完整画面。
2. **核心界面模块（位于 `internal/ui/view/`）**：
   - **系统托盘与 Flyout 弹出面板（`mygo.NewTray` + `mygo.NewFlyout`）**：按状态切换托盘图标，弹出面板展示全局状态、实时传输进度条、一键暂停/恢复、未决冲突快捷角标。
   - **账号与多目录映射页**：OAuth/WebDAV 登录向导；通过 `mygo.Dialog` 调用原生目录选择器挑选本机文件夹 + 远端目录树选择器建立映射，切换 `two_way` / `backup` 模式与冲突策略。
   - **选择性同步树与忽略规则编辑器**：针对每个映射勾选子目录；全局/单映射 `.gitignore` 规则文本编辑器。
   - **冲突中心与活动日志**：按冲突类型展示本地/远端元信息对比，提供单条或批量“保留本地 / 保留远端（仅 `two_way`） / 保留双方”操作，并在设置页提供全局或单映射切换 `queue` / `auto_rename` 策略；实时传输流与历史活动筛选。

---

## 7. 分阶段里程碑与验收门禁（M0–M4）

| 阶段 | 核心交付 | 可验证门禁（Exit Criteria） |
| --- | --- | --- |
| **M0** | 行为证据与架构设计文档（当前阶段） | 本设计文档与证据文档经确认冻结，无源码/Token 泄漏 |
| **M1** | `state` + `watcher` + `ignore` + `planner` + `engine` + `tests/mockdrive` | 通过 1 万文件扫描/批量入库测试、本地改名+编辑竞态测试、Unicode NFC/NFD 与大小写碰撞测试、429/503 注入测试、双向与单向备份、`queue` 与 `auto_rename` 冲突全覆盖（`go test -race` 全绿） |
| **M2** | `backend/rcloneadapter`（Drive / OneDrive / Dropbox / WebDAV）+ Keyring 凭据 | 接入至少一组真网盘/WebDAV 集成验证（断点续传、OAuth Token 刷新回写、`ChangeNotify`/轮询、限流退避） |
| **M3** | `cmd/syncd` + `rpc` + `cmd/syncctl` + `tests/contract` | 纯无界面模式下完成全套 IPC 契约测试、断网与强杀恢复测试；提供 Windows/Linux 后台托管配置 |
| **M4** | `cmd/syncui`（`egoist/mygo` 原生托盘与完整管理界面） | Windows + Linux `CGO_ENABLED=0` 双平台可构建运行；强杀/重启 `syncui` 后重连 `syncd` 完整恢复状态 |

---

## 8. 留给实现阶段决定的细节（What's Left to the Builder）

以下实现细节可在编写实施计划与代码时由开发者自行决定，无需再次确认：
- 各 Go 包内部私有辅助函数拆分、SQLite 具体建表 DDL 列类型与索引顺序。
- 指数退避的具体初值/上限倍数曲线（建议基线 1s、上限 5 分钟 + ±20% jitter）。
- `syncctl` 命令行子命令与 `--json` 输出格式细节。
- `mygo` 原生界面的具体配色 Token、字体大小、窗口默认宽高与内边距。
