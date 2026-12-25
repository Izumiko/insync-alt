# insync-alt 产品需求文档（PRD）

> 本文档是 `insync-alt` 的权威需求基线，按功能域持续维护，用于追溯产品边界、功能语义、安全约束与验收标准。  
> 关联技术文档：[v1 架构设计文档](superpowers/specs/2026-12-23-insync-alt-design.md) · [v0.2.0 架构与功能设计文档](superpowers/specs/2026-12-25-shared-drives-and-download-mode-design.md) · [行为契约参考](rea-evidence/insync-3.9.11-behavior.md) · [协作规约](../AGENTS.md)

---

## 1. 产品背景与定位

### 1.1 背景与痛点
现有桌面端多网盘同步工具普遍存在以下结构性短板：
- **商业闭源工具（如 Insync）**：付费授权且桌面端开销大；经行为与包结构分析，Insync 3.9.11 Linux 发行版依赖 PyInstaller + Python 3.9 + PySide2 + QtWebEngine，展开体积约 413 MB，常驻内存和响应延迟偏高。
- **命令行同步工具（如 rclone）**：协议生态和传输稳定性成熟，但缺乏桌面端持续性本地文件系统监控（Watcher）、三方增量快照状态机与交互式冲突队列；现有第三方封装 UI 也普遍缺少统一的 Windows / Linux 跨平台原生体验。

### 1.2 产品定位
`insync-alt` 是一款开源、轻量、纯 Go（`CGO_ENABLED=0`）构建的跨平台桌面多网盘同步工具，面向 **Windows** 与 **Linux**（`amd64` / `arm64`）用户：
- 允许用户在同一台设备上同时绑定多个不同厂商网盘账号；
- 支持将本地**任意多个不同路径的目录**分别映射到指定云端目录（无需受限于单一同步根目录）；
- 采用 **Headless 守护进程优先** 架构，将全部状态机、凭据管理、监听与传输收敛于后台守护进程 `syncd`，配套 CLI 工具 `syncctl` 与轻量级原生 GPU 桌面客户端 `syncui`。

---

## 2. 产品边界（目标、非目标与反目标）

### 2.1 核心目标（Goals）
1. **跨平台零 CGO 原生交付**：Windows 与 Linux 双平台统一使用纯 Go 工具链交叉编译，不依赖 Python、Electron 或系统 WebView 运行时。
2. **多网盘、多空间与多账号并发**：原生支持 **OneDrive**（个人/商业主盘、SharePoint 站点文档库、固定共享目录及「与我共享」）、**Google Drive**（My Drive、Shared Drives / 团队盘、固定共享目录及「与我共享」）、**Dropbox**（个人空间、团队根空间、共享/团队文件夹命名空间及「与我共享」）与 **WebDAV**，支持同平台多账号与跨平台多账号并行同步。
3. **自由多目录映射**：任意本机非重叠目录均可独立创建映射绑定到指定云端空间及路径。
4. **三同步模式**：每个映射独立配置为 **实时双向同步（`two_way`）**、**本地到云端单向备份（`backup`）** 或 **云端到本地单向下载（`download`）**。
5. **精细化范围控制**：支持面向目录与独立文件的选择性同步（Selective Sync，含默认全同步 `include` 与默认不同步的按需勾选 `exclude` 两种模式），以及全局/映射级忽略规则、`.gitignore` 解析与 `.syncignore` 目录标记。
6. **可控冲突管理**：支持“冲突队列人工裁决（`queue`）”与“自动改名保留双方（`auto_rename`）”，支持全局默认与单映射覆盖。
7. **无头与界面解耦**：后台服务可独立托管运行；桌面 UI 崩溃、隐藏或退出均不中断后台同步。

### 2.2 明确非目标（Non-Goals）
1. **共享权限与链接管理**：不支持在客户端内生成分享链接、邀请协作者或修改他人访问权限。
2. **Google 在线文档格式转换**：不处理 Google Docs/Sheets/Slides 与 Office 文件互转；Google Drive 后端与共享空间浏览强制跳过原生在线文档（`skip_gdocs=true`）。
3. **Dropbox 共享文件夹自动挂载到个人盘**：不自动调用 `mount_folder` 修改用户个人根目录结构，统一采用非破坏性 `root_namespace` 直接访问或 `shared_with_me` 虚拟空间。
4. **按需加载虚拟盘 / 占位符（Files On-Demand）**：不实现 Windows Cloud Filter API 或 Linux FUSE 虚拟文件系统，仅同步真实本地文件。
5. **未登录公开分享链接（匿名链接下载器）**：聚焦已授权账号下可见的团队空间与「与我共享」条目，不做独立匿名 URL 解析下载器。
6. **文件管理器角标扩展**：不实现 Windows Explorer Shell Overlay 或 Linux Nautilus/Dolphin 角标插件。
7. **macOS 首发交付**：保持路径与平台抽象整洁，但测试门禁与发布产物聚焦 Windows 与 Linux。

### 2.3 反目标（Anti-Goals）
出现以下任意情况均视为违背核心产品要求：
1. **静默丢失用户数据或单向边界越界**：将本地移动、取消同步、大小写碰撞或传输期间的本地并发修改误判为“需要删除/覆盖”；在 `backup` 模式下改写或删除本地文件；或在 `download` 模式下向远端发起上传、新建、移动或删除（包括冲突自动改名或人工裁决）。
2. **未经勾选自动全量拉取或限流风暴**：在用户尚未显式创建映射并勾选条目时自动拉取历史分享；或在 `selective_default = "exclude"` 的映射对账中递归遍历未勾选的共享文件夹引发 API 限流风暴。
3. **状态机泄漏进 UI**：在桌面界面进程中直接访问 SQLite、执行文件监听、刷新 OAuth Token 或裁决同步状态。
4. **重型客户端回归**：引入 WebView / Electron / Chromium 导致包体积或常驻内存膨胀。
5. **并发锁死或阻塞同步**：因 SQLite 锁竞争或单文件路径冲突导致整棵目录树同步停滞。

---

## 3. 系统架构与核心约束

### 3.1 进程拆分与职责边界
系统由三个独立可执行文件组成，职责严格正交：
- **`syncd`（后台守护进程）**：唯一拥有本地文件系统监听、SQLite 持久化状态机、三方规划器、传输执行器、OAuth 刷新、加密凭据库及本地 JSON-RPC 服务端的组件。
- **`syncctl`（命令行客户端）**：面向无头环境、脚本与排障的完整管理 CLI，覆盖全部守护进程与业务操作，支持人类可读表格及 `--json` / NDJSON 事件流输出。
- **`syncui`（原生桌面客户端）**：基于 `github.com/egoist/mygo` 构建的纯 Go 原生 GPU 窗口与系统托盘壳。`mygo` 相关依赖严格隔离在 `internal/ui/view/` 包内，仅通过 `internal/ui/ipcclient/` 与 `syncd` 通信。

### 3.2 持久化与并发模型
- **SQLite 存储引擎**：采用纯 Go 驱动 `modernc.org/sqlite`，初始化开启 `WAL`、`synchronous=NORMAL`、`busy_timeout=5000`、`foreign_keys=ON`、`temp_store=MEMORY` 与 `cache_size=-32000`。
- **单写多读连接池**：写连接池限制 `MaxOpenConns(1)`，读连接池为 `MaxOpenConns(4)`；由 `BatchWriter` 将条目写入/删除按“最多 1000 条或 100 ms 窗口”微批合并提交，并提供显式 `Flush` 屏障。
- **10 张核心数据表**：`accounts`、`mappings`、`selective_rules`、`ignore_rules`、`ignore_options`、`entries`、`conflicts`、`mapping_sync_state`、`activity_events`、`settings`（活动日志默认保留最近 10,000 条或 30 天）。
- **热数据分离**：文件级实时传输字节、速率与 ETA 仅驻留内存 `ProgressBus`，以最高约 10 Hz 节流推送给已订阅客户端，不落盘写入 SQLite。
- **损坏兜底**：启动阶段执行 `PRAGMA quick_check`；若检测到库损坏，将损坏库重命名为 `state.db.corrupt.<timestamp>` 保留现场，重建空快照库并写入恢复告警，绝不静默删除本地或云端数据。

### 3.3 网盘后端与凭据安全
- **内嵌 `rclone/fs` 驱动与原生发现/共享接口**：直接内嵌 `github.com/rclone/rclone/fs` 及其 `drive`、`onedrive`、`dropbox`、`webdav` 四个后端，并复用已有依赖（`google.golang.org/api`、`dropbox-sdk-go-unofficial`）与直接调用 Microsoft Graph HTTP API 提供团队空间发现与「与我共享」适配，不依赖外部 `rclone` 可执行文件，也绝不读取或修改用户主机上的 `~/.config/rclone/rclone.conf`。
- **隔离配置与令牌刷新**：通过内存 `configmap.Mapper` 构造驱动配置，按 `(account_id, remote_drive_id, remote_drive_type, remote_root_id)` 隔离缓存后端实例；无论是 `rclone` 后端还是空间发现与共享包装层触发的 OAuth Token 刷新，均通过 `ConfigSet` 串行原子回写到加密凭据库。
- **加密凭据库与主密钥链**：所有凭据与代理口令以 `AES-256-GCM` 加密保存于 `<DataDir>/credentials.enc`（`0600`）；32 字节主密钥按 `INSYNC_ALT_MASTER_KEY` 环境变量 → systemd `$CREDENTIALS_DIRECTORY/insync-alt-master-key` → OS 原生密钥链（`zalando/go-keyring`） → 本地 `0600` `master.key` 的顺序自动解析，保障桌面与无头自启场景均可免交互解锁。

### 3.4 本地 IPC 通信协议
- **传输通道与权限隔离**：Windows 使用带当前用户 SID ACL 的 Named Pipe（`\\.\pipe\insync-alt-syncd-<user-sid>`）；Linux 使用目录权限 `0700`、套接字权限 `0600` 的 Unix Domain Socket（`$XDG_RUNTIME_DIR/insync-alt/syncd.sock`，回退 `/tmp/insync-alt-<uid>/syncd.sock`）。
- **线协议**：双工 NDJSON 帧（单帧上限 16 MiB），承载 **32 个 JSON-RPC 2.0 方法**（含 `remote.list_drives` 与 `remote.search_sites`）与 **5 类服务端推送事件**（`event.state_changed`、`event.transfer_progress`、`event.conflict_detected`、`event.conflict_resolved`、`event.activity_added`）。

---

## 4. 功能需求详述

### 4.1 账号与认证
1. **多类型账号管理**：支持添加、列出、重认证与移除 OneDrive、Google Drive、Dropbox、WebDAV 账号（WebDAV 支持 `other`、`nextcloud`、`owncloud`、`sharepoint` 供应商选项与用户名密码或 Bearer Token 认证）。
2. **OAuth2 授权流程**：
   - 默认内置 `rclone` 公共 OAuth 参数开箱即用，同时在新增和重认证流程中原生支持用户填写自有 `client_id` / `client_secret`（BYOCID，用于规避公共 GCP/OAuth 项目配额限流，如 `403 RATE_LIMIT_EXCEEDED`）。
   - 启动 `account.start_oauth` 时优先监听 `127.0.0.1:53682` 回环回调地址并给出授权 URL；若端口被占用或处于无头环境（`--headless`），自动提供授权链接并通过 `account.complete_oauth` 手动提交授权码或完整回调 URL 完成绑定。
3. **重认证与安全移除**：
   - `account.reauth` 支持更新 OAuth 自定义凭据、WebDAV 地址/凭据或代理配置，完成后立即失效旧后端实例缓存并重载关联映射。
   - `account.remove` 必须先取消并等待该账号所有进行中的 OAuth 会话结束，停止并清理全部关联映射 Actor 与 `BatchWriter` 缓冲，再级联删除数据库记录与凭据条目。

### 4.2 账号级独立代理
1. **代理模式与配置项**：每个账号可独立配置 `direct`（直连）、`http` 或 `socks5` 代理，包含地址（`host:port`）、可选用户名与密码。
2. **严格环境隔离**：`syncd` 启动时清除进程级 `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` / `NO_PROXY`（含大小写）环境变量，同时 `direct` 模式下的 HTTP 客户端显式清空 `Transport.Proxy`，确保配置为直连的账号绝不会意外走系统环境代理。
3. **全链路生效**：独立代理同时作用于 OAuth 授权换票、远端目录浏览及同步传输全部请求；通过 `account.set_proxy` 或 `account.reauth` 修改后即时失效后端连接缓存并重载映射。
4. **安全与交互语义**：
   - 代理字段与口令加密保存于 `credentials.enc`，绝不存入 SQLite。
   - IPC 查询仅返回脱敏摘要（含 `has_password` 布尔标志），不返回明文密码；编辑账号时留空密码框保留原密码，传入 `clear_password` 则显式清空；切换为 `direct` 自动清除地址与认证信息。
   - 日志、RPC 错误、CLI 输出与 UI 状态均须对代理密码及 `scheme://user:pass@` 内嵌凭据进行脱敏。

### 4.3 目录映射、远端空间与同步模式
1. **任意非重叠目录映射与空间接入**：
   - 允许为任意已认证账号创建一个或多个本地目录映射，通过 `remote_drive_id`、`remote_drive_type`、`remote_root_id` 与 `remote_root` 绑定到多类远端空间：
     - **Google Drive**：主盘（`""`）、团队共享云端硬盘（`team_drive`）、固定共享文件夹（`shared_folder` 配合 `remote_root_id`）及「与我共享」空间（`shared_with_me`）。
     - **OneDrive / SharePoint**：个人/商业主盘（`""` / `personal` / `business`）、SharePoint 站点及文档库（`documentLibrary`，支持站点搜索 `remote.search_sites`，在无 `Sites.Read.All` 或个人版账号下优雅跳过站点发现）、固定共享文件夹（`personal`/`business`/`documentLibrary` 配合 `remote_drive_id` + `remote_root_id`）及「与我共享」空间（`shared_with_me`）。
     - **Dropbox**：个人主空间（`""`）、团队根空间及共享/团队文件夹（`dropbox_namespace` 配合 `remote_drive_id`，通过非破坏性 `root_namespace` 直接访问而不自动挂载到个人根目录）及「与我共享」空间（`shared_with_me`，聚合共享文件夹与独立接收的共享文件）。
     - **WebDAV**：单根空间浏览与映射，支持全部三种同步模式。
   - **路径重叠不变量**：创建或更新映射时强校验并拒绝任何与已有映射相同、互为父子或嵌套的 `local_root`（Windows 下按不区分大小写规范化路径校验）。
   - **基线重置条件（`rootsChanged`）与原子规则写入**：修改映射的 `local_root`、`remote_root`、`remote_drive_id`、`remote_drive_type` 或 `remote_root_id` 任一字段后自动重置该映射快照基线并重新对账；仅变更 `mode`、`backup_delete_remote`、`download_delete_local`、`selective_default`、`conflict_policy`、`poll_interval_sec` 或 `paused` 时保留已同步基线。支持在 `mapping.create` 事务内原子写入 `initial_selective_rules`，以及在 `mapping.update` 事务内原子替换 `selective_default` 与 `selective_rules` 后重载 Actor。
2. **同步模式**：
   - **`two_way`（实时双向同步）**：基于三方快照基线执行双向增、删、改、移动与重命名同步。
   - **`backup`（单向备份，Local → Remote）**：本地为绝对权威。本地新建、修改与移动同步至云端；云端新增、修改、移动或删除**绝不**反向下载、覆盖、移动或删除本地文件。
   - **`backup_delete_remote` 开关**：默认值为 `false`，即本地删除文件后保留云端已备份副本；仅当用户显式开启时才同步删除云端对应副本。若已备份文件在云端意外缺失而本地仍在，下次对账自动重新上传补齐备份。
   - **`download`（单向下载，Remote → Local）**：远端为权威源。拉取远端新增、更新与远端移动/重命名；**绝不**向云端发起上传、新建目录、移动或删除操作。本地新增、本地独占修改及改名副本均安全保留在本地且不回传；若本地存在用户编辑而远端未变更，保留旧 `Base` 锚点以便远端后续变更时准确触发冲突；若已下载文件在本地被删除而远端仍在，下次对账自动重新下载补齐。
   - **`download_delete_local` 开关**：默认值为 `false`，即远端删除已下载文件时仅清理 `Base` 跟踪行并完整保留本地磁盘文件；仅当用户显式开启时才同步删除未修改的本地副本（若本地已有用户修改，则触发 `local_edit_remote_delete` 冲突）。

### 4.4 同步引擎核心语义
1. **三方对账规划器（Base × Local × Remote）**：
   - 每次对账针对单个映射纯内存执行确定性三方比对，生成带拓扑依赖的幂等动作序列（按建目录 → 移动 → 冲突改名 → 传输 → 落库标记 → 自底向上删除排序）。
   - 所有跨平台相对路径统一为 `/` 分隔并规范化为 **UTF-8 NFC**，同时维护小写规范键 `norm_key`；在大小写不敏感文件系统（如 Windows）上检测到远端同路径多大小写变体时自动触发 `path_case_collision` 保护。
   - 在 `download` 模式下禁止通过远端重命名/删除解决大小写碰撞，转而以非破坏性 `case_collision_*` 状态（`case_collision_ignored` / `case_collision_resolved` / `case_collision_auto_renamed`）记录已处理碰撞项的 `RemoteID` / `RemoteETag` 以防止重复告警或无限生成副本；当碰撞条目被取代或移除时自动清理过期的 `case_collision_*` 基线行。
2. **移动与重命名关联**：
   - 本地提取 OS 底层唯一标识（Windows `VolumeSerialNumber + FileIndex`；Linux `Dev + Ino`），远端依赖恒定 `remote_id`：
     - `two_way` 同时启用本地移动（`MoveRemote`）与远端移动（`MoveLocal`）；
     - `backup` 仅启用本地移动（`MoveRemote`）；
     - `download` 仅启用远端移动（`MoveLocal` 开启，`MoveRemote` 关闭，本地移走不会修改远端）。
   - 支持常见编辑器的“写临时文件后原子替换”保存语义，退化为内容更新而非误判删除重建。
   - 支持路径互换等移动环（如 `A ↔ B`），通过临时中转路径与可回滚事务日志（`swapJournal`）完成原子交换，并在启动时清理遗留临时文件或告警人工恢复。
3. **修改时间（ModTime）保留与共享传输校验**：
   - 下载文件先写入本地临时文件并校验字节长度与哈希，再恢复远端文件 `ModTime` 并原子重命名；文件传输完成后**自底向上（由深到浅）**恢复受影响本地目录的远端 `ModTime`，避免子项写入覆盖父目录时间戳。
   - 上传新建远端目录后，若后端实现 `DirModTimeSetter`（如 Google Drive / OneDrive），同步写入本地目录真实 `ModTime`。
   - `shared_with_me` 空间顶层同名条目按 `NormKey` 确定性分组去重（无碰撞保留原名，多条碰撞按 `RemoteID` 升序附加 `[<shortID>]` 后缀）；共享文件夹由对应标准 `rclone` 子存储懒加载缓存，独立共享文件在 Google Drive / OneDrive 下支持核验 `Size` 与修改时间的 HTTP `Range` 断点续传（OneDrive `/content` 重定向自动剥离 `Authorization` 头），在 Dropbox 下通过 `sharing.GetSharedLinkFileContext` 校验完整文件流与真实元数据。
4. **监听、变化订阅、精准扫描与只读提示**：
   - 本地采用 `fsnotify` 递归监听（500 ms 防抖窗口 + 50 ms 文件大小/`mtime` 稳定窗），自动合并连续编辑与 `Create/Modify -> Delete` 短生命周期事件；自动忽略已被同步的本地目录 `Modify` 事件及上限 4096 条路径级去重，防止批量下载反向触发全量重扫。
   - 常规映射（`selective_default == "include"`）远端列表采用 `rclone` `walk.ListR` 批量列举，去除逐文件 `Metadata()` N+1 RPC；当 `selective_default == "exclude"` 时，Coordinator 通过 `TargetedLister.ListTargets`（或通用 `Stat` + 子树 `List` 回退）仅精准探测显式 `include` 路径及必要祖先，未配置任何 `include` 规则时不产生远端列表请求，绝不递归遍历未勾选的共享目录。
   - 支持 `ChangeNotify` 的空间（个人盘、`team_drive`、`dropbox_namespace` 等）按 `remote_root` 及祖先路径过滤通知，不支持的空间（WebDAV、`shared_with_me` 虚拟根）使用可配置轮询（默认 60 秒）；所有启用映射每 15 分钟（可配置）执行一次全量兜底对账。
   - 当 `two_way` 映射在同步中遇到后端返回 `ErrPermissionDenied` 时，写入明确的活动建议日志提示用户将映射切换为 `download` 模式。
5. **并发安全与传输前校验**：
   - 下载使用 `.insync-alt.tmp.<uuid>` 临时文件校验后原子替换；执行计划型 `DeleteLocal`、计划型 `Download` 提交（`executeDownloadWithGuard`）或 `MoveLocal` 前必须重新校验本地文件状态未在扫描后发生并发变更并避免覆盖非同文件目标，发现并发变更时中止破坏性动作并标记重扫，防止静默覆盖未同步的本地修改。

### 4.5 选择性同步与忽略规则
1. **选择性同步（Selective Sync）**：
   - **默认模式（`selective_default`）与文件级粒度**：支持映射配置为 `include`（默认全同步，按规则排除）或 `exclude`（按需勾选 / opt-in：默认排除未显式勾选的路径，仅同步显式 `include` 的文件或目录）。选择性规则（`selective_rules`）同时支持**目录与单个独立文件**，可自动保留所需本地祖先容器目录，并通过 `auto_sync_new_children` 控制部分同步目录新增子项的自动拉取（在 `exclude` 模式下直接勾选某目录时，该目录及其子项默认以该目录规则继承同步；选中 `shared_with_me` 空间时默认预填 `mode = "download"` 与 `selective_default = "exclude"`，确保历史分享与后续他人新分享项均不会自动拉取）。
   - **取消同步安全保护与免误报（`SkipUnsyncProtected`）**：当用户排除或取消勾选曾经同步过的本地目录/文件，而其内部仍存在被忽略文件、未解决冲突或尚未上传的本地文件/修改时，引擎严格拒绝删除该本地副本，仅停止同步并生成活动提示；而在 `selective_default == "exclude"` 模式下，本地根目录中原先存在或用户自建的**未追踪本地文件**（无显式 `exclude` 规则指向且 `Base` 中从未记录过该路径子树）完整保留在本地且**绝不**发射 `SkipUnsyncProtected` 误报。
2. **多层级忽略规则**：
   - **默认内置规则**：`.insync-alt.tmp.*`、`.dropbox`、`.dropbox.attr`、`~$*`、`.~*`、`.DS_Store`、`Thumbs.db`、`desktop.ini`（刻意不默认忽略 `*.lock` 工程锁文件）。
   - **自定义 `.gitignore` 风格规则**：支持 `global` 全局作用域与单 `mapping_id` 作用域配置。
   - **`.gitignore` 递归解析与 `.syncignore` 目录标记**：
     - **配置层级**：全局提供复选框默认开关（默认关闭），单映射提供 `inherit`（继承全局）/ `enabled` / `disabled` 三态覆盖；UI 必须直接展示清晰的功能行为与非破坏性说明。
     - **解析优先级**：内置默认规则 → 全局自定义规则 → 根目录至各级子目录 `.gitignore`（支持 `!` 取反与 1 MiB 单文件上限）→ 单映射自定义规则；`.gitignore` 文件本身正常参与同步。
     - **`.syncignore` 语义**：任一目录中存在常规文件 `.syncignore` 时，同步忽略该目录及其全部下级内容（含 `.syncignore` 自身）；Watcher 对该目录保留浅层监听，移除 `.syncignore` 后立即触发重扫恢复同步。
     - **非破坏性原则**：被 `.gitignore` 或 `.syncignore` 命中的路径仅从后续同步中跳过，**绝不**删除本地或云端已存在的文件。

### 4.6 冲突管理
1. **冲突分类**：覆盖 `local_edit_remote_edit`、`local_edit_remote_delete`、`local_delete_remote_edit` 与 `path_case_collision` 四类冲突；若两端并发编辑最终收口到完全相同的 SHA-256 与大小，自动消除并标记为已同步；目录本身不生成内容冲突。
2. **两种冲突策略（全局默认 + 单映射覆盖）**：
   - **`queue`（默认安全策略）**：将冲突路径入队挂起并推送 `event.conflict_detected`，同目录下其他正常文件继续同步。
     - `two_way` 支持裁决：`keep_local`、`keep_remote`、`keep_both`。
     - `backup` 禁止 `keep_remote`（在 UI、RPC 与 Engine 三层强制拦截），仅支持 `keep_local` 或 `keep_both`（保留云端冲突副本并上传本地）。
     - `download` 禁止 `keep_local`（在 UI、RPC `conflict.resolve` 与 Engine `Coordinator.ResolveConflict` 三层强制拦截并返回 `ipc.CodeConflict`），仅支持 `keep_remote`（下载远端覆盖本地或 `local_edit_remote_delete` 时删除本地）或 `keep_both`（将本地改名为冲突副本后拉取远端或保留本地并清理 `Base`）。处理 `path_case_collision` 时选择 `keep_remote` 不删除远端兄弟大小写，仅确保主条目就绪并将兄弟记为 `case_collision_ignored`；选择 `keep_both` 直接将碰撞兄弟下载为本地冲突副本并记为 `case_collision_resolved`。
   - **`auto_rename`（自动改名保留双方）**：
     - `two_way` 将本地冲突版本改名为 `<stem> (conflict <hostname> <YYYY-MM-DD HHMMSS>)<ext>`（重名追加 `_2`、`_3`）并保留/拉取远端版本；对于 `local_delete_remote_edit` 自动拉回远端新版以防数据丢失。
     - `backup` 通过 `RemoteStore.Move` 将云端冲突版本改名为 `<stem> (cloud conflict <YYYY-MM-DD HHMMSS>)<ext>` 后上传本地版本，不改动任何本地文件。
     - `download` 将本地冲突版本改名为 `<stem> (conflict <hostname> <YYYY-MM-DD HHMMSS>)<ext>` 后拉取远端覆盖原路径并跳过上传分支（绝不回传冲突副本）；对于 `path_case_collision` 直接将碰撞兄弟下载为本地冲突副本名并记为 `case_collision_auto_renamed`（目录碰撞则记录活动告警跳过）。
3. **冲突中心能力**：支持按映射与状态（`pending` / `resolved` / `all`）筛选、对比本地与远端元信息（大小、修改时间、哈希/ETag），以及单条或批量裁决。

### 4.7 守护进程、CLI 与后台托管
1. **`syncd` 守护进程**：
   - 通过进程锁文件（`syncd.lock`）防止同一数据目录多实例冲突；支持 `--data-dir`、`--config-dir`、`--endpoint`、`--log-level`、`--log-file`、`--reconcile-interval`、`--debounce`、`--version`。
   - 结构化 JSON 日志对全部 Token、`client_secret`、密码、Bearer 头与 URL userinfo 进行强制脱敏。
   - **默认平台路径**：
     - Windows：数据目录 `%LOCALAPPDATA%\insync-alt`，配置目录 `%APPDATA%\insync-alt`。
     - Linux：数据目录 `$XDG_DATA_HOME/insync-alt`（默认 `~/.local/share/insync-alt`），配置目录 `$XDG_CONFIG_HOME/insync-alt`（默认 `~/.config/insync-alt`）。
2. **`syncctl` CLI**：完整暴露守护进程状态查询（`ping`/`status`/`watch`/`shutdown`）、账号/代理管理、远端空间发现与浏览（`remote drives --account <id> [--site-id <id>]`、`remote sites --account <id> --query <q>` 及支持 `--remote-drive-type` / `--remote-root-id` 的 `remote ls`）、映射管理（`mapping create` / `update` 支持 `--remote-root-id`、`--mode two_way|backup|download`、`--download-delete-local`、`--selective-default include|exclude` 及 `--include`/`--include-auto`/`--exclude`/`--clear-rules` 原子提交）、选择性同步、忽略配置、冲突解决、活动日志与全局同步控制，全部支持 `--json`。
3. **后台自启托管模板**：提供 Linux `systemd --user` 服务单元（`deploy/linux/insync-alt-syncd.service`，支持 `LoadCredential=` 注入主密钥）与 Windows Task Scheduler 安装/卸载脚本（`deploy/windows/`）。

### 4.8 桌面界面与用户体验（`syncui`）
1. **进程生命周期与拉起语义**：
   - 若启动 `syncui` 时 `syncd` 未运行，自动以分离后台进程拉起同目录或 `PATH` 中的 `syncd` 并建立重连订阅；掉线时显示重连横幅，恢复后全量水合最新状态。
   - 关闭主窗口或 Flyout 面板仅隐藏窗口，保持托盘常驻。
   - 托盘菜单严格区分 **`退出界面`（仅退出 `syncui`，`syncd` 继续后台同步）** 与 **`完全退出（停止 syncd）`（带二次原生警告确认弹窗，确认后调用 `daemon.shutdown` 再退出）**。
2. **托盘与工作区布局**：
   - **系统托盘与 Flyout 快捷面板**：按全局状态（`idle` / `scanning` / `syncing` / `paused` / `conflict` / `degraded` / `offline` / `disconnected`）切换托盘图标、Tooltip 与角标，点击弹出快捷面板展示实时传输进度、一键全部暂停/恢复与快捷进入主面板。
   - **主面板四标签页**：
     - **概览**：KPI 卡片、实时传输、映射摘要、最近活动。
     - **账号与映射**：OAuth/WebDAV/BYOCID/代理配置对话框；新建/编辑映射弹窗集成**远端空间选择器**（展示空间类型徽标、只读标识与推荐提示，OneDrive 支持展开搜索 **SharePoint 站点**并加载站点文档库，切换至 `shared_with_me` 自动预填 `download` + `selective_default="exclude"`）、`two_way`/`backup`/`download` 模式与 `download_delete_local` 开关、同时展示文件与文件夹的云端浏览器（新建且 `selective_default="exclude"` 时以按需勾选清单随映射原子提交 `initial_selective_rules`；`include` 或编辑模式提供「使用此目录」，并支持从 `shared_with_me` 子目录直接固定为独立共享文件夹空间）及本地目录选择器；映射卡片展示空间来源徽标、`download` 模式与 `opt-in` 标记。
     - **选择性同步与忽略**：选择性同步树采用**按需惰性目录展开**（默认仅加载顶层 `Recursive: false`，点击展开目录再拉取单层子项）并**同时渲染目录与文件**，支持在界面草稿态切换 `selective_default`（`include` 切向 `exclude` 时自动将当前可见非排除顶层条目预置为 `include` 草稿，不立即发送 RPC）并在保存时单次原子调用 `mapping.update` 提交；忽略规则编辑器支持全局与映射作用域。
     - **冲突与日志**：策略设置、冲突批量裁决（对 `backup` 禁用 `keep_remote`，对 `download` 在行内与批量操作中禁用 `keep_local` 并显示提示）、活动搜索筛选。
3. **本地化（i18n）、主题切换与统一配置持久化**：
   - **中英文实时切换**：支持简体中文（`zh-Hans`）与英文（`en`）界面实时切换（顶栏按钮与托盘菜单联动）；仅作用于 UI 文本，不翻译 `syncd` 活动日志与后端报错。
   - **深浅主题切换**：支持 `system`（跟随系统）、`light`（浅色）、`dark`（深色）三种模式实时切换。
   - **统一 UI 配置文件**：界面语言偏好（`locale`，空字符串表示跟随系统）与主题设置（`theme`）统一持久化在 `<PathUserData>/config.json` 中（Windows 为 `%APPDATA%\insync-alt\config.json`，Linux 为 `$XDG_CONFIG_HOME/insync-alt/config.json`），采用原子临时文件写入替换，不再使用分散的单文件配置。
   - **原生应用图标**：内嵌高分辨率纯 Go 渲染应用图标与 Windows 多分辨率 `.ico` / PerMonitorV2 manifest 资源。

---

## 5. 非功能需求

1. **性能与资源效率**：
   - 零 CGO 编译；支持 10,000+ 文件级目录树的单机扫描与批量入库，无 `SQLITE_BUSY` 阻塞。
   - 远端列举与变更监听避免 N+1 HTTP 请求；下载与上传期间传输进度节流在内存总线分发，不拖慢核心磁盘同步。
2. **安全性与隐私**：
   - 本地 IPC 端点权限严格限定到当前操作系统用户；`credentials.enc` 与主密钥文件权限限定为 `0600`。
   - 严禁在仓库或发布物中包含任何真实 OAuth 密钥、隐私路径或 `vendor/` 专有二进制/代码。
3. **可靠性与形式化验证**：
   - 遇到 `429` / `503` 与瞬时网络错误时优先遵守 `Retry-After` 并执行带抖动的指数退避；连续失败转为 `degraded` 或 `offline` 并支持手动 `retry_all`。
   - 使用 TLA+ / TLC 对 `syncd` 核心三方对账（完整建模 `two_way`、`backup` 与 `download` 三种同步模式）执行安全性（涵盖 `NoSilentLocalDataLoss`、`BackupNeverMutatesLocal`、`BackupNeverDeletesRemoteWhenDisabled`、`DownloadNeverMutatesRemote`、`DownloadNeverDeletesLocalWhenDisabled`、`UnsyncProtectionHolds`、`NoOrphanSwapLoss`、`ConflictResolutionValid` 等不变量）与协调器生命周期活性（`EventualConvergence`、`NoLostTriggerOnIdle`）进行形式化建模与穷举验证。

---

## 6. 构建、发布与依赖维护

1. **一键构建与打包**：通过 `scripts/build.ps1`（Windows）与 `scripts/build.sh`（Linux/macOS）支持测试验证、当前平台直编与 4 平台全量交叉编译打包（生成 `.zip` / `.tar.gz` 与 `SHA256SUMS.txt`）。
2. **自动化 CI/CD**：`.github/workflows/release.yml` 在 Ubuntu 与 Windows 上执行 `go vet`、`go test`（含 Linux `-race`），在推送 `v*` 标签或手动触发时构建并发布 GitHub Release 产物。
3. **依赖更新策略**：通过 `.github/dependabot.yml` 启用 GitHub 原生 Dependabot，并按生态系统聚合分组（`gomod` 与 `github-actions` 各聚合为单个 PR）。
