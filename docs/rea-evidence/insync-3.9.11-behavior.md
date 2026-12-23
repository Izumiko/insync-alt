# Insync 3.9.11 行为契约提取证据（M0）

> 本文档仅记录从 `vendor/` 中已发布安装包静态提取的**产品行为契约、状态枚举、冲突分类与边界案例**，不包含任何反编译源码、专有二进制切片、OAuth 密钥或本地隐私路径。
> 每条结论均明确标注来源类型：**[seen]**（直接观测到的打包清单、模块名、UI 文案/接口字符串）或 **[inferred]**（基于观测事实的工程推断）。

---

## 1. 分析对象与校验信息

- **主分析包**：`vendor/insync_3.9.11.60043-trixie_amd64.deb` **[seen]**
  - 大小：`163,939,192` 字节（约 163.9 MB）
  - SHA-256：`8b7e68777eb280cac70242505ce36028f279709889a45fcbc1ab1bfeb75d03e1`
  - 控制信息：`Package: insync`、`Version: 3.9.11.60043-trixie`、`Architecture: amd64`、`Installed-Size: 412851` KB（约 413 MB）、`md5sums` 文件总计 `2100` 个。
- **对照参考包**：`vendor/Insync-3.8.11.50514.exe`（`61,095,256` 字节）**[seen]**
  - 为较早的 Windows 参考安装包；本次 M0 行为提取以较新的 3.9.11 版本为准。

---

## 2. 运行时架构与模块边界

### 2.1 打包形态 **[seen]**
- 主可执行程序 `usr/lib/insync/insync`（`3,208,704` 字节）为 **PyInstaller** 打包的 Python 3.9 可执行文件（观测到 `MEI\x0c\x0b\x0a\x0b\x0e` cookie、`pyver: 309`，内嵌 `PYZ-00.pyz` 压缩包 `3,143,609` 字节）。
- 桌面 UI 采用 **PySide2 + Qt5 + QtWebEngine**（包内包含 `PySide2`、`libQt5Quick*.so.5`、`libQt5WebChannel.so.5`）加载单文件前端资源 `usr/lib/insync/ideskui/build/index.html`（`2,624,730` 字节）。

### 2.2 内部模块分层（提取自 `PYZ-00.pyz` 目录表）**[seen]**
- **多云后端抽象层**：`idesksync.cloudbase` / `idesksync.cloudclient` / `idesksync.cloudobj` / `idesksync.cloudutil` / `idesksync.cloudwork`，向下对接具体网盘模块：
  - Google Drive：`ideskgd`（`gdact`, `gdbackup`, `gdclient`, `gdcloud`, `gderrs`, `gdlink`, `gdshare`, `gdsync`, `gdurls`）
  - OneDrive：`ideskod`（`odact`, `odclient`, `odcloud`, `oderrs`, `odshare`, `odsync`, `odutil`）
  - Dropbox：`ideskdx`（`dxact`, `dxclient`, `dxcloud`, `dxerrs`, `dxhasher`, `dxlink`, `dxsync`）
- **本地文件系统与监听层**：`ideskfs`（`fs`, `fserrs`, `fsevents`）、`ideskheadless.fsimpl`、`ideskheadless.fswatcher`、`ideskheadless.inotify_manager`。
- **持久化存储层**：`ideskdb.clientdb`、`ideskcore.settingsdb`、`ideskcore.logsdb`、`idesksync.syncdata`、`idesksync.livedata`。
- **本地 IPC 与 UI API 门面层**：`ideskheadless.unix_socket_server`，以及 `ideskapi` 下的 `accountsapi`、`activityapi`、`backupapi`、`noticeapi`、`progressapi`、`settingsapi`、`syncprefsapi`、`treeapi`。
- **[inferred]**：Python 3.9 + PySide2 + QtWebEngine 的整体打包模式直接导致 413 MB 的安装体积与偏高的运行期内存/启动开销；同时其内部已经按“云驱动 / FS 监听 / 本地 DB / Headless Socket IPC / UI API”划分边界，证明我们在新设计中采用 **Go Headless 守护进程 + 本地 IPC + 原生 GPU UI** 既可保留清晰分层，又能彻底消除运行时笨重问题。

---

## 3. 同步模式与多目录映射契约 **[seen]**

从 `usr/lib/insync/ideskui/build/index.html` 的模式定义、界面提示与版本变更记录提取以下行为契约：

- **双向同步（`2-way sync`）**：
  - 支持任意本地目录与云端目录映射（存在 `sync_to_location`、`sync_from_location`、`set_base_path` 等接口语义）。
  - 支持 **Cloud Selective Sync** 与 **Local Selective Sync**（按子目录树精确勾选同步项），并支持可选开关：
    - `2-way sync new children of partially-synced folders automatically`（对应 `set_auto_sync_partial`）
    - `2-way sync new top-level cloud items automatically`（对应 `set_download_new_root_children`）
- **单向同步 / 备份（`1-way sync` / `Backup`）**：
  - 界面包含 `1-way sync` 与 `Backup & restore` / `Backup now` / `Backup paused` / `get_backup_folders` 语义。
  - 约束提示：**`"1-way sync is available only for top-level folders"`** 且 **`"This is disabled because mixed syncing modes (1-way and 2-way) are not allowed."`** —— 明确禁止在同一映射树内混用单向与双向同步模式。

---

## 4. 冲突分类与裁决机制 **[seen]**

从 `usr/lib/insync/ideskui/build/index.html` 直接观测到 Insync 的四类冲突结构及可选策略：

1. **`LOCAL_EDIT_CLOUD_EDIT`**（`"When conflicts on modification occur"`）
   - `ALWAYS_ASK`（Always ask）
   - `KEEP_LOCAL`（Keep local changes and upload）
   - `KEEP_CLOUD`（Keep cloud changes and download）
2. **`LOCAL_EDIT_CLOUD_DELETE`**（`"When a conflict occurs on a local edit and a cloud deletion"`）
   - `ALWAYS_ASK`（Always ask）
   - `KEEP_LOCAL`（Keep local changes and upload the file to the cloud）
   - `KEEP_CLOUD`（Remove both local and cloud copy of the file）
3. **`LOCAL_DELETE_CLOUD_EDIT`**（`"When a conflict occurs on a local deletion and a cloud edit"`）
   - `ALWAYS_ASK`（Always ask）
   - `KEEP_LOCAL`（Remove both local and cloud copy of the file）
   - `KEEP_CLOUD`（Keep cloud changes and download the file locally）
4. **`LOCAL_EDIT_UNSYNC`**（`"When a conflict occurs on a local edit and an unsync"`）
   - `ALWAYS_ASK`（Always ask）
   - `KEEP_LOCAL`（Keep local changes and upload the file to the cloud）
   - `KEEP_UNSYNC`（Remove local copy of the file and keep the cloud copy as is）

- **交互与配置特征 **[seen]***：
  - 支持按冲突类型设置默认策略（`get_conflict_resolution_option` / `save_conflict_resolution_option`），更改默认设置时提示会影响未解决冲突（`"This will affect unresolved conflicts. Are you sure you want to apply this new setting?"`）。
  - 未自动裁决的冲突进入 **Conflicts** 列表并触发角标提醒（与 **Attention Required** 分区并列）。
- **本项目的扩展设计（基于用户需求）**：
  - Insync 原生冲突选项主要为“询问 / 保留本地 / 保留云端”。本项目在此基础上增加 **`AUTO_RENAME`（`keep_both`，自动改名保留双方版本）** 作为与 **`queue`（冲突队列人工裁决）** 并列的一等策略。

---

## 5. 忽略规则与默认排除 **[seen]**

从 `usr/lib/insync/ideskui/build/index.html` 观测到：
- 用户可自定义 `.gitignore` 风格规则，按文件名或相对路径排除同步项（`get_ignore_rules` / `save_ignore_rules`）。
- 变更记录显示默认忽略清单专门过滤其他同步客户端或临时锁/元文件，例如：
  - 明确列出默认忽略 `.dropbox`、`.dropbox.attr`，以及 Dropbox 上以 `.~` 开头的本地临时文件（`"Ignore local files prefixed with .~ on Dropbox"`）。
  - 同时记录曾从默认忽略中移除 `.lock` 后缀以免误跳用户工程锁文件（`'Removed ".lock" file extension in default ignore list. Files ending in ".lock" can now be synced'`）。

---

## 6. 状态枚举、UI 控制面与现实边缘案例 **[seen]**

### 6.1 状态枚举与控制接口 **[seen]**
- **观测到的状态值**：`SYNCING`、`PAUSED`、`CONFLICT`、`ERROR`、`offline`（另有扫描进度条目 `"scanning progress item"` 与空闲态）。
- **观测到的核心 UI RPC 方法群**：
  - 账号与存储：`add_account`、`remove_account`、`get_account_list`、`get_storages`
  - 同步控制：`set_paused`、`set_storage_paused`、`retry_all`、`sync_to_location`、`sync_from_location`、`set_base_path`
  - 目录树与规则：`get_tree`、`set_css_mode`、`get_ignore_rules`、`save_ignore_rules`、`get_conflict_resolution_option`、`save_conflict_resolution_option`、`get_backup_folders`
  - 状态与消息流：`get_progress_feed`、`get_activity_feed`、`get_notice_feed`、`get_notif_badges`

### 6.2 从 Insync 历史修复记录提取的高危边缘案例（架构设计必须规避）**[seen]**
`ideskui/build/index.html` 内嵌的发布记录暴露了同步引擎最容易踩坑的真实并发场景：
1. **远端重命名/移动 + 本地编辑**（`"Fix Conflicts item appearing when renaming or moving item remotely then editing locally"`）→ 必须靠 `remote_id` + 三方基线关联移动，而非仅靠路径匹配。
2. **本地重命名 + 紧接着编辑**（`"Fix Conflicts item appearing when renaming then editing local files"`）→ 必须靠本地 `file_id`/inode + 防抖窗口合并事件。
3. **本地编辑后立即删除**（`"Fix false positive Conflicts when editing then deleting local files"`）→ Planner 消费前必须先把同一路径的 `edit -> delete` 折叠为 `delete`。
4. **目录不应触发文件修改冲突**（`"Fix conflicts wrongly getting detected for directories"`）。
5. **持续性 503 与瞬时错误**（`"Add an Attention Required item when cloud service is temporarily unavailable (persistent 503 errors)"`）→ 退避耗尽后需将映射标记为降级态并暴露重试入口。
6. **取消同步包含忽略文件或未上传文件的目录**（`"Add an Attention Required item when app did not remove the local folder while unsyncing due to it having children that are still syncing or ignored"`）→ 绝对禁止在未确认时直接递归删除含本地独占文件的目录。
7. **数据库损坏恢复**（`"Improve handling of errors while initializing accounts due to database corruption"`）→ 启动阶段必须做数据库完整性检查并有安全恢复路径。
