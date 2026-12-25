# insync-alt v0.2.0 架构与功能设计文档：团队空间、与我共享与单向下载模式

> **状态**：待用户审批（设计草案，基于 `master` 基线 `703e7c5` 在隔离 worktree 中起草）  
> **目标版本**：v0.2.0  
> **关联文档**：[PRD.md](../../PRD.md) · [v1 架构设计文档](2026-12-23-insync-alt-design.md) · [协作规约](../../../AGENTS.md)

---

## 1. 背景与目标（Intent & Why）

在 v1 中，`insync-alt` 已实现多网盘账号并发、任意非重叠本地目录映射、双向同步（`two_way`）与本地到云端单向备份（`backup`），但仅面向各账号的主驱动器（Google My Drive、OneDrive 主盘、Dropbox 个人空间、WebDAV 指定路径），尚未开放团队空间与「与我共享」的发现与同步能力。

用户核心诉求是：在 v0.2.0 中补齐类似 Insync 的**团队文件夹 / Shared Drives / SharePoint 文档库**与**「共享给我（Shared with me）」**能力——既能在需要协作时进行双向同步，更常见且核心的诉求是**比浏览器网页端更稳定、可断点续传、可增量更新地将收到的共享文件与文件夹按需下载到本地**，同时保持未勾选内容默认不同步。

本次变更为项目级（Project-level）功能演进，贯穿以下模块：`internal/state`、`internal/backend`、`internal/backend/rcloneadapter`、`internal/planner`、`internal/engine`、`formal/SyncCore.tla`、`pkg/ipc`、`internal/rpc`、`cmd/syncctl`、`internal/ui/ipcclient`、`internal/ui/view` 及 `docs/PRD.md`。

---

## 2. 目标、非目标与反目标（Goals, Non-Goals, Anti-Goals）

### 2.1 目标（Goals）
1. **新增单向下载同步模式（`download`：Remote → Local）**：
   - 远端为权威源，拉取远端新增、更新与远端移动/重命名；**绝不**向云端上传、新建、移动或删除任何文件/目录。
   - 新增 `download_delete_local` 开关（默认 `false`）：当远端删除已下载文件时，默认保留本地已有副本，仅在显式开启时同步删除未修改的本地副本。
2. **三大主流网盘的远端空间发现与接入**：
   - **Google Drive**：支持个人盘（`My Drive`）、团队共享云端硬盘（`Shared Drives / Team Drives`）、直接固定的共享文件夹（`shared_folder`）与「与我共享」空间（`shared_with_me`）。
   - **OneDrive**：支持个人/商业主盘、SharePoint 站点搜索及文档库（`documentLibrary`）、直接固定的共享文件夹（`shared_folder`）与「与我共享」空间（`shared_with_me`）。
   - **Dropbox**：支持个人主空间、团队根空间与共享/团队文件夹（通过非破坏性 `root_namespace` 访问，不强行挂载进个人根目录）以及「与我共享」空间（聚合共享文件夹与独立收到的共享文件）。
   - **WebDAV**：保持单根空间浏览能力，自动继承支持 `download` 模式。
3. **默认不同步的按需勾选（Opt-in 选择性同步）**：
   - 支持将映射配置为 `selective_default = "exclude"`（默认排除一切未显式勾选的路径），同时将选择性同步规则扩展至**同时支持目录与单个独立文件**。
   - 选中 `shared_with_me` 空间时默认预填 `mode = "download"` 与 `selective_default = "exclude"`，确保历史大量分享项不会自动触发全量拉取，且他人后续新分享的文件也不会自动下载。
4. **全链路端到端一致性**：
   - `syncd` 引擎与三方规划器、`formal/SyncCore.tla` 形式化验证、`pkg/ipc` + `internal/rpc` 协议、`syncctl` CLI 与 `syncui` 桌面客户端（含 `en.json` / `zh-Hans.json` 完整本地化）全栈协同。

### 2.2 明确非目标（Non-Goals, v0.2.0）
1. **共享权限与链接管理**：不支持在客户端内生成分享链接、邀请协作者或修改他人访问权限。
2. **Google 在线文档格式转换**：保持 `skip_gdocs = true`，不导出/转换 Google Docs/Sheets/Slides。
3. **Dropbox 共享文件夹自动挂载到个人盘**：不自动调用 `mount_folder` 修改用户个人根目录结构，统一采用 `root_namespace` 直接访问或 `shared_with_me` 虚拟空间。
4. **按需占位符虚拟盘（Files On-Demand）**：仍只同步真实本地文件。
5. **未登录公开分享链接（匿名链接下载器）**：本版本聚焦已授权账号下可见的团队空间与「与我共享」条目，不做独立匿名 URL 解析下载器。

### 2.3 反目标（Anti-Goals）
出现以下任意情况均视为设计失败：
1. **`download` 模式反向污染云端**：在任何同步、冲突自动改名或人工裁决路径下向远端发起 `Upload`、`MkdirRemote`、`MoveRemote` 或 `DeleteRemote`。
2. **连接账号或选择空间后自动全量下载历史分享**：未显式创建映射并勾选条目时，绝不自动拉取任何团队盘或「与我共享」文件。
3. **选择性遍历引发限流风暴**：在 `selective_default = "exclude"` 的映射对账期间，绝不递归遍历未勾选的共享文件夹（防止数百个历史共享目录触发 Google/Microsoft/Dropbox API 限流）。
4. **破坏现有核心不变量**：绝不破坏 `local_root` 路径非重叠不变量、`syncui` 与状态机隔离（`TestArchBoundary_UIPackagesIsolated`）、零明文凭据泄漏与无头运行优先原则。

---

## 3. 架构约束（Constraints）

1. **纯 Go 零 CGO 与依赖管理**：全仓保持 `CGO_ENABLED=0` 与 `-mod=readonly` 构建；不保留向后兼容包袱或冗余兼容层；优先复用已有依赖（`github.com/rclone/rclone v1.76.1`、`github.com/dropbox/dropbox-sdk-go-unofficial/v6`、`google.golang.org/api`），不读也不写 `~/.config/rclone/rclone.conf`。
2. **账号级代理全链路一致**：`direct` / `http` / `socks5` 独立代理配置必须作用于全部新增发现接口（Google Drive `drives.list`、Microsoft Graph `/me/drive/sharedWithMe` / `/sites` / `/me/followedSites`、Dropbox Sharing API）与全部共享文件下载传输；`direct` 模式继续严格忽略环境代理变量。
3. **令牌刷新持久化和脱敏**：所有新增发现请求和共享空间访问若触发 OAuth2 Access Token 刷新，必须通过既有 `MemoryConfigMap` → `persistTokenUpdate` 串行回写至 `credentials.enc`；日志、RPC 错误与 UI 报错不得泄漏任何 Token、Client Secret 或代理口令。

---

## 4. 方案对比与选型（Approaches Considered & Chosen）

| 方案 | 核心设计 | 优点 | 缺点与否决原因 |
| --- | --- | --- | --- |
| **方案 1：统一「远端空间」扩展现有 Mapping + Opt-in 选择性同步（已选定）** | 复用并完善 `mappings` 的 `remote_drive_id`/`remote_drive_type` + 新增 `remote_root_id`、`mode="download"`、`download_delete_local`、`selective_default="include\|exclude"`；按需勾选文件与目录。 | 完全复用既有三方引擎、Watcher、`local_root` 非重叠校验、断点续传、冲突中心与托盘进度；允许将多个独立共享文件或共享目录按需拉入同一本地文件夹，也允许将团队盘单独映射到独立目录。 | 需为 OneDrive / Dropbox / Google Drive 的 `shared_with_me` 实现薄封装 `RemoteStore`，并将 `selective_rules` 树与 `Coordinator` 远端扫描扩展到文件级按需拉取。 |
| 方案 2：账号级虚拟总树 + 自动为每个勾选项派生独立映射 | 在账号下渲染统一空间树，点击任意共享文件/目录自动生成子映射。 | 单步点击交互最贴近 Insync。 | 若用户希望把多个共享文件放进同一个本地目录（如 `D:\Downloads\Shared`），会直接违反 `local_root` 不可重叠不变量；且须重写 UI 与 CLI 映射管理模型。 |
| 方案 3：团队盘走 Mapping +「与我共享」另建一次性下载队列 | 仅团队盘使用同步映射；「与我共享」独立维护一次性下载队列与任务表。 | 单个一次性文件下载语义简单。 | 失去增量同步能力（分享者更新文件或往共享文件夹新增内容后无法自动同步）；重复造重试、断点续传、进度推送与持久化轮子。 |

---

## 5. 数据模型与持久化设计（`internal/state`）

### 5.1 `mappings` 表字段扩展
在 [schema.go](file:///d:/WorkSpace/HobbyProjects/insync-alt/.worktrees/feat-shared-download/internal/state/schema.go) 与 [models.go](file:///d:/WorkSpace/HobbyProjects/insync-alt/.worktrees/feat-shared-download/internal/state/models.go) 中对 `Mapping` 结构与 `mappings` 表定义做如下扩展：

| 字段名 | 类型 / 默认值 | 语义与合法值 |
| --- | --- | --- |
| `remote_drive_id`（已有） | `TEXT NOT NULL DEFAULT ''` | 空间标识：Google Shared Drive ID、OneDrive Drive ID（含 SharePoint 文档库及共享文件夹所属 `sharerDriveId`）、Dropbox `shared_folder_id` / 团队 `root_namespace_id`；主盘、Google 固定共享目录与虚拟 `shared_with_me` 根为空。 |
| `remote_drive_type`（已有） | `TEXT NOT NULL DEFAULT ''` | 后端原生空间类型：`""` / `"personal"` / `"business"`（OneDrive 主盘或配合 `remote_root_id` 固定 OneDrive 共享目录）、`"team_drive"`（Google 团队盘）、`"shared_folder"`（Google Drive 固定共享文件夹，配合 `remote_root_id`）、`"documentLibrary"`（OneDrive SharePoint 文档库）、`"dropbox_namespace"`（Dropbox 团队/共享命名空间）、`"shared_with_me"`（「与我共享」虚拟空间）。 |
| `remote_root_id`（新增） | `TEXT NOT NULL DEFAULT ''` | 可选远端对象 ID：用于在 OneDrive（`drive_type` 为分享者的 `"personal"`/`"business"`/`"documentLibrary"`）或 Google Drive（`drive_type` 为 `"shared_folder"`）中直接锚定特定共享文件夹，避免按显示名歧义寻址，且无需探测跨账号 `/v1.0/drives/{id}`。 |
| `mode`（扩展） | `TEXT NOT NULL DEFAULT 'two_way'` | `'two_way' \| 'backup' \| 'download'`。 |
| `download_delete_local`（新增） | `INTEGER NOT NULL DEFAULT 0` | 仅当 `mode == 'download'` 生效；与 `backup_delete_remote` 对称，默认 `false`（远端删除时保留本地已下载文件）。 |
| `selective_default`（新增） | `TEXT NOT NULL DEFAULT 'include'` | `'include' \| 'exclude'`；`'include'` 为传统“默认全同步，按规则排除”；`'exclude'` 为“默认不同步，仅同步显式 `include` 的文件/目录”。 |

### 5.2 表结构升级与状态重置策略
- **[工程决定]** 遵守「不保留迁移脚本框架」原则，不在工程中引入版本化数据库迁移框架；为兼容开发者本地已有的 v1 `state.db`，在 `applySchema` 执行 `CREATE TABLE IF NOT EXISTS` 后，通过一次性的 `PRAGMA table_info(mappings)` 检查缺失列并幂等执行 `ALTER TABLE mappings ADD COLUMN ...` 补齐 `remote_root_id`、`download_delete_local`、`selective_default` 三个带默认值的列。
- `selective_rules` 表无需改动表结构：现有 `(mapping_id, rel_path)` 与 `rule ('include' | 'exclude')` 天然可存储**文件或目录**的相对路径。
- **基线重置条件（`rootsChanged`）**：在 `mapping.update` 中，当 `LocalRoot`、`RemoteRoot`、`RemoteDriveID`、`RemoteDriveType`、`RemoteRootID` 任一发生变更时，设置 `rootsChanged = true` 并调用 `ResetMappingState` 清理旧三方基线；仅修改 `Mode`、`DownloadDeleteRemote`、`DownloadDeleteLocal` 或 `SelectiveDefault` 时**不**清空基线（保留已同步文件锚点，由下一次对账平滑接管）。
- **原子创建与原子更新规则**：
  - `Store.CreateMappingWithRules(ctx, mapping, rules)` 在同一 SQLite 事务中写入映射和 `initial_selective_rules`，确保 `Coordinator.AddMapping` 启动首轮扫描前 opt-in 规则已生效；
  - `Store.UpdateMappingWithRules(ctx, mapping, rules *[]SelectiveRule)` 支持在 `mapping.update` 同一 SQLite 事务内同时更新 `selective_default` 与替换 `selective_rules`，在 `ReloadMappingWithReset` 触发扫描前完成原子切换，彻底消除“先改模式或先改规则导致的竞态误删/误下载”。

---

## 6. 后端发现与远端空间适配（`internal/backend` & `internal/backend/rcloneadapter`）

### 6.1 统一抽象接口扩展（`internal/backend/store.go`）
保持 `RemoteStore` 核心接口最小化（确保 `tests/mockdrive` 无需破坏性重写），通过新增类型与可选接口扩展发现和按需扫描能力：

```go
type RemoteDrive struct {
    ID        string // remote_drive_id
    DriveType string // "", "team_drive", "documentLibrary", "shared_folder", "dropbox_namespace", "shared_with_me"
    RootID    string // 可选 remote_root_id
    Name      string // 展示名称
    WebURL    string
    Owner     string
    ReadOnly  bool
    IsShared  bool
    IsDefault bool
}

type RemoteSite struct {
    ID     string
    Name   string
    WebURL string
}

// TargetedLister 由支持精准路径探测的远端存储实现，用于 selective_default == "exclude" 时避免全盘遍历。
type TargetedLister interface {
    ListTargets(ctx context.Context, remoteRoot string, includePaths []string) ([]RemoteEntry, error)
}
```

`RemoteEntry` 新增非持久化浏览元数据字段（仅用于 `remote.list_tree` 展示与空间跳转，不写入 SQLite `entries`）：
- `ReadOnly bool`
- `Owner string`
- `DriveID string`
- `DriveType string`
- `RootID string`

### 6.2 后端实例缓存键修正（`rcloneadapter.Manager`）
将 `storeCacheKey` 从 `(accountID, remoteDriveID)` 修正为：
```go
type storeCacheKey struct {
    accountID       string
    remoteDriveID   string
    remoteDriveType string
    remoteRootID    string
}
```
确保同一账号下主盘、`team_drive`、`shared_with_me`、以及直接锚定同一 `drive_id` 下不同 `remote_root_id` 的共享目录互不串用缓存实例。

### 6.3 公共代理与令牌刷新构造
新增辅助方法 `Manager.oauthHTTPClient(ctx, credKey, provider, creds, proxyCfg)`，复用与既有 `discoverOneDriveDrive` 一致的逻辑：
- `ProxyModeDirect` 时使用 `NewProxyHTTPClient(proxyCfg)`（显式清空 `Transport.Proxy`）；
- `ProxyModeHTTP` / `ProxyModeSOCKS5` 时设置 `ci.HTTPProxy = proxyURL` 后通过 `fshttp.NewClient(fsCtx)` 构建传输层；
- 使用 `MemoryConfigMap` + `persistTokenUpdate(credKey, tokenJSON)` + `oauthutil.NewClientWithBaseClient` 封装客户端，确保发现接口和共享包装层触发的任何 OAuth Token 刷新均原子落盘到 `credentials.enc`。

### 6.4 重复顶层名称去重规则（三大云盘 `shared_with_me` 统一契约）
在「与我共享」顶层视图中，不同分享者可能分享同名文件或同名文件夹（例如两位同事均分享 `README.md` 或 `资料`）。
- **[工程决定]** 确定性去重规则：
  1. 按大小写不敏感且 UTF-8 NFC 规范化键（`pathutil.NormKey(rawName)`）对全部顶层条目分组；
  2. 当某组仅含 `1` 个条目时，保留原始干净名称（如 `README.md`）；
  3. 当某组含 `≥ 2` 个条目时，按 `RemoteID` 升序排列后，对组内所有碰撞条目附加短 ID 标识：
     - 文件：`<stem> [<shortID>]<ext>`（例如 `README [1a2b3c4d].md`）；
     - 目录：`<name> [<shortID>]`（例如 `资料 [9f8e7d6c]`）；
     - `<shortID>` 默认取去除分隔符后的 `RemoteID` 前 8 个字符，若同一组内前 8 位仍冲突则回退为完整 `RemoteID`。
  4. 所有后续 `Stat` / `ListDir` / `List` / `Download` 均先通过顶层虚拟名称映射表反查真实 `(driveID, targetID, resourceKey, previewURL)`，再调用底层接口。

### 6.5 各网盘具体实现细节

#### 1. Google Drive
- **空间发现（`ListDrives`）**：
  1. 默认主盘：`{ID: "", DriveType: "", Name: "My Drive", IsDefault: true}`；
  2. 团队共享云端硬盘：使用认证 Drive v3 服务分页调用 `Files` 之外的 `svc.Drives.List().PageSize(100)`，映射为 `{ID: d.Id, DriveType: "team_drive", Name: d.Name, IsShared: true}`；
  3. 「与我共享」虚拟空间：`{ID: "", DriveType: "shared_with_me", Name: "Shared with me", IsShared: true}`。
- **`BuildConfigValues` 映射**：
  - `team_drive`：`cfg["team_drive"] = remoteDriveID`；
  - `shared_folder`：`cfg["root_folder_id"] = remoteRootID`；
  - 其他常规空间：`skip_gdocs = "true"` 保持强制开启。
- **`shared_with_me` 存储实现（`gdriveSharedStore`）**：
  - 当 `mapping.RemoteDriveType == "shared_with_me"` 且 `mapping.RemoteRootID == ""` 时返回 `gdriveSharedStore`（实现 `RemoteStore`、`DirLister`、`TargetedLister`）。
  - **顶层列举**：直接调用 Drive v3 `svc.Files.List().Q("sharedWithMe=true and trashed=false").SupportsAllDrives(true).IncludeItemsFromAllDrives(true)`，解析 `id`、`name`、`mimeType`、`size`、`md5Checksum`/`sha256Checksum`、`modifiedTime`、`shortcutDetails`、`resourceKey`、`owners`、`capabilities.canEdit`（用于填充 `ReadOnly = !canEdit`）；对于共享文件夹条目填充 `DriveID = ""`、`DriveType = "shared_folder"`、`RootID = targetID`；自动跳过原生 Google Docs（`application/vnd.google-apps.*` 且非 folder/shortcut），遵循与 `skip_gdocs=true` 一致的策略；若遇到快捷方式（`application/vnd.google-apps.shortcut`），解析目标 ID 与目标类型（悬空快捷方式跳过或标为不可用）。
  - **共享文件夹子树**：为顶层共享文件夹按 `targetID` 懒加载并缓存一个标准 `rclone` `drive` `*Store`（配置 `root_folder_id = targetID`、`resource_key = resourceKey`、`skip_gdocs = "true"`、`shared_with_me = "false"`），复用其全部目录缓存、批量 `ListR` 与断点续传能力，并在返回的 `RelPath` 前拼接顶层去重名。
  - **独立共享文件**：`Stat` 与 `Download` 直接通过 Drive v3 `Files.Get(targetID).SupportsAllDrives(true)`（带 `X-Goog-Drive-Resource-Keys` 请求头）及 `alt=media` + HTTP `Range` 请求实现（支持最多 `maxRangeResumes = 3` 次断点续传并在续传前校验 `Size` 与 `ModifiedTime` 未漂移）。
  - **写入约束与变更通知**：顶层虚拟根禁止写操作（返回 `backend.ErrPermissionDenied`）；`Capabilities().SupportsChangeNotify = false`（因为 Google `changes.list` 对未添加快捷方式到 My Drive 的共享条目不可靠，统一走轮询间隔，默认 60s）；而单个固定 `team_drive` 与 `shared_folder` 保持使用 `rclone` `ChangeNotify` 或轮询。

#### 2. OneDrive / SharePoint
- **空间与站点发现（`ListDrives` & `SearchSites`）**：
  - `SearchSites(ctx, account, query)`：调用 Microsoft Graph `GET /v1.0/sites?search=<escaped>`，返回 `[]RemoteSite`（基于 `oneDriveGraphEndpoint(creds.Region)`，兼容自定义区域与测试 mock 基址）。
  - `ListDrives(ctx, account, siteID)`：
    - 若 `siteID != ""`：请求 `GET /v1.0/sites/{siteID}/drives`，返回该站点下全部文档库（`DriveType = "documentLibrary"`）；
    - 若 `siteID == ""`：
      1. 查询 `/v1.0/me/drive` 与 `/v1.0/me/drives` 获取个人/商业主盘（`IsDefault = (d.ID == meDrive.ID)`）；
      2. Best-effort 查询 `/v1.0/sites/root/drives` 与 `/v1.0/me/followedSites`（最多拉取前 20 个关注站点的 `/drives`），若租户未授予 `Sites.Read.All`（返回 403）或为个人版账号（不支持站点接口），静默跳过站点部分而不报错阻断主流程；
      3. 追加虚拟空间 `{ID: "", DriveType: "shared_with_me", Name: "Shared with me", IsShared: true}`。
- **`BuildConfigValues` 映射**：
  - 无论 `remoteDriveType` 为 `"personal"` / `"business"` / `"documentLibrary"`，当 `remoteDriveID != ""` 与 `remoteDriveType != ""` 时直接写入 `drive_id = remoteDriveID`、`drive_type = remoteDriveType`（不再触发 `discoverOneDriveDrive` 探测 `/v1.0/drives/{id}`，避免跨账号个人分享目录探测受阻）；
  - 当 `remoteRootID != ""` 时写入 `root_folder_id = remoteRootID`（用于直接固定分享者文件夹）；仅当主盘模式且凭据尚未缓存 `DriveID`/`DriveType` 时回退调用 `discoverOneDriveDrive`。
- **`shared_with_me` 存储实现（`oneDriveSharedStore`）**：
  - **顶层列举**：分页请求 `GET /v1.0/me/drive/sharedWithMe`（`NextLink` 翻页），解析 `remoteItem`（若缺失则回退顶层 `id`/`parentReference`）提取 `sharerDriveID = remoteItem.parentReference.driveId`、`sharerDriveType = remoteItem.parentReference.driveType`（缺省回退 `"personal"`/`"business"`）、`targetID = remoteItem.id`、`name`、`size`、`lastModifiedDateTime`、`folder`/`file`、`shared.owner` 与角色权限（`ReadOnly` 提示）；对于文件夹条目填充 `DriveID = sharerDriveID`、`DriveType = sharerDriveType`、`RootID = targetID` 供直接固定跳转使用。自动跳过 OneNote 包对象。
  - **共享文件夹子树**：按 `(sharerDriveID, targetID)` 懒加载并缓存标准 `rclone` `onedrive` `*Store`（配置 `drive_id = sharerDriveID`、`drive_type = sharerDriveType`、`root_folder_id = targetID`），复用 `rclone` 对 OneDrive 共享目录的分片遍历与哈希校验能力。
  - **独立共享文件**：`Stat` 请求 `GET /v1.0/drives/{sharerDriveID}/items/{targetID}`；`Download` 先获取元数据校验后请求 `/v1.0/drives/{sharerDriveID}/items/{targetID}/content`，支持 HTTP `Range` 断点续传（最多 3 次，续传前核对 `Size` 与 `LastModifiedDateTime` 未变化）及 `ProgressFunc` 进度上报。
  - **写入约束与变更通知**：顶层虚拟根及无写权限目标返回 `backend.ErrPermissionDenied`；`Capabilities().SupportsChangeNotify = false`（Graph 共享列表不提供单一全局 `/delta` 游标）。

#### 3. Dropbox
- **空间发现（`ListDrives`）**：
  1. 调用 `users.GetCurrentAccountContext`：若 `RootInfo` 为 `*common.TeamRootInfo`，提供个人空间（`DriveType = ""`）与团队根空间（`ID = TeamRootInfo.RootNamespaceId`, `DriveType = "dropbox_namespace"`, `Name = "Team Space"`）；否则提供个人主空间；
  2. 通过 `dropbox/sharing` SDK 分页调用 `ListFoldersContext` / `ListFoldersContinueContext`，为每个共享/团队文件夹生成 `{ID: entry.SharedFolderId, DriveType: "dropbox_namespace", Name: entry.Name, Owner: ..., ReadOnly: (access_type == viewer || viewer_no_comment), IsShared: true}`；
  3. 追加虚拟空间 `{ID: "", DriveType: "shared_with_me", Name: "Shared with me", IsShared: true}`。
- **`BuildConfigValues` 映射**：
  - `dropbox_namespace`：设置 `cfg["root_namespace"] = remoteDriveID`（不修改用户个人盘挂载结构）。Dropbox 不使用 `shared_folder` 类型：任何带有 `shared_folder_id` 的共享文件夹均直接作为 `dropbox_namespace` 固定（可叠加 `remote_root` 子路径）；而仅含 `PreviewUrl`、没有 `shared_folder_id` 的独立共享文件仅通过 `shared_with_me` 空间访问，不可单独作为目录固定。
- **`shared_with_me` 存储实现（`dropboxSharedStore`）**：
  - **重要技术约束**：核查 `rclone v1.76.1` `backend/dropbox/dropbox.go` 源码确认，当开启 `shared_files=true` 时，`rclone` 不会从 `SharedFileMetadata` 填充文件大小（`Object.Size()` 返回 `0`），把修改时间设为 `TimeInvited`，且 `Object.Open` 拒绝一切 `OpenOptions`（包含 `RangeOption`），这会直接导致 `Store.Download` 的字节长度核对（`short download: got N, want 0`）必然失败。因此 **`dropboxSharedStore` 对独立共享文件不走 `rclone` `shared_files=true`**，而是直接使用仓库已有依赖 `github.com/dropbox/dropbox-sdk-go-unofficial/v6/dropbox/sharing`（搭配账号代理 OAuth HTTP Client）实现：
    1. **顶层列举**：合并 `sharing.ListFoldersContext` 返回的共享文件夹（填充 `DriveID = sharedFolderID`、`DriveType = "dropbox_namespace"`、`RootID = ""`）与 `sharing.ListReceivedFilesContext` 返回的独立共享文件（`DriveID = ""`、`DriveType = ""`、`RootID = ""`），按第 6.4 节规则统一去重；
    2. **共享文件夹子树**：按 `sharedFolderID` 懒加载并缓存标准 `rclone` `dropbox` `*Store`（设置 `root_namespace = sharedFolderID`），复用目录遍历与 `ContentHash`（DropboxHash）元数据能力；
    3. **独立共享文件**：调用 `sharing.GetSharedLinkFileContext(ctx, &sharing.GetSharedLinkMetadataArg{Url: previewURL})` 下载文件流，并从返回的 `sharing.FileLinkMetadata` 读取真实 `Size`、`ServerModified`/`ClientModified` 与 `ContentHash` 进行完整性校验；遇到瞬时断流时从头干净重启重试（不传不支持的 Range 参数）。注意 `Stat` 在下载前若已知 `Size == 0`（因 `ListReceivedFiles` 不含字节数），可通过 `GetSharedLinkMetadataContext` 获取真实 `FileLinkMetadata`（若不可用则返回 `Size: -1` 由下载响应头/元数据补齐），避免 `ProgressFunc` 误报 `0/0` 或长度校验误杀。
  - **变更通知**：`dropbox_namespace`（单个团队/共享文件夹）支持 `rclone` `ChangeNotify`；`shared_with_me` 虚拟根 `Capabilities().SupportsChangeNotify = false`（使用轮询）。

### 6.6 `TargetedLister` 实现策略
所有 `*SharedStore`（以及通用适配器兜底逻辑）支持 `ListTargets(ctx, remoteRoot, includePaths)`:
1. 对 `includePaths` 去重并剪枝（若 `a` 已在集合中，则移除所有 `a/...` 子规则，除非需要局部展开，确保同一目录树最多列出一次）；
2. 若 `includePaths` 为空，立即返回空切片，**不产生任何远端列表请求**；
3. 对每个顶层 `incPath`：
   - 合成并附带从 `remoteRoot` 到 `path.Dir(incPath)` 之间的祖先目录条目（有条件 `Stat` 补全 `RemoteID`/`ModTime`，若缺失则以 `IsDir: true` 合成占位目录以确保 `MkdirLocal` 正常逐级建目录）；
   - 调用 `Stat(ctx, fullIncPath)`：
     - 返回 `ErrNotFound`：跳过该条目（允许 Planner 识别远端已被取消分享或删除）；
     - 文件：直接加入结果集；
     - 目录：将目录本身加入结果集并调用 `List(ctx, fullIncPath)` 拉取该目录完整子树（利用各子 `Store` 的并发列表或 `ListR`）。

---

## 7. 同步引擎：`download` 模式、按需选择性同步与形式化验证

### 7.1 `download` 模式三方对账语义（`internal/planner`）
在 `planner` 中新增与 `planBackupTriple` 严格对称的 `planDownloadTriple`（及 `planMatchedFileDiff` 的 `ModeDownload` 分支）：

| 编号 | Base | Local | Remote | `download_delete_local = false`（默认） | `download_delete_local = true` |
| --- | --- | --- | --- | --- | --- |
| 1 | `~B` | `L` | `~R` | 无操作（保留本地文件，绝不上传） | 无操作（保留本地文件，绝不上传） |
| 2 | `~B` | `~L` | `R` | `Download` / `MkdirLocal` | `Download` / `MkdirLocal` |
| 3 | `~B` | `L` | `R` | 内容相同（同 SHA-256 与大小）→ `MarkSynced`；类型/内容不同 → `local_edit_remote_edit` 冲突 | 同左 |
| 4 | `B` | `L` | `R` | `!lc && !rc` → 无操作（必要时刷新元数据）<br>`lc && !rc` → 无操作（保留本地改动且不回传，保留旧 `Base` 以便远端后续变更时能触发冲突）<br>`!lc && rc` → `Download` 覆盖干净本地<br>`lc && rc` → 内容一致则 `MarkSynced`，否则触发 `local_edit_remote_edit` 冲突 | 同左 |
| 5 | `B` | `L` | `~R` | `MarkSynced(Local=nil, Remote=nil, Base=b)`（**仅清理 `Base` 跟踪行，完整保留本地磁盘文件**；清理后下轮变为第 1 类状态，若远端日后重新出现同名文件则进入第 3 类安全冲突比对） | 若为目录或未改动的本地文件 → `DeleteLocal`；若本地已被用户修改 → 触发 `local_edit_remote_delete` 冲突 |
| 6 | `B` | `~L` | `R` | `Download` / `MkdirLocal`（本地被删而远端仍在时自动重新下载补齐，与 `backup` 远端缺失重传完全对称） | 同左 |
| 7 | `B` | `~L` | `~R` | `MarkSynced`（清理 `Base` 行） | 同左 |
| 8 | `~B` | `~L` | `~R` | 无操作 | 无操作 |

- **移动/重命名关联**：
  - `isRemoteMovedFromBase`：**在 `two_way` 与 `download` 均开启**（`mode != state.ModeBackup`）。当远端移动或重命名已同步文件/目录且目标本地位置空闲时，生成 `MoveLocal` 直接本地重命名，避免大文件重新下载。
  - `isLocalMovedFromBase`：**仅在 `two_way` 与 `backup` 开启，在 `download` 模式关闭**（绝不生成 `MoveRemote`）。若用户在本地把已下载文件移走（原地 `~L`、新路径 `L'`），则原地按第 6 行补齐下载、新路径按第 1 行保留本地，不触碰云端。
- **冲突处理（`download` 模式）**：
  - **`queue`（默认）**：生成 `RecordConflict`；裁决仅允许 **`keep_remote`**（下载远端覆盖本地，或在 `local_edit_remote_delete` 时删除本地）或 **`keep_both`**（将本地版本改名为冲突副本后下载远端，或在 `local_edit_remote_delete` 时改名保留本地并清除 `Base`）；**在 UI、RPC 与 Engine 三层严格拦截 `keep_local`**。
  - **`auto_rename`**：
    - **[工程决定]** 冲突副本命名直接复用 `pathutil.LocalConflictName`（`<stem> (conflict <hostname> <YYYY-MM-DD HHMMSS>)<ext>`，碰撞追加 `_2`、`_3`）。
    - **`executeAutoRenameLocalConflict` 隔离修改**：当 `mapping.Mode == state.ModeDownload` 时，将本地冲突文件改名为冲突副本后**跳过上传分支（绝不调用 `executeUpload` / `uploadDirTree`）**；该冲突副本因不在 `Base` 且不在 `Remote`，后续永远落入第 1 行安全留存本地。
- **大小写碰撞保护（`path_case_collision` on `download`）**：
  - 由于 `download` 模式禁止调用 `MoveRemote` 或 `DeleteRemote`，在大小写不敏感本地文件系统（如 Windows）上检测到远端同时存在多个仅大小写不同的条目（选举 `primary` 后剩余 `sec`）：
    - 在 `resolveRemoteCaseCollisions` 前先检查是否存在 `Base` 记录 `b` 满足 `strings.HasPrefix(b.SyncState, "case_collision_")` 且 `!hasRemoteChanged(b, sec, false)`；若已处理过且远端未变更，则跳过，**避免每轮扫描重复告警或无限递增生成 `_2`/`_3` 本地冲突副本**。
    - **`queue` 策略**：记录 `ConflictPathCaseCollision` 冲突；人工裁决选择 `keep_remote` 时在 `download` 模式下跳过 `clearCollidingRemoteCasings`（不删除远端兄弟大小写），仅确保 `primary` 本地就绪并把 `sec.RelPath` 写入 `Base`（`SyncState = "case_collision_ignored"`）；选择 `keep_both` 时直接将 `sec` 下载到本地 `LocalConflictName` 并写入 `Base`（`SyncState = "case_collision_resolved"`）。
    - **`auto_rename` 策略**：不移动远端文件，直接将 `sec` 下载到本地 `LocalConflictName`（若 `sec` 为目录则写活动告警并标记跳过），并将 `sec.RelPath` 写入 `Base`（`SyncState = "case_collision_auto_renamed"`）记录其 `RemoteID`/`RemoteETag` 以防重复下载。

### 7.2 Opt-in 文件与目录选择性同步（`selective_default == "exclude"`）
1. **`selectiveEvaluator` 求值逻辑（`internal/planner/planner.go`）**：
   - `newSelectiveEvaluator(rules, defaultExclude, caseInsensitive)`；
   - `match(relPath)` 沿路径从自身向上逐级匹配最深层规则（Exact → 最近祖先）；命中则返回 `(r.Rule == SelectiveExclude, r.RelPath)`；若整条路径链均未命中任何规则，返回 `(defaultExclude, "")`。
   - `isExcluded(relPath, isDir)`：若 `match` 结果为排除且 `isDir == true && hasIncludedDescendant(relPath)`，返回 `false`（允许创建所需的本地祖先容器目录）；否则返回排除结果。
   - **单文件规则与 `AutoSyncNewChildren` 语义**：
     - 选中单个文件（如 `Shared/report.pdf` `include`）：仅匹配该文件及其祖先目录容器，`Shared/` 下其他文件与其他子目录均命中默认 `exclude` 而不同步。
     - 选中文件夹（如 `Shared/TeamA` `include`）：`Shared/TeamA` 及其全部已有/未来新增子文件均以 `Shared/TeamA` 作为最近匹配规则而自动同步；若同时为 `Shared/TeamA/Archive` 设置 `exclude`，则 `Archive` 子树被排除。
2. **避免 `planSelectiveUnsync` 误报历史本地文件（关键边界修正）**：
   - 在 `selective_default == "exclude"` 的映射中，用户的本地目录（例如 `D:\Downloads\Shared`）可能原本就有本地文件或用户自建了新笔记文件（`inBase == false` 且 `rulePath == ""` 且 `!hasBaseUnderRoot`）。
   - 修改 `planSelectiveUnsync`：对命中排除但**没有任何显式 `exclude` 规则指向它或其祖先（`rulePath == ""`）且 `Base` 中从未记录过该路径及子树（`!hasBaseUnderRoot(root)`）** 的纯本地已有文件，保持本地完全不动且**不再发射 `SkipUnsyncProtected` 活动告警**；只有当曾同步过的路径被取消勾选或存在显式 `exclude` 规则下包含本地改动/忽略文件/未决冲突时，才触发 `SkipUnsyncProtected` 保护与告警。
3. **只读误配双向模式提示**：
   - 在 `Coordinator.failPass` 中，若 `m.Mode == state.ModeTwoWay` 且错误匹配 `errors.Is(err, backend.ErrPermissionDenied)`，追加一条明确的活动建议日志（提示远端可能是只读共享目录，建议将映射模式切换为 `download`）。
4. **`Coordinator` 精准远端列举**：
   - 当 `m.SelectiveDefault == state.SelectiveDefaultExclude` 时，从 `selectiveRules` 中提取所有 `Rule == SelectiveInclude` 的路径；若远程存储实现 `TargetedLister`，调用 `ListTargets(ctx, remoteRoot, includePaths)`；否则在 `Coordinator` 中使用通用 `Stat` + 子树 `List` 逻辑完成同样按需扫描。
   - 仅当 `m.SelectiveDefault == state.SelectiveDefaultInclude`（默认模式）时才调用全量 `remote.List(ctx, remoteRoot)`。

### 7.3 形式化验证扩展（`formal/SyncCore.tla`）
扩展 `formal/SyncCore.tla` 与 `formal/SyncCore.cfg`：
- 状态变量 `mode \in {"two_way", "backup", "download"}`、`downloadDelLocal \in BOOLEAN`；
- 在 `ComputePlan`、`PlanSingleTriple`、`PostMove`、`StepExecute`、`ResolveConflict` 与 `PathConverged` 中完整建模 `download` 分支（`IsRemoteMove` 开启、`IsLocalMove` 关闭、`auto_rename_local` 在 `download` 下不回传）；
- 新增安全不变量并通过 TLC 穷举验证：
  - `DownloadNeverMutatesRemote`：`mode = "download" => \A i \in 1..Len(planQueue) : planQueue[i].kind \notin {"upload", "mkdir_remote", "move_remote", "delete_remote", "auto_rename_remote"}`，且 `ResolveConflict` 拒绝 `keep_local`；
  - `DownloadNeverDeletesLocalWhenDisabled`：`(mode = "download" /\ ~downloadDelLocal) => ...`（当不存在选择性同步排除删除时，远端删除不产生 `delete_local`）；
  - 既有 `NoSilentLocalDataLoss`、`UnsyncProtectionHolds`、`NoOrphanSwapLoss` 在 `download` 模式下同样保持成立。

---

## 8. IPC 协议、CLI（`syncctl`）与桌面端（`syncui`）

### 8.1 IPC 线协议与 RPC 方法（`pkg/ipc/protocol.go` & `internal/rpc/`）
在现有 30 个 JSON-RPC 方法基础上新增 **2 个发现方法（总计 32 个方法）** 并扩展现有 DTO（不引入旧版兼容别名）：

1. **新增方法**：
   - `remote.list_drives`（参数 `{account_id, site_id?}` → 结果 `{drives: []RemoteDriveInfo}`）
   - `remote.search_sites`（参数 `{account_id, query}` → 结果 `{sites: []RemoteSiteInfo}`）
2. **扩展方法与结构体**：
   - `RemoteListTreeParams` 新增 `remote_drive_type`、`remote_root_id`；`RemoteTreeEntry` 新增 `read_only`、`owner`、`drive_id`、`drive_type`、`root_id`；
   - `MappingInfo` / `MappingCreateParams` / `MappingUpdateParams` 新增 `remote_root_id`、`download_delete_local`、`selective_default`；
   - `MappingCreateParams` 新增可选 `initial_selective_rules []SelectiveRuleDTO`（与映射在同一事务中原子创建）；
   - `MappingUpdateParams` 新增可选 `selective_rules *[]SelectiveRuleDTO`（非 `nil` 时与 `UpdateMapping` 在同一事务中原子替换规则后再重载 Actor）；
   - `conflict.resolve`（及 `engine.Coordinator.ResolveConflict`）在 `m.Mode == state.ModeDownload && resolution == "keep_local"` 时返回 `ipc.CodeConflict`。

### 8.2 `syncctl` 命令行支持（`cmd/syncctl/`）
严格沿用现有 `syncctl` 命名风格与 flag 规范（不新增兼容别名，也不破坏现有命令接口）：
- 新增命令：
  - `syncctl remote drives --account <id> [--site-id <id>]`
  - `syncctl remote sites --account <id> --query <q>`
- 扩展现有 `syncctl remote ls --account <id>`：保留原命令名与 `--account` / `--remote-drive-id` / `--path` / `--recursive`，新增 `--remote-drive-type` 与 `--remote-root-id`；
- 扩展现有 `syncctl mapping create` / `update`：保留 `--remote-drive-id` / `--remote-drive-type`，新增 `--remote-root-id`、`--mode two_way|backup|download`、`--download-delete-local`、`--selective-default include|exclude`、以及规则参数 `--include <rel_path>` / `--include-auto <rel_path>` / `--exclude <rel_path>`（`update` 另支持 `--clear-rules` 与映射变更原子提交）。

### 8.3 `syncui` 桌面界面设计（`internal/ui/view/` & `internal/ui/ipcclient/`）
1. **新建 / 编辑映射弹窗（`accounts_mappings.go`）**：
   - **远端空间选择器**：选定账号后自动异步调用 `remote.list_drives` 加载该账号可用空间列表（显示空间类型徽标：个人主盘 / 团队盘 / SharePoint / 共享文件夹 / 与我共享，以及只读标签）。若账号为 `onedrive`，展示可展开的「搜索 SharePoint 站点」输入与站点结果选择，选定站点后再拉取该站点下的文档库。
   - **智能默认与自由覆盖**：切换到 `shared_with_me` 时，默认将 `mode` 设为 `download`、`selective_default` 设为 `exclude`（用户仍可在可写场景下手动切回 `two_way` 或 `include`）。
   - **同步模式与安全选项**：`Mode` 下拉框包含 `two_way` / `backup` / `download`；当选择 `download` 时展示「远端删除时同步删除本地未修改文件（`download_delete_local`）」复选框（默认不勾选）。
   - **云端浏览器（同时展示文件夹与文件）**：
     - 当 `selective_default == "include"` 时：支持浏览进入子目录并点击「使用此目录（Use This Folder）」。若当前空间为 `team_drive` / `documentLibrary` / `dropbox_namespace` / 主盘，保持原空间 `(RemoteDriveID, RemoteDriveType, RemoteRootID)` 并将 `RemoteRoot` 设为当前浏览相对路径；若当前浏览起点在 `shared_with_me` 内某可固定共享文件夹（顶层条目携带非空 `DriveType` 或 `RootID`）中，则自动将映射切换固定到该共享文件夹的 `(DriveID, DriveType, RootID)` 并将 `RemoteRoot` 设为该共享文件夹内的相对路径（停留在共享文件夹顶层时 `RemoteRoot` 为空）；若停留在 `shared_with_me` 虚拟根目录，则保持 `shared_with_me`。
     - 当 `selective_default == "exclude"`（按需勾选）时：云端列表中**同时列出目录与文件**并提供复选框（进入任意目录惰性加载该层条目），用户勾选需要下载的单个文件或文件夹（支持跨多层级分别勾选并显示已选条目计数），点击创建映射时通过 `initial_selective_rules` 一次性提交，立即只拉取所选文件/目录。
2. **映射卡片与概览展示**：
   - 映射列表中清晰展示空间来源标签（如团队盘名 / SharePoint 库名 / 与我共享 / 已固定共享目录）与 `download` 模式徽标。
3. **选择性同步标签页（`rules.go`）**：
   - 将原强制 `Recursive: true` 全树加载重构为**按需惰性目录展开**（先加载根层 `Recursive: false`，点击展开某文件夹时再请求该文件夹单层子项，兼顾含海量共享文件的大目录性能）；
   - 树节点**同时渲染目录与文件**（带文件夹/文件图标或徽标区分），支持在 `include`（默认同步、勾选排除）与 `exclude`（默认不同步、勾选包含）两种模式下切换并给出清晰提示文案；
   - **[工程决定]** 切换 `selective_default` 下拉/分段开关仅修改 UI 草稿状态并点亮未保存标记（不立即发 RPC）：从 `include` 切向 `exclude` 时，草稿自动将当前可见的未排除顶层条目预置为 `include` 勾选态（并提示取消勾选已有本地目录将在保存后移除未修改的本地副本，受 `SkipUnsyncProtected` 保护）；点击「保存选择性规则」时，通过单次原子 `mapping.update`（同时提交 `selective_default` 与 `selective_rules`）生效，避免先切模式后改规则的竞态窗口。
4. **冲突中心（`conflicts_activity.go`）**：
   - 识别 `download` 映射并禁用单行与批量「保留本地（`keep_local`）」按钮，显示“单向下载映射已禁用保留本地”提示。
5. **i18n 本地化（`en.json` / `zh-Hans.json`）**：
   - 同步补齐所有新增文案键（`mode.download`、空间类型、站点搜索、按需勾选、`download_delete_local`、冲突禁用提示等），确保 `TestI18nCatalogCompleteness` 零缺漏通过。

---

## 9. 测试与验证策略（Testing & Verification）

1. **单元测试**：
   - `internal/state`：新列 CRUD、默认值、`selective_default` 校验、`CreateMappingWithRules` 事务原子性、旧库 `ALTER TABLE` 幂等补列。
   - `internal/planner`：`planDownloadTriple` 全 8 种状态、`MoveLocal` 远端移动关联、本地移动不触发 `MoveRemote`、`download_delete_local` 开关行为、`path_case_collision`（`queue` / `auto_rename` 不触发远端修改）、opt-in 文件级/目录级 `selectiveEvaluator` 与 `planSelectiveUnsync` 历史本地文件免误报。
   - `internal/engine`：`download` 模式全流程集成测试（验证零远端写/删/改调用、冲突 `keep_remote`/`keep_both` 正常而 `keep_local` 被拒绝、`auto_rename` 不上传副本）、`TargetedLister` 仅探测选中路径不扫描未选共享文件夹、只读 `two_way` 报错建议。
   - `internal/backend/rcloneadapter`：基于 `httptest.Server` 构造 Google Drive（`drives.list` + `sharedWithMe=true` 同名去重 + 文件夹 `rclone` 委托 + 单文件 Range 续传）、OneDrive（`/sites` + `/me/drive/sharedWithMe` + 403 降级 + 文件夹 `rclone` 委托 + 单文件 Range 续传）、Dropbox（`sharing/list_folders` + `root_namespace` + `sharing/list_received_files` + `GetSharedLinkFile` 完整流校验）测试；验证 `storeCacheKey` 隔离、OAuth 令牌刷新回写与代理强制隔离。
   - `internal/rpc`、`cmd/syncctl`、`internal/ui/view`、`tests/contract`：32 个 IPC 方法契约校验、CLI 参数解析、UI 状态隔离与 i18n 完整性。
2. **形式化验证**：更新 `formal/SyncCore.tla` / `SyncCore.cfg` 并运行 TLC 验证 `DownloadNeverMutatesRemote` 等全部不变量与活性。
3. **构建与文档门禁**：
   - `CGO_ENABLED=0 go vet -mod=readonly ./...`
   - `CGO_ENABLED=0 go test -mod=readonly -count=1 ./...`（引擎与状态包追加 `-count=5`）
   - Windows 与 Linux `amd64` 交叉编译验证
   - 实施完成时同步修订 [docs/PRD.md](../../PRD.md) 对应章节（直接归位更新，不写流水账）。

---

## 10. 留给实施者的事项（What's Left to the Builder）

1. `internal/backend/rcloneadapter` 内部具体文件拆分（如 `discover.go`、`shared_common.go`、`gdrive_shared.go`、`onedrive_shared.go`、`dropbox_shared.go`）。
2. `syncui` 弹窗与树形列表中空间徽标、文件图标及惰性展开交互的具体控件排版与 `styles.go` 样式细节。
3. 实施计划中各个里程碑与任务拆分的先后顺序与提交粒度。
