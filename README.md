# insync-alt

基于纯 Go（`CGO_ENABLED=0`）构建的跨平台轻量级多网盘桌面同步工具，支持 **Windows** 与 **Linux**（`amd64` / `arm64`）。

采用 **Headless 守护进程优先** 架构：核心状态机、文件监听、OAuth 刷新与并发传输全部收敛在后台守护进程 `syncd` 中，配套命令行工具 `syncctl` 与基于 [`egoist/mygo`](https://github.com/egoist/mygo) 的原生 GPU 桌面界面/系统托盘 `syncui`。

---

## 核心特性

- **纯 Go 零 CGO 交付**：单语言工具链直接交叉编译 Windows 与 Linux 原生二进制，无需 Python、Electron 或 WebView 运行时。
- **多网盘与多账号**：直嵌 `rclone/fs` 驱动支持 **OneDrive**、**Google Drive**（自动设置 `skip_gdocs=true` 跳过原生在线文档）、**Dropbox** 与 **WebDAV**；内置开箱即用 OAuth 参数，同时支持自有 `client_id` / `client_secret`（BYOCID）与无头环境手动回调登录。
- **任意多目录自由映射**：同一账号或不同账号可绑定多个本地目录到指定云端目录（自动校验并禁止目录相互嵌套或重叠）。
- **团队空间、SharePoint 与「与我共享」**：通过 `remote.list_drives` 与 `remote.search_sites` 发现 Google Shared Drives、OneDrive / SharePoint 文档库、Dropbox Team Space 与各平台「与我共享」空间，支持固定子目录或按条目接入。
- **三同步模式**：
  - `two_way`：基于三方快照基线（Base × Local × Remote）的实时双向同步，支持基于 OS `file_id` / `inode` 的移动与重命名关联、Unicode NFC 归一化与大小写碰撞检测。
  - `backup`：本地 → 云端单向备份（默认 `backup_delete_remote=false`，本地删除不联动删云端备份，严禁静默覆盖或改写本地文件）。
  - `download`：云端 → 本地单向下载（默认 `download_delete_local=false`，云端删除不联动删本地副本，严禁对远端产生任何写操作）。
- **选择性同步与忽略规则**：支持默认包含或默认排除（opt-in 文件与文件夹粒度）的 `selective_rules`，以及全局与单映射级 `.gitignore` 风格忽略规则（默认内置过滤临时文件、Office 锁文件及系统垃圾文件）。
- **可控冲突处理**：支持全局默认或单映射覆盖两种策略：
  - `queue`：挂起冲突路径进入冲突队列，按模式约束可选择 `keep_local`（`download` 模式下禁用）、`keep_remote`（`backup` 模式下禁用）或 `keep_both`。
  - `auto_rename`：自动改名保留双方版本并记录活动日志。
- **凭据隔离与无头自启**：不读取也不修改 `~/.config/rclone/rclone.conf`；凭据使用 `AES-256-GCM` 加密保存，主密钥按 `INSYNC_ALT_MASTER_KEY` 环境变量 → systemd `LoadCredential` → OS 原生密钥链 → 本地 `0600` `master.key` 顺序解析。
- **UI 与守护进程解耦**：关闭窗口仅隐藏到系统托盘，退出或强杀 `syncui` 均不会中断同步；重新打开 `syncui` 可自动拉起并重连 `syncd` 恢复完整状态。

---

## 组件与目录结构

| 路径 | 说明 |
| --- | --- |
| `cmd/syncd` | 后台同步守护进程，负责文件监听、调度、对账与本地 JSON-RPC 2.0 服务端 |
| `cmd/syncctl` | 命令行管理工具，支持文本表格与 `--json` / NDJSON 事件流 |
| `cmd/syncui` | 原生桌面 UI 与系统托盘（`egoist/mygo`，Windows 下以无控制台窗口模式构建） |
| `pkg/ipc` | 本地 IPC 传输（Windows Named Pipe / Linux Unix Domain Socket）与协议定义 |
| `internal/` | 状态库（`state`）、监听（`watcher`）、忽略（`ignore`）、规划器（`planner`）、后端（`backend`）、引擎（`engine`）、RPC（`rpc`）及 UI 客户端/视图（`ui/ipcclient`、`ui/view`） |
| `deploy/` | Linux `systemd --user` 与 Windows Task Scheduler 后台托管脚本与说明 |
| `scripts/` | Windows（`build.ps1`）与 Linux（`build.sh`）一键构建与打包脚本 |
| `tests/` | 可编程模拟网盘（`mockdrive`）与 IPC/恢复契约测试（`contract`） |
| `docs/` | 架构设计文档与里程碑实现计划 |

---

## 快速构建（一键脚本）

### 前置要求

- **Go `1.27.5+`**（纯 Go `CGO_ENABLED=0` 构建，无需安装 C 编译器或 WebView 依赖）
- 若需使用 `--package` / `-Package` 打包全部平台发布包：Linux 端需要 `tar`、`zip` 与 `sha256sum`（或 `shasum`）；Windows 端使用内置 PowerShell `Compress-Archive` 与系统 `tar`。

### Windows（PowerShell）

```powershell
# 仅构建当前宿主平台二进制到 dist\<os>-<arch>\
.\scripts\build.ps1

# 构建前先执行 go vet 与 go test，再构建当前平台
.\scripts\build.ps1 -Test

# 一键交叉编译全部 4 个目标平台并生成压缩包与 SHA256SUMS.txt
.\scripts\build.ps1 -All -Package

# 指定版本号与特定目标平台
.\scripts\build.ps1 -Targets windows/amd64,linux/amd64 -Package -Version v0.1.0
```

### Linux / macOS（Bash）

```bash
# 仅构建当前宿主平台二进制到 dist/<os>-<arch>/
./scripts/build.sh

# 构建前先执行 go vet 与 go test，再构建当前平台
./scripts/build.sh --test

# 一键交叉编译全部 4 个目标平台并生成压缩包与 SHA256SUMS.txt
./scripts/build.sh --all --package

# 指定版本号与特定目标平台
./scripts/build.sh --target linux/amd64 --target windows/amd64 --package --version v0.1.0
```

> **提示**：仓库根目录预留的 `vendor/`（已忽略）用于存放参考文件而非 Go vendor 依赖。手动执行 `go build`、`go vet`、`go test` 时请务必加上 `-mod=readonly` 与 `CGO_ENABLED=0`（`-race` 测试除外）。

---

## 快速使用

### 1. 桌面模式（`syncui`）

将编译产物中的 `syncd`、`syncctl`、`syncui` 放在同一目录（或加入 `PATH`）后，直接运行 `syncui`（Windows 下为 `syncui.exe`）：

- 若 `syncd` 尚未运行，`syncui` 会自动在后台以分离进程启动同目录或 `PATH` 中的 `syncd` 并建立长连接。
- 常用参数：`--endpoint <path>`、`--syncd-bin <path>`、`--no-autostart`、`--version`。

### 2. 无界面模式（`syncd` + `syncctl`）

启动后台守护进程：

```bash
syncd --log-level info
```

`syncd` 常用参数：`--data-dir`、`--config-dir`、`--endpoint`、`--log-level`（`debug|info|warn|error`）、`--log-file`、`--reconcile-interval`、`--debounce`、`--version`。

通过 `syncctl` 管理账号、映射与同步状态（支持 `--json` 输出与 `--endpoint` / `--timeout` 全局参数）：

```bash
# 检查守护进程状态与实时监听事件
syncctl ping
syncctl status
syncctl watch --events state_changed,transfer_progress

# 添加 OAuth 网盘账号（drive / onedrive / dropbox）
syncctl account start-oauth --provider drive --name "My Google Drive"
# 无浏览器或 53682 端口不可用时可使用 --headless 并手动完成回调：
# syncctl account complete-oauth --session <session_id> --code "<code-or-callback-url>"

# 添加 WebDAV 账号（推荐通过环境变量传入密码）
export WEBDAV_PASS="your-password"
syncctl account add-webdav --name "NAS" --url "https://dav.example.com/remote.php/dav/files/user" --user alice --pass-env WEBDAV_PASS

# 发现团队空间 / SharePoint 站点，浏览远端目录并创建本地映射（two_way / backup / download）
syncctl remote drives --account <account_id>
syncctl remote sites --account <account_id> --query <keyword>
syncctl remote ls --account <account_id>
syncctl mapping create --account <account_id> --local /path/to/local --remote /Work --mode two_way

# 配置选择性同步与忽略规则
syncctl selective set --mapping <mapping_id> --exclude Archive
syncctl ignore set --scope <mapping_id> --pattern "*.tmp"

# 查看与解决冲突
syncctl conflict list --status pending
syncctl conflict resolve --id <conflict_id> --resolution keep_both

# 触发扫描 / 全局暂停 / 恢复 / 重试
syncctl sync scan
syncctl sync pause-all
syncctl sync resume-all
syncctl sync retry-all
```

---

## 默认路径与后台托管

| 平台 | 数据目录（`state.db` / `credentials.enc` / `syncd.lock`） | 配置目录 | 默认 IPC 端点 |
| --- | --- | --- | --- |
| Windows | `%LOCALAPPDATA%\insync-alt` | `%APPDATA%\insync-alt` | `\\.\pipe\insync-alt-syncd-<user-sid>` |
| Linux | `$XDG_DATA_HOME/insync-alt`（默认 `~/.local/share/insync-alt`） | `$XDG_CONFIG_HOME/insync-alt`（默认 `~/.config/insync-alt`） | `$XDG_RUNTIME_DIR/insync-alt/syncd.sock`（回退 `/tmp/insync-alt-<uid>/syncd.sock`） |

仓库已在 [`deploy/`](deploy/README.md) 中提供开箱即用的后台服务模板：
- **Linux (`systemd --user`)**：[`deploy/linux/insync-alt-syncd.service`](deploy/linux/insync-alt-syncd.service)（支持无桌面 D-Bus 时通过 `LoadCredential=` / `LoadCredentialEncrypted=` 注入主密钥）
- **Windows (Task Scheduler)**：[`deploy/windows/install-task.ps1`](deploy/windows/install-task.ps1) 与 [`deploy/windows/uninstall-task.ps1`](deploy/windows/uninstall-task.ps1)

详细安装步骤请查阅 [deploy/README.md](deploy/README.md)。

---

## 自动打包发布（GitHub Actions）

工作流定义位于 [`.github/workflows/release.yml`](.github/workflows/release.yml)：

1. **触发方式**：
   - 推送任意 `v*` 标签（如 `git tag v0.1.0 && git push origin v0.1.0`）自动校验并发布对应 GitHub Release；
   - 或在 GitHub Actions 页面通过 `workflow_dispatch` 手动触发（可传入 `version` 覆盖版本号，并选择 `publish_release` 是否直接创建 Release）。
2. **流水线流程**：
   - `verify` 任务在 `ubuntu-latest` 与 `windows-latest` 上运行 `go vet -mod=readonly ./...` 与 `go test -mod=readonly ./...`（Linux 额外运行 `CGO_ENABLED=1 go test -mod=readonly -race ./...`）。
   - `release` 任务调用 `./scripts/build.sh --all --package` 交叉构建 4 个目标平台并上传构建产物与发布 Release。
3. **发布产物清单**：
   - `insync-alt-<version>-windows-amd64.zip`
   - `insync-alt-<version>-windows-arm64.zip`
   - `insync-alt-<version>-linux-amd64.tar.gz`
   - `insync-alt-<version>-linux-arm64.tar.gz`
   - `SHA256SUMS.txt`

---

## 开发与测试

```bash
# 静态检查与全量测试（纯 Go 无 CGO）
CGO_ENABLED=0 go vet -mod=readonly ./...
CGO_ENABLED=0 go test -mod=readonly ./...

# 竞态检测（推荐在 Linux 或启用 CGO 环境下运行）
CGO_ENABLED=1 go test -mod=readonly -race ./...
```

更多架构设计与实现细节请参考：
- [产品需求文档（PRD）](docs/PRD.md)
- [协作与开发规约](AGENTS.md)
- [TLA+ 形式化验证说明](formal/README.md)
- [架构设计文档](docs/superpowers/specs/2026-12-23-insync-alt-design.md)
- [团队空间与下载模式设计文档（v0.2.0）](docs/superpowers/specs/2026-12-25-shared-drives-and-download-mode-design.md)
- [后台托管部署说明](deploy/README.md)
