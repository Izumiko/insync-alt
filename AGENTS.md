# insync-alt 协作与开发规约

本文件定义在本仓库中协作讨论、需求演进、工程实现、验证与提交的强制规则，所有 Agent 会话均须遵守。

---

## 1. 权威文档与 PRD 持续演进规则

仓库内核心文档职责划分如下：
- **产品需求基线**：[docs/PRD.md](docs/PRD.md)（产品目标、功能语义、交互与非功能需求总纲）
- **架构设计说明**：[docs/superpowers/specs/2026-12-23-insync-alt-design.md](docs/superpowers/specs/2026-12-23-insync-alt-design.md)
- **竞品行为参考**：[docs/rea-evidence/insync-3.9.11-behavior.md](docs/rea-evidence/insync-3.9.11-behavior.md)
- **使用与发布说明**：[README.md](README.md)

### PRD 维护强制规范
- **同步演进**：在后续会话中，只要讨论并确定了任何**新需求、功能增强、行为变更或边界调整**，必须在完成变更时同步更新 [docs/PRD.md](docs/PRD.md)。
- **禁止流水账写法**：**严禁**使用“2026-xx-xx 新增 xxx”“XX 次更新记录”等按时间追加的流水账式写法；必须将新增或变更的需求直接归位到对应功能域章节中，直接修订或替换已被替代的旧表述，保持整份文档结构清晰、逻辑自洽、上下文统一。

---

## 2. 需求讨论与决策范式

1. **先调研事实，再发问**：响应用户需求或问题前，先检索仓库代码、已有文档与当前依赖实现；能够从代码中直接核实的信息不要反问用户。
2. **明确收敛，不泛泛发散**：当存在架构权衡或未定范围（例如配置作用域、模型选型、新功能是否改动后端或仅限 UI）时，优先给出精炼的**编号选项（含明确推荐项与理由）**供用户快速拍板；一旦需求边界已清晰或用户已确认方案，立即进入规划与端到端实现，避免无效来回。
3. **优先复用成熟方案，拒绝过度设计**：优先采用项目现有依赖（如 `rclone/fs`、`egoist/mygo`、`sabhiram/go-gitignore`）与平台原生能力（如 GitHub Dependabot 原生分组、系统原生对话框与路径规范）；不引入假设未来才用得上的抽象层或自研脚本替代品。
4. **先找根因，再修问题**：遇到运行期问题时，优先检查实时状态（如 `syncctl --json status`）、日志与上游库源码，定位根因后再动手；不要在未确认前随意强杀用户正在运行的 `syncd` / `syncui` 进程。

---

## 3. 工程架构与红线约束

1. **不保留向后兼容包袱**：废弃的配置格式、冗余字段、过时函数或旧分支直接删除；禁止保留无必要的兼容层、迁移脚本或静默降级回退。
2. **Headless 优先与 UI 隔离**：
   - 同步状态机、文件监听、OAuth 刷新、凭据加密与冲突判定全部只能存在于 `syncd` 及其后端/引擎包中，绝不泄漏到 `syncui`。
   - `github.com/egoist/mygo` 相关导入严格限定在 `internal/ui/view/` 内，并受 `TestArchBoundary_UIPackagesIsolated` 持续守护。
3. **零明文凭据泄漏**：OAuth Token、Client Secret、WebDAV 密码与代理密码仅存于加密凭据库 `credentials.enc`；SQLite、`syncd` 日志、IPC 错误与 UI 信号必须保持脱敏。
4. **保护 `vendor/` 与 `-mod=readonly`**：根目录 `vendor/` 用于本地存放已忽略的参考安装包，绝不修改、提交或从其中复制源码/专有二进制；所有 `go` 命令必须显式使用 `-mod=readonly`（跨平台发布均使用 `CGO_ENABLED=0`）。
5. **UI 本地化边界**：界面 i18n 仅覆盖 `syncui` 展示文本，不翻译 `syncd` 活动日志与底层错误；中英文词条变更须保证 `en.json` 与 `zh-Hans.json` 键集完整一致（`TestI18nCatalogCompleteness`）。

---

## 4. 开发、验证与提交规范

1. **分支与多模块执行**：默认直接在 `master` 分支推进，不额外开启 git worktree（除非用户明确要求）；复杂多模块任务先制定清晰实施计划，并在实施后执行完整审查与回归验证。
2. **基础验证门禁**：任何代码变更提交前均须实测通过：
   - `CGO_ENABLED=0 go vet -mod=readonly ./...`
   - `CGO_ENABLED=0 go test -mod=readonly -count=1 ./...`（涉及并发/监听修复时对相关包追加 `-count=5` 或 `-count=10` 复测，Linux 下补充 `CGO_ENABLED=1 go test -mod=readonly -race ./...`）
   - 交叉编译验证：`CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -mod=readonly ./...` 与 Windows 构建。
3. **形式化验证门禁**：当修改 `syncd` 的三方对账规划器（`internal/planner`）、动作执行与本地并发防护（`internal/engine/executor.go`）或协调器生命周期与批写调度（`internal/engine/coordinator.go`、`internal/state/batch.go`）时，必须同步更新 `formal/` 下的 TLA+ 模型并使用 TLC 复验通过。
4. **提交与发布纪律**：
   - 使用 Conventional Commits（如 `feat(...)`、`fix(...)`、`perf(...)`、`refactor(...)`、`docs(...)`、`chore(...)`）。
   - 仅使用精确路径暂存变更（`git add -- <files>`），禁止使用 `git add .`，防止误提交本地临时或未跟踪文件。
   - 仅在用户明确指示时才执行 `git push` 或创建发布 Tag。
