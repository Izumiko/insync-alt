# TLA+ 形式化验证（syncd 同步核心）

本目录包含对 `syncd` 核心同步引擎的两个 TLA+ 形式化模型，用于使用 TLC 模型检验器系统性验证并发调度、文件系统竞争、崩溃恢复与状态机生命周期的安全性与活性保证。

---

## 1. 模型清单与验证范围

### 1.1 [SyncCore.tla](SyncCore.tla) / [SyncCore.cfg](SyncCore.cfg)
对三方对账规划器（`internal/planner`）与动作执行器（`internal/engine/executor.go`）建立统一状态机模型，涵盖：
- 同步模式：`two_way`（双向）、`backup`（单向备份，含 `backup_delete_remote` 开关）与 `download`（单向下载，含 `download_delete_local` 开关；关闭时远端删除仅清理 `Base` 跟踪行并保留本地文件，开启时仅删除未修改的本地副本或对已改本地文件触发冲突）。
- 冲突策略：`queue`（入库挂起待人工处理）与 `auto_rename`（自动重命名冲突副本；`download` 模式下 `auto_rename_local` 不向远端回传冲突副本），及人工解决动作（`keep_local` / `keep_remote` / `keep_both`；`backup` 禁用 `keep_remote`，`download` 禁用 `keep_local` 且 `keep_both` 仅保留本地冲突副本）。
- 互换重命名与回滚：`swap` 三步临时暂存、`swapJournal`、延迟删除 `deferredBaseDel` 及 `rollbackSwap`。
- 选择性取消同步保护：被取消同步目录中包含本地忽略文件/未同步变更/挂起冲突时的本地数据保护（`SkipUnsyncProtected`）。
- 外部并发与崩溃：外部本地/远端新建、修改、删除、移动、互换（`ExtRemoteSwap`），以及执行中崩溃重启（`CrashAndRecover`，保留 `.insync-alt.tmp.swap-*`）。

验证性质：
- **安全不变式（9 项）**：
  - `TypeOK`：状态类型不变量。
  - `NoSilentLocalDataLoss`：任何尚未同步或未显式解决的用户本地新建/修改版本不会被静默覆盖或删除（必存于本地、远端、冲突副本、pending 队列或暂存恢复区）。
  - `BackupNeverMutatesLocal`：`backup` 模式下绝不规划下载、本地重命名或本地删除动作。
  - `BackupNeverDeletesRemoteWhenDisabled`：`backup_delete_remote=false` 时绝不删除远端文件。
  - `UnsyncProtectionHolds`：含受保护本地文件的取消同步目录绝不会被本地删除。
  - `NoOrphanSwapLoss`：崩溃或冲突中止后遗留的 swap 暂存版本绝不被静默丢弃。
  - `ConflictResolutionValid`：`backup` 模式不触发下载或 `keep_remote` 覆写本地；`download` 模式不触发远端写/删/改或 `keep_local` 上传。
  - `DownloadNeverMutatesRemote`：`download` 模式下绝不规划上传（`upload`）、创建远端目录（`mkdir_remote`）、远端重命名（`move_remote`）、远端删除（`delete_remote`）或远端冲突重命名（`auto_rename_remote`）。
  - `DownloadNeverDeletesLocalWhenDisabled`：`download_delete_local=false` 时，除选择性取消同步（`unsyncExcluded`）外，绝不规划 `delete_local` 删除本地文件。
- **活性质（1 项）**：
  - `EventualConvergence`：系统在外部变更停止且冲突处理完成后最终收敛（`<>[] Converged`）。

### 1.2 [CoordinatorLifecycle.tla](CoordinatorLifecycle.tla) / [CoordinatorLifecycle.cfg](CoordinatorLifecycle.cfg)
对协调器生命周期、`mappingActor`、`mappingBusy` 串行锁、`BatchWriter` 批写/Flush/Close 屏障及 `runReconcile` 循环建立模型：
- 控制面并发操作：`AddMapping`、`RemoveMapping`、`ReloadMappingWithReset`（通过 `mappingBusy` 序列化并取消/排干旧 actor）、`Pause`/`Resume` 与 `Coordinator.Stop`。
- `BatchWriter` 屏障：`Flush()` 与 `Close()` 互斥语义及 `ErrBatchWriterClosed` 拒绝行为。
- 跟随重扫循环：`runReconcile` 在 `maxFollowupRescans` 上限下对 `needsRescan = TRUE` 的处理。

验证性质：
- **安全不变式（5 项）**：
  - `TypeOK`：状态类型不变量。
  - `SingleActorPerMapping`：同一映射任意时刻至多一个活跃（非 draining）actor。
  - `NoWriteAfterBatchClose`：`BatchWriter.Close` 之后绝无入队或提交。
  - `NoStaleWriteAfterRemoveOrReset`：移除映射或重置状态后，旧 actor 的陈旧 `Base` 写入绝不生效。
  - `NoDrainingResurrection`：`Stop` 完成后无残留活跃或 draining actor。
- **活性质（1 项）**：
  - `NoLostTriggerOnIdle`：未暂停且存在未观察外部变更的映射，不会在 `triggerPending = FALSE` 状态下永久饿死在空闲态。

---

## 2. 发现的缺陷与工程修复

通过 TLC 模型检验共定位并修复了以下 7 类边界缺陷：

1. **并发本地编辑下 `executeDeleteLocal` 静默删档（`SyncCore`, `GuardLocalMutations=FALSE`）**
   - **反例**：扫描看到本地文件与旧 Base 一致 -> 规划 `DeleteLocal` -> 执行前用户在本地修改该文件 -> 原先直接 `os.Remove` 静默丢弃用户新编辑。
   - **修复**：在 `internal/engine/executor.go` 的 `verifyLocalMatchesExpected` + `executeDeleteLocal` 中校验文件未变更；不一致则返回 `errLocalVanished`、保留 `Base` 并置位 `needsRescan`，由下一轮触发冲突检测。

2. **并发本地新建/修改下 `executeDownload` 静默覆写（`SyncCore`, `GuardLocalMutations=FALSE`）**
   - **反例**：规划 `Download`（期望本地为空或未修改） -> 传输提交前用户在本地新建同名文件或修改文件 -> 原先 `commitDownloadedTemp` 直接覆盖本地数据。
   - **修复**：新增 `executeDownloadWithGuard`（供计划型 `Download` 使用，不影响用户显式 `keep_remote`/`keep_both` 覆写），提交前校验本地状态匹配 `act.Local`，不匹配则清理临时文件并返回 `errLocalVanished` + `needsRescan`。

3. **并发目的端冲突下 `executeMoveLocal` 与 `rollbackSwap` 静默覆写（`SyncCore`）**
   - **反例**：`MoveLocal` 重命名前目标路径被用户并发新建文件占满，或 `rollbackSwap` 逆向恢复时 `fromAbs` 已被用户占用；原有 `os.Rename` 在双平台均可静默覆盖目的文件。
   - **修复**：`executeMoveLocal` 在重命名前校验源文件未篡改且非 `os.SameFile` 的目标文件不存在（保留 Windows 等大小写不敏感文件系统上的纯大小写重命名），若处于 swap 阶段则返回错误触发回滚；`rollbackSwap` 在逆向 `os.Rename` 前同样检查非同文件冲突，中止覆盖并返回错误，保护暂存与用户新文件。

4. **带本地/远端脏改动的移动操作导致崩溃后反向覆写丢失数据（`SyncCore`, `GuardLocalMutations=TRUE` 8 步反例）**
   - **反例**：文件本地有未上传修改且远端同文件已被移动 -> 规划 `MoveLocal` 后接 `Upload` -> 若 `MoveLocal` 在 `buildMovedBaseEntry` / 落库时提前将未上传本地元信息写入新版 `Base`，随后的进程崩溃恢复会让下轮规划误判“本地与 Base 一致、远端落后/不同”，规划 `Download` 覆写本地未上传编辑。`MoveRemote` 遇到未下载的远端编辑同理。
   - **修复**：增加 `movedLocalChangedFromBase` 与 `movedRemoteChangedFromBase`；在 `MoveLocal` / `MoveRemote` 迁移 `Base` 路径时，若对应端已偏离旧 `Base`，保留旧 `Base` 的大小、时间戳、文件 ID/ETag 与哈希，直至后续 `Upload`/`Download` 真正完成。

5. **忽略受保护目录场景下 `StartPass` 空转判定校正（`SyncCore` 活性建模澄清）**
   - **发现**：`SkipUnsyncProtected` 属于只记一次告警的幂等保护动作，现实中不会自激触发下一轮 `runSinglePass`；已在模型中添加 `HasActionableWork` 与实际 `unsyncWarnings` 语义对齐。

6. **`runReconcile` 达到 `maxFollowupRescans` 上限时丢失重扫触发器（`CoordinatorLifecycle`, `ReenqueueOnRescanCap=FALSE` 11 步反例）**
   - **反例**：`runSinglePass` 先行 `drainTrigger()` 后连续 3 轮遇到 `needsRescan = TRUE`，退出 `runReconcile` 循环后未重新调用 `enqueueTrigger()`，导致无新文件系统事件时 actor 永久处于 `idle`。
   - **修复**：在 `internal/engine/coordinator.go` 的 `runReconcile` 退出循环前检查若 `lastNeedsRescan && !paused && runCtx.Err() == nil`，调用 `a.enqueueTrigger()` 重新入队。

7. **上传期间并发本地变更导致远端写入后未落库 `Base` 快照（`SyncCore`, `executeUpload`）**
   - **反例**：新建本地文件在 `s.remote.Upload` 提交后、本地 `os.Stat` 复检前被并发修改（如写入刚创建的文件）或删除，原先直接返回 `errLocalVanished` 而未调用 `upsertBase`，导致 `Base` 仍为空；后续重扫在 `backup` / `two_way` 模式下会误判为初始双端冲突或把刚删除的本地文件重新下载回来。
   - **修复**：在 `internal/engine/executor.go` 的 `executeUpload` 中用 `io.LimitReader(f, stBefore.Size())` 精确限定上传字节并先调用 `s.upsertBase` 持久化已提交的远端快照，再校验 `stAfter`/`FileID` 返回 `errLocalVanished` 触发重扫；同步补充 Windows 下 `openFileForUpload`（`FILE_SHARE_DELETE`）与 `SyncCore.tla` 中 `upload` 双分支并发模型。

---

## 3. 运行验证方法与实测结果

在仓库根目录执行 TLC 验证（建议将 `-metadir` 指向系统临时目录，避免工作区产生状态快照文件）：

```powershell
# 下载（或指定本地路径）tla2tools.jar 后在 formal/ 目录执行：
java -XX:+UseParallelGC -cp <path-to-tla2tools.jar> tlc2.TLC -noGenerateSpecTE -workers auto -metadir $env:TEMP\tlc-sync -config SyncCore.cfg SyncCore.tla
java -XX:+UseParallelGC -cp <path-to-tla2tools.jar> tlc2.TLC -noGenerateSpecTE -workers auto -metadir $env:TEMP\tlc-coord -config CoordinatorLifecycle.cfg CoordinatorLifecycle.tla
```

最新实测（TLC2 Version 2026.12.24.201134, Windows 11, OpenJDK 25.0.5.1）：
- **`SyncCore.tla`（`SyncCore.cfg`, `GuardLocalMutations = TRUE`）**：生成 **71,126** 个状态（**31,132** 个不同状态），搜索深度 **16**，耗时 **04s**，全部 9 项不变式与 `EventualConvergence` **0 错误通过**。
- **`CoordinatorLifecycle.tla`（`CoordinatorLifecycle.cfg`, `ReenqueueOnRescanCap = TRUE`）**：生成 **3,233,937** 个状态（**1,635,349** 个不同状态），搜索深度 **65**，耗时 **02min 36s**，全部 5 项不变式与 `NoLostTriggerOnIdle` **0 错误通过**。
- 回归基准校验（临时关闭开关）：`ReenqueueOnRescanCap = FALSE` 以 11 个状态反例路径复现 `NoLostTriggerOnIdle` 违例；`GuardLocalMutations = FALSE` 以 5 个状态反例路径复现 `NoSilentLocalDataLoss` 违例（含 `download` 模式并发本地创建与下载覆盖竞争）。
