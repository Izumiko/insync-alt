# M1 Core Sync Engine Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build and deterministically verify the M1 headless synchronization core (`pathutil`, `ignore`, `state`, `backend.RemoteStore` + `mockdrive`, `watcher`, `planner`, `engine`) with zero live cloud dependencies or UI.

**Architecture:** A layered pure-Go sync kernel where `watcher` turns local filesystem changes into debounced, `file_id`-tagged events and fast stat scans; `state` persists durable 3-way snapshot metadata in SQLite WAL via a single serialized batch writer while streaming hot progress over an in-memory ~10 Hz `ProgressBus`; `planner` computes an ordered, idempotent `Action` DAG from `Base x Local x Remote`; and `engine.Coordinator` executes actions against `backend.RemoteStore` with atomic `.insync-alt.tmp.*` staging, exponential backoff, `queue` / `auto_rename` conflict policies, and `two_way` / `backup` mode safety invariants.

**Tech Stack:** Go (`go1.27.5`, module `insync-alt`, `CGO_ENABLED=0` build target), `modernc.org/sqlite`, `github.com/fsnotify/fsnotify`, `golang.org/x/text` (NFC normalization), `github.com/sabhiram/go-gitignore`, `golang.org/x/sys` (Windows `GetFileInformationByHandle` / Linux `Stat_t`), stdlib `crypto/sha256` & `database/sql`.

**Spec:** [2026-12-23-insync-alt-design.md](../specs/2026-12-23-insync-alt-design.md) and behavioral reference [insync-3.9.11-behavior.md](../../rea-evidence/insync-3.9.11-behavior.md).

## Global Constraints

- Module path is `insync-alt` using the local Go `1.27.5` toolchain (`windows/amd64` + `linux` portability).
- Production builds and standard tests must pass with `CGO_ENABLED=0` (`go build ./...` and `go test ./...`); race tests run with `CGO_ENABLED=1 go test -race ./...` (Go race detector requirement).
- Windows execution note: on this workstation, Scoop `go.exe` and `.git/index.lock` writes fail inside the terminal sandbox; run `go` and `git commit` commands outside the sandbox (`BypassSandbox: true`).
- SQLite PRAGMAs enforced on every open: `PRAGMA journal_mode = WAL;`, `PRAGMA synchronous = NORMAL;`, `PRAGMA busy_timeout = 5000;`, `PRAGMA foreign_keys = ON;`, `PRAGMA temp_store = MEMORY;`, `PRAGMA cache_size = -32000;`.
- SQLite connection pooling: writer pool `MaxOpenConns(1)`, reader pool `MaxOpenConns(4)`; batch write flush at `1000` rows or `100 ms`; `PRAGMA quick_check` on open with backup to `state.db.corrupt.<timestamp>` on failure; `activity_events` retention default `10,000` rows or `30` days.
- `mappings` reserves optional `remote_drive_id` and `remote_drive_type` (empty string = primary drive); creating or updating active mappings forbids equal or parent/child nested `local_root` paths (case-insensitive on Windows).
- `rel_path` is always normalized to UTF-8 NFC with `/` separators; `norm_key` = `strings.ToLower(NFC(rel_path))`.
- Staging temp file pattern is `<local_root>/.insync-alt.tmp.<uuid>`, always auto-ignored by `ignore`/`watcher` and swept on `Coordinator.Start`.
- Default ignore rules: `.insync-alt.tmp.*`, `.dropbox`, `.dropbox.attr`, `~$*`, `.~*`, `.DS_Store`, `Thumbs.db`, `desktop.ini`; `*.lock` files MUST NOT be ignored by default.
- `backup` mode: `backup_delete_remote` defaults to `false`; local is strictly authoritative (`keep_remote` forbidden in `ResolveConflict`); `auto_rename` renames the **remote** conflicting copy to `<stem> (cloud conflict <YYYY-MM-DD HHMMSS>)<ext>` (`_2`, `_3` on collision).
- `two_way` `auto_rename` format: `<stem> (conflict <hostname> <YYYY-MM-DD HHMMSS>)<ext>` (`_2`, `_3` on collision; zero `:` characters).
- Watcher debounce window default `500 ms`; periodic full-reconcile fallback default `15 min`.
- High-frequency progress ticks, speeds, and ETA stay strictly in memory (`ProgressBus`, throttled to ~10 Hz) and are never persisted to SQLite.
- Zero proprietary code/binaries from `vendor/` may be embedded or referenced in code.

## Review Focus

1. **Symlink / directory-junction loops & unreadable files during scan/watch**: `ScanLocalTree` and `Watcher` must skip symlinks/reparse-point loops safely and surface permission errors as `ScanWarning` instead of recursing infinitely or aborting the entire mapping (pinned in Task 4).
2. **Concurrent edits with identical SHA-256 content**: when both local and remote edit the same file after base snapshot to identical bytes, `planner.Plan` must converge via `MarkSynced` with zero false conflict (pinned in Task 5).
3. **Atomic-save editors changing `local_file_id` & rapid `edit -> delete` bursts**: `Watcher` must coalesce `create/modify -> delete` into a single `delete` (or no-op if absent in base), and `Planner` must treat same-path `local_file_id` changes as `Upload` modifications rather than spurious delete+create (pinned in Tasks 4 & 5).
4. **Crash leftovers & corrupt SQLite recovery**: leftover `.insync-alt.tmp.*` files must be swept on startup without uploading them, and a corrupt DB must be moved to `.corrupt.<timestamp>` with a clean rebuild signal instead of deleting user files (pinned in Tasks 2 & 6).
5. **Selective-sync exclusion safety**: excluding a synced directory that contains ignored files or un-uploaded local modifications must refuse local deletion and emit `SkipUnsyncProtected` / activity notice (pinned in Tasks 5 & 6).

---

### Task 1: Go Module, Path Normalization & Ignore Matcher (`internal/pathutil`, `internal/ignore`)

**Files:**
- Create: `go.mod`
- Create: `internal/pathutil/pathutil.go`
- Create: `internal/pathutil/pathutil_test.go`
- Create: `internal/ignore/matcher.go`
- Create: `internal/ignore/matcher_test.go`

**Interfaces:**
- Consumes: none (foundation package).
- Produces:
  - `pathutil.NormalizeRelPath(p string) (string, error)`
  - `pathutil.NormKey(relPath string) string`
  - `pathutil.PathsOverlap(a, b string, caseInsensitive bool) bool`
  - `pathutil.LocalConflictName(relPath, hostname string, ts time.Time, exists func(string) bool) string`
  - `pathutil.CloudConflictName(relPath string, ts time.Time, exists func(string) bool) string`
  - `pathutil.IsStagingTempName(baseName string) bool`
  - `ignore.DefaultRules() []string`
  - `ignore.NewMatcher(customLines []string) (*ignore.Matcher, error)`
  - `(*ignore.Matcher).ShouldIgnore(relPath string, isDir bool) bool`

- [ ] **Step 1: Initialize Go module and write failing tests for `pathutil` and `ignore`**

Run `go mod init insync-alt` and fetch dependencies (`modernc.org/sqlite`, `github.com/fsnotify/fsnotify`, `golang.org/x/text`, `github.com/sabhiram/go-gitignore`, `golang.org/x/sys`).

Create `internal/pathutil/pathutil_test.go` asserting:
- `TestNormalizeRelPath_NFCAndSlashes`: NFD `"Cafe\u0301\\doc.txt"` -> `"Café/doc.txt"`; rejects `""`, `".."`, `"a/../b"`, `"/abs"`, `"C:\\abs"`.
- `TestNormKey`: `"Sub/Report.TXT"` -> `"sub/report.txt"` in NFC.
- `TestPathsOverlap`: equal paths, parent/child paths (`"D:\\Sync"` and `"d:\\sync\\work"` with `caseInsensitive=true`), sibling prefixes (`"D:\\Sync"` vs `"D:\\Sync2"` -> `false`).
- `TestConflictNames`: `"notes/todo.md"` at `2026-12-23 14:05:09` on `"devbox"` -> `"notes/todo (conflict devbox 2026-12-23 140509).md"`, collision adds `_2` then `_3`, extensionless `"Makefile"` -> `"Makefile (conflict devbox 2026-12-23 140509)"`, `CloudConflictName` -> `"notes/todo (cloud conflict 2026-12-23 140509).md"`; neither contains `:`.
- `TestIsStagingTempName`: `".insync-alt.tmp.abc"` -> `true`; `"file.tmp"` -> `false`.

Create `internal/ignore/matcher_test.go` asserting:
- `TestDefaultIgnores`: ignores `.insync-alt.tmp.123`, `.dropbox`, `.dropbox.attr`, `~$report.docx`, `.~lock`, `.DS_Store`, `Thumbs.db`, `desktop.ini` (case-insensitive for OS junk); does **NOT** ignore `Cargo.lock`, `package-lock.json`, `go.sum`.
- `TestCustomGitignoreRules`: supports `*.log`, `build/`, relative path `docs/drafts/`, and negation `!important.log`, while `.insync-alt.tmp.*` cannot be un-ignored.

- [ ] **Step 2: Run tests to verify failure**

Run: `$env:CGO_ENABLED='0'; go test ./internal/pathutil/... ./internal/ignore/...`
Expected: FAIL with missing packages/undefined symbols.

- [ ] **Step 3: Implement `internal/pathutil/pathutil.go` and `internal/ignore/matcher.go`**

- In `internal/pathutil/pathutil.go`: implement all 6 exported functions using `golang.org/x/text/unicode/norm` (`norm.NFC.String`), `path.Clean` after replacing `\` with `/`, `filepath.Clean` + boundary-safe prefix check in `PathsOverlap`, and sanitize `hostname` in `LocalConflictName` to strip path/invalid Windows filename chars (`<>:"/\|?*`).
- In `internal/ignore/matcher.go`: build `Matcher` wrapping `github.com/sabhiram/go-gitignore` with `DefaultRules()` applied before user `customLines`, plus a hard pre-check calling `pathutil.IsStagingTempName(path.Base(relPath))` so staging temp files are never un-ignored.

- [ ] **Step 4: Run tests to verify pass**

Run: `$env:CGO_ENABLED='0'; go test -v ./internal/pathutil/... ./internal/ignore/...`
Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add go.mod go.sum internal/pathutil internal/ignore
git commit -m "feat(m1): add pathutil NFC normalization, conflict naming, and ignore matcher"
```

---

### Task 2: Pure-Go SQLite WAL State Store & Batch Writer (`internal/state`)

**Files:**
- Create: `internal/state/models.go`
- Create: `internal/state/schema.go`
- Create: `internal/state/store.go`
- Create: `internal/state/batch.go`
- Create: `internal/state/store_test.go`

**Interfaces:**
- Consumes: `pathutil.NormalizeRelPath`, `pathutil.NormKey`, `pathutil.PathsOverlap`.
- Produces:
  - Types: `Account`, `Mapping` (with `RemoteDriveID string`, `RemoteDriveType string`, `Mode string`, `BackupDeleteRemote bool`, `ConflictPolicy string`), `SelectiveRule`, `IgnoreRule`, `Entry`, `Conflict`, `MappingSyncState`, `ActivityEvent`, `OpenResult`.
  - Constants: `ModeTwoWay = "two_way"`, `ModeBackup = "backup"`, `PolicyInherit = "inherit"`, `PolicyQueue = "queue"`, `PolicyAutoRename = "auto_rename"`, `ConflictPending = "pending"`, `ConflictResolved = "resolved"`.
  - `state.Open(ctx context.Context, dbPath string) (*OpenResult, error)`
  - `(*Store).Close() error`
  - `(*Store).CreateAccount`, `ListAccounts`, `DeleteAccount`
  - `(*Store).CreateMapping`, `UpdateMapping`, `GetMapping`, `ListMappings`, `DeleteMapping`
  - `(*Store).SetSelectiveRules`, `ListSelectiveRules`
  - `(*Store).SetIgnoreRules`, `ListIgnoreRules`
  - `(*Store).UpsertEntry`, `DeleteEntry`, `GetEntry`, `ListEntries`
  - `(*Store).CreateConflict`, `GetConflict`, `ListConflicts`, `ResolveConflictRecord`
  - `(*Store).UpsertMappingSyncState`, `GetMappingSyncState`
  - `(*Store).AppendActivity`, `ListActivities`, `PruneActivities(ctx context.Context, maxRows int, maxAge time.Duration) error`
  - `(*Store).GetSetting(ctx context.Context, key string) (string, bool, error)`, `(*Store).SetSetting(ctx context.Context, key, value string) error`
  - `state.NewBatchWriter(store *Store, maxBatch int, flushInterval time.Duration) *BatchWriter` (`EnqueueUpsert`, `EnqueueDelete`, `Flush`, `Close`)

- [ ] **Step 1: Write failing tests in `internal/state/store_test.go`**

Assert:
- `TestOpen_PragmasAndPools`: queries `PRAGMA journal_mode` (`wal`), `PRAGMA synchronous` (`1`), `PRAGMA busy_timeout` (`5000`), `PRAGMA foreign_keys` (`1`), `PRAGMA temp_store` (`2`), `PRAGMA cache_size` (`-32000`).
- `TestOpen_CorruptDBRecovery`: writes garbage bytes to `state.db`, calls `state.Open`, asserts `res.RecoveredFromCorruption == true`, backup file matching `state.db.corrupt.*` exists, and new DB works cleanly.
- `TestMapping_OverlapAndReservedDriveFields`: creates mapping at `D:\Sync\Work` with `RemoteDriveID: "drive-123"`, verifies `RemoteDriveID` round-trips and `BackupDeleteRemote == false`; verifies creating nested `d:\sync\work\sub` or parent `D:\Sync` returns an overlap error.
- `TestBatchWriter_10kRowsWithConcurrentReaders`: inserts `10,000` entries via `NewBatchWriter(store, 1000, 100*time.Millisecond)` while 4 reader goroutines call `ListEntries`/`GetEntry` in a tight loop; asserts `10,000` rows stored and zero `SQLITE_BUSY` errors.
- `TestActivity_PruneRetention`: appends 15 activities with mixed timestamps, calls `PruneActivities(ctx, 10, 30*24*time.Hour)`, verifies old/excess rows trimmed cleanly.

- [ ] **Step 2: Run tests to verify failure**

Run: `$env:CGO_ENABLED='0'; go test ./internal/state/...`
Expected: FAIL with undefined package `insync-alt/internal/state`.

- [ ] **Step 3: Implement `models.go`, `schema.go`, `store.go`, `batch.go`**

- `schema.go`: define idempotent DDL for `accounts`, `mappings` (including `remote_drive_id TEXT NOT NULL DEFAULT ''` and `remote_drive_type TEXT NOT NULL DEFAULT ''`), `selective_rules`, `ignore_rules`, `entries`, `conflicts`, `mapping_sync_state`, `activity_events`, and `settings` (`key TEXT PRIMARY KEY, value TEXT NOT NULL`) with indexes on `(mapping_id, norm_key)`, `(mapping_id, local_file_id)`, `(mapping_id, remote_id)`, and `conflicts(mapping_id, status)`.
- `store.go`: open two `*sql.DB` handles (`modernc.org/sqlite`) with all 6 PRAGMAs in DSN/init; run `PRAGMA quick_check` on open (if corrupt/invalid, close handles, rename file + `-wal`/`-shm` to `.corrupt.<ts>`, reopen fresh DB and set `RecoveredFromCorruption = true`). Implement CRUD with `pathutil.PathsOverlap(..., runtime.GOOS == "windows")` validation in `CreateMapping`/`UpdateMapping`.
- `batch.go`: single goroutine consuming a buffered channel of upserts/deletes and committing `BEGIN IMMEDIATE ... COMMIT` every `maxBatch` items or `flushInterval` tick; `Flush(ctx)` uses a barrier request so callers can deterministically await durability.

- [ ] **Step 4: Run standard and race tests to verify pass**

Run: `$env:CGO_ENABLED='0'; go test -v ./internal/state/...`
Run: `$env:CGO_ENABLED='1'; go test -race ./internal/state/...`
Expected: PASS on both with zero data races.

- [ ] **Step 5: Commit**

```powershell
git add internal/state
git commit -m "feat(m1): add pure-Go SQLite WAL state store, corruption recovery, and batch writer"
```

---

### Task 3: `RemoteStore` Interface & Deterministic `MockDrive` (`internal/backend`, `tests/mockdrive`)

**Files:**
- Create: `internal/backend/store.go`
- Create: `tests/mockdrive/mockdrive.go`
- Create: `tests/mockdrive/mockdrive_test.go`

**Interfaces:**
- Consumes: `pathutil.NormalizeRelPath`, `pathutil.NormKey`.
- Produces:
  - `backend.Capabilities`, `backend.RemoteEntry`, `backend.ChangeEvent`, `backend.ProgressFunc`
  - Errors: `backend.ErrRateLimit`, `backend.ErrTransient`, `backend.ErrNotFound`, `backend.ErrAuthRequired`, `backend.ErrPermissionDenied`
  - `backend.RemoteStore` interface (`Capabilities`, `List`, `Stat`, `Upload`, `Download`, `Move`, `Mkdir`, `Delete`, `WatchChanges`)
  - `mockdrive.New(caps backend.Capabilities) *MockDrive` with `InjectError`, `ClearError`, `SetLatency`, `SimulateEdit`, `SimulateRename`, `SimulateDelete`, `SimulateCaseCollision`, `Snapshot`

- [ ] **Step 1: Write `internal/backend/store.go` contract and failing tests in `tests/mockdrive/mockdrive_test.go`**

Assert in `tests/mockdrive/mockdrive_test.go`:
- `TestMockDrive_UploadDownloadMoveDelete`: upload stores SHA-256 + assigns stable `RemoteID`; `Move` changes `RelPath` while preserving `RemoteID`; `Download` streams exact bytes + invokes `ProgressFunc`; `Delete` removes entry and subsequent `Stat` returns `errors.Is(err, backend.ErrNotFound)`.
- `TestMockDrive_FaultInjection`: `InjectError("upload", "a.txt", &backend.ErrRateLimit{RetryAfter: 250*time.Millisecond})` and `backend.ErrTransient` return typed errors; clearing restores upload.
- `TestMockDrive_WatchChangesAndCaseCollision`: `SimulateEdit`/`SimulateRename`/`SimulateDelete` push `ChangeEvent`s; `SimulateCaseCollision("Docs/ReadMe.txt", "docs/readme.txt", ...)` stores two distinct `RemoteID`s when `CaseSensitive=true`.

- [ ] **Step 2: Run tests to verify failure**

Run: `$env:CGO_ENABLED='0'; go test ./tests/mockdrive/...`
Expected: FAIL because `mockdrive` is not implemented.

- [ ] **Step 3: Implement `tests/mockdrive/mockdrive.go`**

Implement an in-memory thread-safe `MockDrive` satisfying `backend.RemoteStore` with deterministic sequential `RemoteID` generation (`"remote-1"`, ...), `sha256` + `ETag` computation, automatic parent directory creation on `Mkdir`/`SimulateEdit`, `WatchChanges` fan-out channel closed on `ctx.Done()`, and operation-keyed fault injection (`"list"|"stat"|"upload"|"download"|"move"|"mkdir"|"delete"` + optional `relPath` or `"*"`).

- [ ] **Step 4: Run tests to verify pass**

Run: `$env:CGO_ENABLED='0'; go test -v ./internal/backend/... ./tests/mockdrive/...`
Run: `$env:CGO_ENABLED='1'; go test -race ./tests/mockdrive/...`
Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add internal/backend tests/mockdrive
git commit -m "feat(m1): define backend.RemoteStore contract and deterministic mockdrive"
```

---

### Task 4: Cross-Platform Watcher, Coalescer & Local Scanner (`internal/watcher`)

**Files:**
- Create: `internal/watcher/fileid_windows.go`
- Create: `internal/watcher/fileid_linux.go`
- Create: `internal/watcher/scanner.go`
- Create: `internal/watcher/watcher.go`
- Create: `internal/watcher/watcher_test.go`

**Interfaces:**
- Consumes: `pathutil.NormalizeRelPath`, `pathutil.NormKey`, `pathutil.IsStagingTempName`, `(*ignore.Matcher).ShouldIgnore`.
- Produces:
  - `watcher.FileID(path string) (string, error)`
  - `watcher.ComputeSHA256(path string) (string, error)`
  - `watcher.LocalEntry`, `watcher.ScanWarning`
  - `watcher.ScanLocalTree(ctx context.Context, localRoot string, matcher *ignore.Matcher) ([]LocalEntry, []ScanWarning, error)`
  - `watcher.EventKind` (`EventCreate`, `EventModify`, `EventDelete`, `EventRename`), `watcher.Event`
  - `watcher.New(localRoot string, matcher *ignore.Matcher, debounce time.Duration) (*Watcher, error)` (`Start`, `Events`, `Warnings`, `Close`)

- [ ] **Step 1: Write failing tests in `internal/watcher/watcher_test.go`**

Assert:
- `TestFileID_PreservedAcrossRename`: renaming `a.txt` to `b.txt` keeps `FileID` identical.
- `TestScanLocalTree_SkipsSymlinkLoopsAndRecordsWarnings`: exercises both real `os.Symlink` (when host privilege allows) and deterministic `fs.FS` / injected stat-error unit cases (`fs.ModeSymlink` directory cycle + `fs.ErrPermission`); asserts scan finishes with zero infinite recursion, ignores `.insync-alt.tmp.*` and matcher rules, and logs `ScanWarning` without aborting valid files.
- `TestWatcher_DebounceAndCoalesceEditDelete`: rapid 10x writes to `doc.txt` within 100 ms emit a single settled `EventCreate`/`EventModify`; `create` followed by `remove` within the `500 ms` debounce window emits a single `EventDelete` (or collapses cleanly without stray modify/create); staging file `.insync-alt.tmp.1` emits zero events.
- `TestWatcher_IgnoresSubdirAndWatchesNewSubdir`: creating a non-ignored subdirectory and a file inside it delivers the nested file event; ignored dir changes emit nothing.

- [ ] **Step 2: Run tests to verify failure**

Run: `$env:CGO_ENABLED='0'; go test ./internal/watcher/...`
Expected: FAIL with missing `internal/watcher` symbols.

- [ ] **Step 3: Implement `fileid_windows.go`, `fileid_linux.go`, `scanner.go`, `watcher.go`**

- `fileid_windows.go` (`//go:build windows`): `windows.GetFileInformationByHandle` formatting `fmt.Sprintf("%x:%x:%x", info.VolumeSerialNumber, info.FileIndexHigh, info.FileIndexLow)`.
- `fileid_linux.go` (`//go:build linux`): `unix.Stat` formatting `fmt.Sprintf("%x:%x", st.Dev, st.Ino)`.
- `scanner.go`: delegates tree walk to an internal `scanFS(ctx, fsys fs.FS, ...)` helper so symlink (`d.Type()&fs.ModeSymlink != 0`) skipping, `matcher.ShouldIgnore` directory pruning (`fs.SkipDir`), and `[]ScanWarning` collection on `fs.ErrPermission` are deterministically testable via `testing/fstest.MapFS` as well as on real disk; also provides `ComputeSHA256`.
- `watcher.go`: wrap `fsnotify.NewWatcher()`, watch `localRoot` and all non-ignored subdirectories recursively (auto-attaching watches on new non-ignored directories), coalesce per-path events over `debounce` (default `500 ms`), verify size/mtime stability across a short 50 ms re-stat before emitting writes, and collapse `Create/Modify -> Delete` into `EventDelete`.

- [ ] **Step 4: Run tests to verify pass**

Run: `$env:CGO_ENABLED='0'; go test -v ./internal/watcher/...`
Run: `$env:CGO_ENABLED='1'; go test -race ./internal/watcher/...`
Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add internal/watcher
git commit -m "feat(m1): add cross-platform file_id, safe scanner, and debounced watcher"
```

---

### Task 5: Deterministic 3-Way Snapshot Planner (`internal/planner`)

**Files:**
- Create: `internal/planner/types.go`
- Create: `internal/planner/conflicts.go`
- Create: `internal/planner/planner.go`
- Create: `internal/planner/planner_test.go`

**Interfaces:**
- Consumes: `pathutil`, `state` (`Mapping`, `Entry`, `SelectiveRule`, `Conflict`, mode/policy constants), `watcher.LocalEntry`, `backend.RemoteEntry`, `ignore.Matcher`.
- Produces:
  - `planner.ActionKind` (`MkdirLocal`, `MkdirRemote`, `MoveLocal`, `MoveRemote`, `Upload`, `Download`, `DeleteLocal`, `DeleteRemote`, `RecordConflict`, `AutoRenameLocalConflict`, `AutoRenameRemoteConflict`, `MarkSynced`, `SkipUnsyncProtected`)
  - `planner.Action`, `planner.PlanInput`, `planner.PlanResult`
  - `planner.Plan(in PlanInput) PlanResult`

- [ ] **Step 1: Write failing tests in `internal/planner/planner_test.go`**

Table-driven unit tests asserting:
- `TestPlan_TwoWayTruthTable`: new local -> `Upload`, new remote -> `Download`, local edit -> `Upload`, remote edit -> `Download`, local delete -> `DeleteRemote`, remote delete -> `DeleteLocal`, same-SHA256 concurrent edit -> `MarkSynced` (no conflict), directory on both sides -> no conflict.
- `TestPlan_MoveCorrelationAndRaces`:
  - local move via matching `LocalFileID` -> `MoveRemote` (not `DeleteRemote` + `Upload`);
  - remote move via matching `RemoteID` + simultaneous local edit -> `MoveLocal` + `Upload` / conflict according to bytes without duplicating file;
  - atomic-save editor (same path, `LocalFileID` changed, remote unchanged) -> `Upload`.
- `TestPlan_CaseCollisionOnCaseInsensitiveFS`: remote contains `Report.txt` and `report.txt` while `CaseInsensitiveFS=true` -> emits `path_case_collision` (`RecordConflict` under `queue` or `AutoRenameLocalConflict` under `auto_rename`).
- `TestPlan_TwoWayConflictPolicies`: covers all 4 conflict kinds under `queue` (`RecordConflict`, unrelated paths continue syncing) and `auto_rename` (`local_edit_remote_edit` -> `AutoRenameLocalConflict` + `Download`; `local_edit_remote_delete` -> `AutoRenameLocalConflict`; `local_delete_remote_edit` -> `Download`).
- `TestPlan_BackupModeInvariants`: remote-only files or edits never produce `Download` or `DeleteLocal`; remote missing previously backed-up file -> `Upload`; initial/external remote conflict under `queue` -> `RecordConflict`; under `auto_rename` -> `AutoRenameRemoteConflict` + `Upload` (local untouched); `BackupDeleteRemote=false` skips `DeleteRemote` on local delete, `BackupDeleteRemote=true` emits `DeleteRemote`.
- `TestPlan_SelectiveSyncUnsyncProtection`: excluding a synced folder whose local subtree contains an ignored file or un-uploaded local edit emits `SkipUnsyncProtected` instead of `DeleteLocal`; excluding a clean unmodified synced folder emits `DeleteLocal`.
- `TestPlan_ActionOrdering`: `Mkdir*` precedes child transfers, moves precede conflicting creates, `Delete*` runs in bottom-up depth order.

- [ ] **Step 2: Run tests to verify failure**

Run: `$env:CGO_ENABLED='0'; go test ./internal/planner/...`
Expected: FAIL with undefined `planner.Plan`.

- [ ] **Step 3: Implement `types.go`, `conflicts.go`, `planner.go`**

Keep `Plan` 100% pure (zero IO, zero DB, deterministic sorted output):
1. Filter `Local` & `Remote` against `IgnoreMatcher` and `SelectiveRules` (detecting unsynced-folder protection when a folder transitions from synced in `Base` to excluded in `SelectiveRules` while dirty/ignored local descendants exist).
2. Correlate moves by `LocalFileID` and `RemoteID` before matching remaining paths by `RelPath` and `NormKey`.
3. Evaluate each logical item through `two_way` vs `backup` transition tables and `EffectiveConflictPolicy` (`queue` vs `auto_rename`).
4. Topologically order actions: `Mkdir*` (top-down) -> `Move*` -> `AutoRename*` / `Upload` / `Download` / `MarkSynced` / `RecordConflict` -> `Delete*` (bottom-up).

- [ ] **Step 4: Run tests to verify pass**

Run: `$env:CGO_ENABLED='0'; go test -v ./internal/planner/...`
Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add internal/planner
git commit -m "feat(m1): implement pure 3-way snapshot planner with backup and conflict policies"
```

---

### Task 6: Sync Engine Coordinator, Executor, Backoff, Progress Bus & M1 E2E Suite (`internal/engine`)

**Files:**
- Create: `internal/engine/progress.go`
- Create: `internal/engine/backoff.go`
- Create: `internal/engine/executor.go`
- Create: `internal/engine/coordinator.go`
- Create: `internal/engine/engine_test.go`

**Interfaces:**
- Consumes: `pathutil`, `ignore`, `state`, `backend.RemoteStore`, `watcher`, `planner`, `tests/mockdrive` (tests only).
- Produces:
  - `engine.EventType` (`EventStateChanged`, `EventTransferProgress`, `EventConflictDetected`, `EventConflictResolved`, `EventActivityAdded`)
  - `engine.BusEvent`, `engine.TransferItemProgress`
  - `engine.ProgressBus` (`NewProgressBus`, `Subscribe`, `PublishState`, `PublishProgress`, `PublishConflict`, `PublishActivity`, `SnapshotProgress`)
  - `engine.BackoffPolicy` (`NextDelay(attempt int, retryAfter time.Duration) time.Duration`)
  - `engine.Options`, `engine.StoreFactory`, `engine.Coordinator` (`NewCoordinator`, `Start`, `Stop`, `PauseMapping`, `ResumeMapping`, `PauseAll`, `ResumeAll`, `TriggerScan`, `RetryAll`, `ResolveConflict`, `MappingState`, `Progress`)

- [ ] **Step 1: Write failing tests in `internal/engine/engine_test.go`**

Construct an E2E harness using real temp dirs, real `state.Open`, real `watcher.Watcher`, and `mockdrive.New`:
- `TestEngine_10kFilesScanAndBatchSync`: creates 10,000 small files across nested dirs, runs `Start` + sync to idle, verifies all 10,000 exist on `MockDrive` + in SQLite `entries` and `ProgressBus` never writes progress rows to SQLite.
- `TestEngine_WatcherRenamePlusEditRace`: renames and immediately edits a local file; verifies remote reflects the moved+updated file with no duplicate ghost file.
- `TestEngine_RemoteRenamePlusLocalEditRace`: `MockDrive.SimulateRename` while local edits the original path; verifies convergent sync with no duplicate file.
- `TestEngine_UnicodeNFCNFDAndCaseCollision`: NFD local filename + NFC remote filename converge cleanly; case collision triggers `path_case_collision`.
- `TestEngine_RateLimit429AndDegraded503Recovery`: injects 429 (`RetryAfter`) then persistent 503 exceeding `MaxRetries`; verifies mapping transitions to `"degraded"`, then clears 503, calls `RetryAll`, and verifies recovery to `"idle"`.
- `TestEngine_TwoWayConflicts_QueueAndAutoRename`: verifies `queue` pauses only conflicted path while sibling files keep syncing, tests `ResolveConflict` for `keep_local`, `keep_remote`, `keep_both`, and tests `auto_rename` conflict copy creation.
- `TestEngine_BackupMode_EndToEnd`: verifies `ResolveConflict(..., "keep_remote")` returns error on `backup` mapping; verifies `auto_rename` renames remote copy (`(cloud conflict ...)`) without altering local file; verifies remote deletion re-uploads local file; verifies `BackupDeleteRemote=false` preserves remote copy on local delete while `true` deletes it.
- `TestEngine_CrashLeftoverTempAndSelectiveUnsyncSafety`: drops `.insync-alt.tmp.stale` before `Start`, verifies swept without upload; adds ignored file inside a synced dir, excludes dir in `selective_rules`, verifies local dir is preserved and activity warning emitted.

- [ ] **Step 2: Run tests to verify failure**

Run: `$env:CGO_ENABLED='0'; go test ./internal/engine/...`
Expected: FAIL because `internal/engine` is not implemented.

- [ ] **Step 3: Implement `progress.go`, `backoff.go`, `executor.go`, `coordinator.go`**

- `progress.go`: non-blocking pub/sub with ~10 Hz throttle on `EventTransferProgress` and full in-memory snapshot tracking active transfers.
- `backoff.go`: exponential backoff (`1s` base, `2x`, `5m` max, ±20% jitter, overridden by `max(backoff, RetryAfter)` when `ErrRateLimit.RetryAfter > 0`).
- `executor.go`: runs `planner.Plan` output against `RemoteStore` + local FS; downloads atomically to `<local_root>/.insync-alt.tmp.<uuid>`, verifies bytes, then `os.Rename`; computes `watcher.ComputeSHA256` on demand only for changed/ambiguous paths before planning; records base updates through `state.BatchWriter`.
- `coordinator.go`: sweeps leftover `.insync-alt.tmp.*` on mapping startup, resolves `EffectiveConflictPolicy` from `mapping.ConflictPolicy` (falling back to `store.GetSetting(ctx, "default_conflict_policy")` or `state.PolicyQueue` if unset), starts `watcher.Watcher` + `RemoteStore.WatchChanges` + `ReconcileInterval` (default `15m`) ticker per mapping, serializes reconcile passes per mapping while transferring files with a bounded worker pool, enforces `backup` vs `two_way` guards in `ResolveConflict`, and updates mapping state (`idle`/`scanning`/`syncing`/`paused`/`degraded`/`conflict`).

- [ ] **Step 4: Run full M1 verification suite (standard + `-race` + `CGO_ENABLED=0` build)**

Run: `$env:CGO_ENABLED='0'; go build ./...`
Run: `$env:CGO_ENABLED='0'; go test -v ./...`
Run: `$env:CGO_ENABLED='1'; go test -race ./...`
Expected: `go build` succeeds and all packages pass under both `CGO_ENABLED=0` and `-race`.

- [ ] **Step 5: Commit**

```powershell
git add internal/engine
git commit -m "feat(m1): implement sync coordinator, atomic executor, backoff, progress bus, and E2E suite"
```
