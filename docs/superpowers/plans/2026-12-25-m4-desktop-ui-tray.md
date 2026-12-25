# M4 Native Desktop UI, System Tray, IPC Client & Recovery Tests Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver M4: long-lived IPC client with reconnect hydration and detached `syncd` autostart (`internal/ui/ipcclient`), pure-Go native GPU UI and system tray strictly isolated behind `github.com/egoist/mygo@v1.0.0-beta.15` (`internal/ui/view`), thin desktop entrypoint (`cmd/syncui`), and M4 architecture-boundary + autostart + UI hard-kill/reconnect recovery contract tests (`tests/contract`).

**Architecture:** `internal/ui/ipcclient` wraps `pkg/ipc.Client` in a reconnecting session manager that subscribes (`daemon.subscribe`) *before* hydrating (`daemon.status`, `account.list`, `mapping.list`, `conflict.list`, `activity.list`) while buffering and replaying concurrent notifications so zero events are dropped across initial connect or reconnect; when dialing fails and `NoAutostart` is false, it launches `syncd` as a detached background process (Windows `CREATE_NEW_PROCESS_GROUP | CREATE_NO_WINDOW` + `HideWindow`, Linux `Setsid`). `internal/ui/view` owns 100% of `github.com/egoist/mygo` imports (`mygo`, `mygo/ui`, `mygo/style`), renders the system tray (`mygo.NewTray`), flyout panel (`mygo.NewFlyout`), and 4-tab main dashboard window (`Overview & Activity`, `Accounts & Mappings`, `Selective Sync & Ignore`, `Conflicts`), marshals background snapshot updates onto the UI main thread via `ui.Context.Post`, and keeps `syncd` running when the window is closed or the UI exits. `cmd/syncui` parses `--endpoint`, `--syncd-bin`, `--no-autostart`, and `--version` and delegates strictly to `ipcclient` and `view`.

**Tech Stack:** Go `1.27.5` (`windows/amd64` + `linux/amd64`, `CGO_ENABLED=0`), `github.com/egoist/mygo v1.0.0-beta.15` (`ui`, `style`, D3D11 on Windows, Vulkan/CPU fallback on Linux, StatusNotifierItem tray on Linux, native tray on Windows), `pkg/ipc`, stdlib `image`/`image/png`, `os/exec`, `go/parser`.

**Spec:** [2026-12-23-insync-alt-design.md](../specs/2026-12-23-insync-alt-design.md) (§3 Constraints, §4.2 Pure Go Stack & `mygo` Isolation, §5 Repository Layout, §6.6 Local IPC Contract, §6.7 Thin Native UI Shell, §7 M4 Exit Criteria).

## Global Constraints

- Module path is `insync-alt`; Go toolchain `1.27.5`.
- Never move, read as Go vendor, or modify root `vendor/` (holds reference installers). Always pass `-mod=readonly` to `go build`, `go vet`, `go test`, and `go list`.
- Lock `github.com/egoist/mygo` to exact version `v1.0.0-beta.15` in `go.mod` using `GOPROXY=https://goproxy.cn,direct`.
- On this Windows host, `go.exe` and `.git/index.lock` fail inside the terminal sandbox; run `go` and `git add`/`git commit` with `BypassSandbox: true`.
- Full M4 verification gate (all 5 commands MUST pass):
  1. `$env:CGO_ENABLED='0'; go build -mod=readonly ./...`
  2. `$env:GOOS='linux'; $env:GOARCH='amd64'; $env:CGO_ENABLED='0'; go build -mod=readonly ./...`
  3. `$env:CGO_ENABLED='0'; go vet -mod=readonly ./...`
  4. `$env:CGO_ENABLED='0'; go test -mod=readonly ./...`
  5. `$env:CGO_ENABLED='1'; go test -mod=readonly -race ./...`
- Strict architecture boundary: `internal/ui/...` and `cmd/syncui/...` MUST NOT import `internal/state`, `internal/watcher`, `internal/engine`, `internal/backend`, `internal/rpc`, `github.com/rclone/rclone`, `modernc.org/sqlite`, or `github.com/zalando/go-keyring`.
- Strict UI library isolation: ONLY `internal/ui/view/...` may import `github.com/egoist/mygo` (or subpackages `mygo/ui`, `mygo/style`).
- Never read or write `~/.config/rclone/rclone.conf`.
- Never leak plaintext OAuth tokens, client secrets, WebDAV passwords, or bearer tokens into logs, SQLite, IPC state caches, or lingering UI signals after submit/close.
- Never embed or reference proprietary code or binaries from `vendor/`.
- Keep all existing M1/M2/M3 behavior and tests passing without weakening assertions.

## Review Focus

1. **Missed Events During Reconnect Hydration**: Calling `daemon.status`/`conflict.list`/`activity.list` *before* `daemon.subscribe` drops events emitted mid-hydration. `ipcclient` MUST call `daemon.subscribe` first, buffer incoming `event.*` notifications during hydration, replace the snapshot, and replay buffered notifications while deduplicating activities by `ID` and conflicts by `ID`. (Pinned in Task 1.)
2. **Linux StatusNotifierItem Click/Bounds Limitation**: Per `mygo@v1.0.0-beta.15/flyout.go`, Linux tray icons report neither bounds nor guaranteed primary clicks on all panels. On Linux, `tray.SetMenu(menu)` MUST remain attached and include both `"Show Quick Panel"` (opens flyout centered) and `"Open Dashboard"` alongside `tray.OnClick(toggleFlyout)`. On Windows/macOS, `TrayOptions.Menu` stays unset so `OnClick` toggles the flyout and `OnRightClick` shows the popup menu via `PopUpMenu` + `defer SetMenu(nil)`. (Pinned in Task 2.)
3. **Backup Mode `keep_remote` Guard & Partial Batch Resolution**: `backup` mappings forbid `keep_remote`. Both single-row and batch resolution in Conflict Center MUST disable/reject `keep_remote` for `backup` mappings (allowing `keep_local` and `keep_both`), and batch resolution must report per-conflict failures rather than stopping silently. (Pinned in Task 3.)
4. **Blocking OS Dialogs & Secret Clearing on UI Main Thread**: `mygo.Dialog.Open` blocks until the user responds and must NEVER run on the UI main thread; launch it in a goroutine and deliver the selected path via `ui.Context.Post`. Password, bearer token, BYOCID `client_secret`, and OAuth pasted callback/code signals MUST use `.Password(true)` (where secret) and be cleared immediately on submit, cancel, or dialog close. (Pinned in Task 3.)
5. **Detached `syncd` Autostart & UI Hard-Kill Continuity**: Exiting or force-killing `syncui` MUST NOT stop or terminate `syncd` (no `daemon.shutdown` on UI quit, no shared process group killing child on parent exit); reconnecting a new `ipcclient` / `syncui` MUST restore status, active transfers, mappings, pending conflicts, and activity history with `syncd`'s PID unchanged and zero byte corruption. (Pinned in Tasks 1 & 4.)

---

### Task 1: Long-Lived IPC Client, Event-Safe Hydration & Detached `syncd` Autostart (`internal/ui/ipcclient`)

**Files:**
- Create: `internal/ui/ipcclient/state.go`
- Create: `internal/ui/ipcclient/client.go`
- Create: `internal/ui/ipcclient/methods.go`
- Create: `internal/ui/ipcclient/autostart.go`
- Create: `internal/ui/ipcclient/autostart_windows.go`
- Create: `internal/ui/ipcclient/autostart_unix.go`
- Create: `internal/ui/ipcclient/client_test.go`
- Create: `internal/ui/ipcclient/autostart_test.go`

**Interfaces:**
- Consumes: `insync-alt/pkg/ipc` (`DialClient`, `Client`, `DefaultEndpoint`, `Notification`, all method/event constants and DTOs), stdlib `context`, `encoding/json`, `os/exec`, `sync`, `time`, `golang.org/x/sys/windows` (Windows process creation flags).
- Produces in package `ipcclient`:
  - `const DefaultActivityLimit = 200`, `const DefaultReconnectBase = 250 * time.Millisecond`, `const DefaultReconnectMax = 10 * time.Second`, `const DefaultAutostartTimeout = 10 * time.Second`.
  - `type Options struct`: `Endpoint string`, `SyncdBin string`, `NoAutostart bool`, `ReconnectBase time.Duration`, `ReconnectMax time.Duration`, `AutostartTimeout time.Duration`, `RequestTimeout time.Duration`, `ActivityLimit int`, `Dial func(ctx context.Context, endpoint string) (*ipc.Client, error)` (optional test hook; nil uses `ipc.DialClient`).
  - `type Snapshot struct`:
    - `Connected bool`
    - `Connecting bool`
    - `LastError string`
    - `UpdatedAt time.Time`
    - `Status ipc.DaemonStatusResult`
    - `Accounts []ipc.AccountInfo`
    - `Mappings []ipc.MappingInfo`
    - `Conflicts []ipc.ConflictInfo`
    - `Activities []ipc.ActivityInfo`
    - `ActiveTransfers []ipc.TransferProgressItem`
    - `PendingConflictCount() int` (helper method on `Snapshot`)
    - `Clone() Snapshot` (deep slice copy so readers never race with updater)
  - `type Client struct`:
    - `New(opts Options) *Client`
    - `(*Client).Start(ctx context.Context) error` (resolves endpoint if empty; tries initial dial; if failed and `!NoAutostart`, calls `autostartSyncd` then polls dial up to `AutostartTimeout`; if connected hydrates synchronously before returning `nil`; starts background supervisor/reconnect goroutine regardless so `syncui` can also open in disconnected-retrying state if `NoAutostart` or startup dial fails — returns non-nil error only for invalid config/endpoint resolution)
    - `(*Client).Close() error` (idempotent; cancels reconnect loop, closes active `pkg/ipc.Client`, waits for supervisor goroutine exit; NEVER calls `daemon.shutdown`)
    - `(*Client).Snapshot() Snapshot`
    - `(*Client).Connected() bool`
    - `(*Client).Subscribe(fn func(Snapshot)) (unsubscribe func())` (non-blocking listener registration; listeners receive cloned `Snapshot` outside mutex)
    - `(*Client).TriggerReconnect()` (wakes backoff sleep immediately for manual Retry button)
    - `(*Client).Refresh(ctx context.Context) error` (re-runs full hydration snapshot read when connected)
    - `(*Client).Endpoint() string`
    - `(*Client).Call(ctx context.Context, method string, params any, resultOut any) error` (delegates to current live `pkg/ipc.Client`; returns `ErrDisconnected` if nil)
    - `var ErrDisconnected = errors.New("ipcclient: disconnected from syncd")`
  - Typed RPC helpers (in `methods.go`, reusing `pkg/ipc` DTOs verbatim; mutating calls that change server truth without a dedicated `event.*` notification trigger best-effort `Refresh` so the snapshot stays consistent):
    - `Ping(ctx) (ipc.PingResult, error)`
    - `DaemonStatus(ctx) (ipc.DaemonStatusResult, error)`
    - `ListAccounts(ctx) ([]ipc.AccountInfo, error)`
    - `StartOAuth(ctx, ipc.StartOAuthParams) (ipc.StartOAuthResult, error)`
    - `CompleteOAuth(ctx, ipc.CompleteOAuthParams) (ipc.CompleteOAuthResult, error)`
    - `AddWebDAV(ctx, ipc.AddWebDAVParams) (ipc.AddWebDAVResult, error)`
    - `RemoveAccount(ctx, accountID string) error`
    - `ReauthAccount(ctx, ipc.AccountReauthParams) (ipc.AccountReauthResult, error)`
    - `ListMappings(ctx, accountID string) ([]ipc.MappingInfo, error)`
    - `CreateMapping(ctx, ipc.MappingCreateParams) (ipc.MappingInfo, error)`
    - `UpdateMapping(ctx, ipc.MappingUpdateParams) (ipc.MappingInfo, error)`
    - `DeleteMapping(ctx, mappingID string) error`
    - `PauseMapping(ctx, mappingID string) (ipc.MappingInfo, error)`
    - `ResumeMapping(ctx, mappingID string) (ipc.MappingInfo, error)`
    - `ListRemoteTree(ctx, ipc.RemoteListTreeParams) ([]ipc.RemoteTreeEntry, error)`
    - `GetSelectiveSync(ctx, mappingID string) ([]ipc.SelectiveRuleDTO, error)`
    - `SetSelectiveSync(ctx, mappingID string, rules []ipc.SelectiveRuleDTO) ([]ipc.SelectiveRuleDTO, error)`
    - `GetIgnoreRules(ctx, scope string) ([]string, error)`
    - `SetIgnoreRules(ctx, scope string, patterns []string) ([]string, error)`
    - `ListConflicts(ctx, mappingID, status string) ([]ipc.ConflictInfo, error)`
    - `ResolveConflict(ctx, conflictID, resolution string) (ipc.ConflictInfo, error)`
    - `SetConflictPolicy(ctx, mappingID, policy string) (ipc.ConflictSetPolicyParams, error)`
    - `ListActivities(ctx, ipc.ActivityListParams) ([]ipc.ActivityInfo, error)`
    - `TriggerScan(ctx, mappingID string) error`
    - `PauseAll(ctx) error`
    - `ResumeAll(ctx) error`
    - `RetryAll(ctx) error`
  - `func ResolveSyncdBinary(explicit string) (string, error)` (exported for test clarity: checks `explicit`, then sibling of `os.Executable()` (`syncd` / `syncd.exe`), then `exec.LookPath("syncd")`).

- [ ] **Step 1: Write failing tests in `internal/ui/ipcclient/client_test.go` and `internal/ui/ipcclient/autostart_test.go`**

Include tests:
- `TestSubscribeBeforeHydrateReplaysBufferedEvents`: mock NDJSON server over `net.Pipe()` verifies `daemon.subscribe` arrives before `daemon.status`, emits `event.activity_added` and `event.conflict_detected` while `account.list` is blocked, then verifies both events appear in the final hydrated `Snapshot` without duplicates or loss.
- `TestReconnectBackoffAndFullRehydration`: first connection drops mid-stream; client flips `Connected` to `false`, backs off exponentially (short `ReconnectBase: 20ms, ReconnectMax: 80ms`), reconnects, re-subscribes, and replaces stale state with fresh daemon status, accounts, mappings, conflicts, and activities.
- `TestEventApplicationAndAggregateState`: applies `event.state_changed` (per-mapping and global), `event.transfer_progress`, `event.conflict_detected`, `event.conflict_resolved`, and `event.activity_added` (dedup by ID + cap at `ActivityLimit`), verifying aggregate state priority (`syncing > scanning > degraded > offline > conflict > all paused > idle`) and `PendingConflictCount()`.
- `TestMutatingRPCsRefreshSnapshotAndCloseKeepsDaemonAlive`: verifies `AddWebDAV`, `CreateMapping`, `PauseAll`, `ResumeAll`, `ResolveConflict`, and `SetConflictPolicy` update server state and refresh snapshot; verifies `Close()` closes the pipe without sending `daemon.shutdown`.
- `TestAutostartSpawnsDetachedAndHandlesMissingBinary`: builds a tiny stub/helper test process (using `os.Args[0]` `-test.run=TestHelperSyncdStub` or a temp compiled Go binary) and verifies: (a) `ResolveSyncdBinary` preference order (`explicit` -> sibling -> PATH), (b) when initial dial fails and `NoAutostart == false`, `syncd` is launched with `--endpoint <ep>` and detached platform `SysProcAttr`, client connects & hydrates, and `client.Close()` leaves the child alive until killed by the test; (c) missing binary records a clear `LastError` without panicking.

- [ ] **Step 2: Run tests to verify failure**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly ./internal/ui/ipcclient/...
```
Expected: FAIL (package/types undefined).

- [ ] **Step 3: Implement `state.go`, `client.go`, `methods.go`, `autostart.go`, `autostart_windows.go`, `autostart_unix.go`**

Key implementation rules:
- In `client.go`: `hydrateAndAttach` MUST:
  1. Call `daemon.subscribe` (empty `Events` = all 5 event types).
  2. Start buffering goroutine draining `conn.Events()` into a buffered slice until hydration completes (preserving order; stop buffering if `conn.Events()` closes).
  3. Call `daemon.status`, `account.list`, `mapping.list`, `conflict.list` (all statuses `""`), and `activity.list` (`Limit: activityLimit`).
  4. Under `c.mu`: apply hydrated base snapshot, replay buffered notifications in order, set `Connected = true`, `Connecting = false`, `LastError = ""`, `UpdatedAt = now`, then unlock and notify listeners.
  5. Drain remaining `conn.Events()` live until connection closes; on disconnect mark `Connected = false` and enter jittered exponential backoff (`base * 2^attempt`, capped at `max`, ±20% jitter), wakeable by `TriggerReconnect()` or `ctx.Done()`.
- In `state.go`: `applyNotification` handles all 5 `ipc.Event*` types cleanly; `aggregateState(globalPaused bool, mappings []ipc.MappingInfo)` mirrors `internal/rpc/handlers_daemon.go`. Deduplicate activities by `ID` (newest first, capped at `activityLimit`) and conflicts by `ID`.
- In `autostart_windows.go` (`//go:build windows`): `CreationFlags: windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_NO_WINDOW`, `HideWindow: true`, `Stdin/Stdout/Stderr: nil`.
- In `autostart_unix.go` (`//go:build !windows`): `Setsid: true`, `Stdin/Stdout/Stderr: nil`.
- Never log or embed passwords/tokens/client_secret in `LastError` or errors.

- [ ] **Step 4: Run tests and race check**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly -v ./internal/ui/ipcclient/...
$env:CGO_ENABLED='1'
go test -mod=readonly -race ./internal/ui/ipcclient/...
```
Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add internal/ui/ipcclient
git commit -m "feat(ui): add reconnecting ipcclient with event-safe hydration and syncd autostart"
```

---

### Task 2: Lock `mygo@v1.0.0-beta.15` & Build Native UI Core, Tray, Flyout & Main Shell (`internal/ui/view`)

**Files:**
- Modify: `go.mod`, `go.sum`
- Create: `internal/ui/view/styles.go`
- Create: `internal/ui/view/icons.go`
- Create: `internal/ui/view/state.go`
- Create: `internal/ui/view/tray.go`
- Create: `internal/ui/view/flyout.go`
- Create: `internal/ui/view/shell.go`
- Create: `internal/ui/view/app.go`
- Create: `internal/ui/view/flyout_shell_test.go`

**Interfaces:**
- Consumes: `github.com/egoist/mygo@v1.0.0-beta.15` (`mygo`, `mygo/ui`, `mygo/style`), `insync-alt/internal/ui/ipcclient`, `insync-alt/pkg/ipc`.
- Produces in package `view`:
  - `const (TabOverview = 0; TabAccounts = 1; TabRules = 2; TabConflicts = 3)`
  - `type Options struct`:
    - `Version string`
    - `Client *ipcclient.Client`
    - `PickDirectory func(parent *mygo.Window, title string) (string, error)` (defaults to `mygo.Dialog.Open` with `Directory: true` called off main thread)
    - `OpenExternal func(url string) error` (defaults to `mygo.Shell.OpenExternal`)
    - `OnQuit func()` (defaults to `mygo.App.Quit`)
    - `OnOpenDashboard func(tab int)` (wired to show main window & select tab)
  - `func Run(ctx context.Context, opts Options) error` (runs `mygo.App` event loop with tray, flyout, and main dashboard window; closing main window or flyout when `!e.Quitting` hides instead of quitting; context cancellation calls `mygo.App.Quit()`; quitting UI NEVER sends `daemon.shutdown`).
  - `func StateIconPNG(state string, pendingConflicts int) []byte` (generates crisp 32x32 RGBA PNG tray icon with state color and small amber/red badge dot when `pendingConflicts > 0`).
  - `type viewState struct` (internal to package `view`, shared by `flyout.go`, `shell.go`, `accounts_mappings.go`, `rules.go`, `conflicts_activity.go`): holds `client *ipcclient.Client`, `opts Options`, `snapshot *ui.Signal[ipcclient.Snapshot]`, `activeTab *ui.Signal[int]`, `bannerErr *ui.Signal[string]`, `bannerInfo *ui.Signal[string]`, `busy *ui.Signal[bool]`, `applySnapshot(ipcclient.Snapshot)`, `runAsync(c *ui.Context, fn func(context.Context) error, onOK func())`, `pickDir(c *ui.Context, title string, onPick func(string))`, `openURL(c *ui.Context, rawURL string)`, `openDashboard(tab int)`.
  - Stub tab placeholders for Tasks 3's 3 pages? Wait: no stubs left behind — Task 2 defines `renderOverviewTab(vs *viewState)` and clean hook functions/signals in `shell.go` (`accountsPage`, `rulesPage`, `conflictsPage`) with minimal real summary text OR better yet: implement `renderOverviewTab` fully in Task 2 and have Task 3 replace the 3 tab body files (`accounts_mappings.go`, `rules.go`, `conflicts_activity.go`) so `internal/ui/view` compiles cleanly on every commit! Actually, putting minimal initial tab bodies in `shell.go`? No — don't write throwaway stubs; make Task 2 deliver `styles.go`, `icons.go`, `state.go`, `tray.go`, `flyout.go`, `shell.go` (showing Overview & Activity completely + routing tabs via `ui.TabPanels`), `app.go`, and have Task 3 implement the remaining 3 page files and wire them into `ui.TabPanels`. Wait — `shell.go` should avoid unused dead stubs; keep Task 2's `TabPanels` wired cleanly to `vs.renderOverviewTab` and 3 minimal `func(vs *viewState)` page declarations? Even cleaner: let `viewState` have `pages` or directly call `vs.renderAccountsTab`, `vs.renderRulesTab`, `vs.renderConflictsTab` implemented as concise empty-state panels in Task 2 that Task 3 replaces in full — wait, user rule forbids fake stubs masquerading as complete features, so clearly commit Task 2 as "UI core, tray, flyout & overview shell" with real empty-state labels ("Accounts & Mappings (loading in Task 3)"? No, just build Task 2's `MainView` with Overview tab wired and Task 3 adds the 3 tab entries + tests — zero placeholder strings anywhere!).

- [ ] **Step 1: Lock `github.com/egoist/mygo@v1.0.0-beta.15` in `go.mod` / `go.sum`**

Run (with `BypassSandbox: true`):
```powershell
$env:GOPROXY='https://goproxy.cn,direct'
go get github.com/egoist/mygo@v1.0.0-beta.15
```
Expected: `go.mod` locks `github.com/egoist/mygo v1.0.0-beta.15` (exact version); `vendor/` untouched. Verify with `go list -mod=readonly -m github.com/egoist/mygo`.

- [ ] **Step 2: Write failing headless tests in `internal/ui/view/flyout_shell_test.go`**

Include tests (using `ui.NewTester` + real `ipcclient.Client` over `net.Pipe()` mock JSON-RPC server):
- `TestStateIconPNGProducesValidStateIcons`: decodes `StateIconPNG` for `idle`, `scanning`, `syncing`, `paused`, `conflict`, `degraded`, `offline`, `disconnected` with `pendingConflicts` = 0 and 3, asserts 32x32 valid PNG and that conflict badge changes rendered pixels.
- `TestFlyoutViewLiveProgressPauseAndConflictBadge`: renders `flyoutView(vs)` at `360x420`, pushes `event.transfer_progress` and `event.conflict_detected`, asserts file name, percentage/speed, and conflict count badge render, clicks `"Pause All"` -> verifies `sync.pause_all` sent; flips `global_paused: true`, clicks `"Resume All"` -> verifies `sync.resume_all` sent; clicks conflict badge -> verifies `OnOpenDashboard(TabConflicts)` invoked; checks `len(tt.Untracked()) == 0`.
- `TestShellOverviewBannerAndActions`: renders `mainView(vs)` at `980x680`, checks disconnected banner appears when `!Connected`, checks global status + live transfers + recent activity appear after connect/hydrate, clicks `"Scan Now"` / `"Retry Errors"` (when `degraded`), checks `sync.trigger_scan` / `sync.retry_all` RPC sent; checks `len(tt.Untracked()) == 0`.

- [ ] **Step 3: Run tests to verify failure**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly ./internal/ui/view/...
```
Expected: FAIL (package/types undefined).

- [ ] **Step 4: Implement `styles.go`, `icons.go`, `state.go`, `tray.go`, `flyout.go`, `shell.go`, `app.go`**

Key implementation details verified against `mygo@v1.0.0-beta.15`:
- `styles.go`: palette helpers using `s.Palette` (`Surface`, `Background`, `Border`, `Text`, `TextMuted`, `Accent`, `Danger`, `Success`) plus semantic status badge colors (`stateColor(state string)`), spacing, card, row, pill, header styles.
- `icons.go`: procedural 32x32 RGBA PNG generator via `image.NewNRGBA` + `png.Encode`, cached by `(state, hasConflicts)`.
- `state.go`: `viewState` uses `ui.NewSignalFunc(..., nil)` for `snapshot`, `ui.NewSignal` for scalars (`activeTab`, `bannerErr`, `bannerInfo`, `busy`); `applySnapshot` updates `snapshot` on UI main thread; `formatBytes`, `formatRate`, `formatETA`, `friendlyState`, `runAsync` (spawns goroutine, calls `c.Post` on completion to update banners/busy state).
- `tray.go`: builds `*mygo.Menu` with dynamic labels/enabled state via `ItemByID` (`"status"`, `"panel"`, `"dashboard"`, `"toggle_pause"`, `"conflicts"`, `"scan"`, `"retry"`, `"quit"`). On `runtime.GOOS == "linux"`, keeps `tray.SetMenu(menu)` installed AND registers `tray.OnClick(toggleFlyout)`. On non-Linux, leaves `TrayOptions.Menu` unset, binds `tray.OnClick(toggleFlyout)` and `tray.OnRightClick` (`flyout.Hide(); tray.SetMenu(menu); defer tray.SetMenu(nil); tray.PopUpMenu()`).
- `flyout.go`: `mygo.NewFlyout(mygo.FlyoutOptions{Tray: tray, Placement: mygo.PlacementTop, Gap: 6, Width: 360, Height: 420, Hidden: true, Focusable: true, Shadow: true, Content: ui.View(...)})` with `OnClose` hiding when `!e.Quitting`. View shows status pill, connection warning if disconnected, live `ActiveTransfers` list with `ui.ProgressBar`, byte/speed/ETA readout, `"Pause All"`/`"Resume All"`, `"Pending Conflicts (N)"` button (jumping to `TabConflicts`), `"Scan Now"`, `"Retry Errors"` (shown when degraded/offline), `"Open Dashboard"`, `"Quit UI"`.
- `app.go`: `mygo.App.SetName("insync-alt")`, `WhenReady` creates tray, flyout, and main window (`980x680`, `MinWidth: 760, MinHeight: 520`), hooks `mainWin.OnClose` (`if !e.Quitting { e.PreventDefault(); mainWin.Hide() }`), subscribes to `opts.Client.Subscribe(...)` and bridges updates onto main thread via `mainWin.Update(func() { vs.applySnapshot(snap); syncTray(...) })`, and runs `mygo.App.Run()`. Also starts a watcher goroutine on `ctx.Done()` calling `mygo.App.Quit()`.
- Wait: note `mygo.Window.Update` — double-check its exact signature via `go doc` before calling it during implementation (or bridge with `ui.Current().Post` from the view's `ui.OnCleanup` subscription — actually `ui.Current().Post` inside `mainView` works identically in both real windows and `ui.NewTester`, AND `mainWin.Update` or `ui.Context.Post` updates signals on main thread!). Prefer subscribing inside `app.go` with `mainWin.Update` (after checking `go doc github.com/egoist/mygo.Window.Update`) or posting through a stored `*ui.Context` from `mainView` so `syncTray` also updates even when main window is hidden. Double-check `mygo.Window.Update` runs even while hidden!

- [ ] **Step 5: Run tests and dual-platform `CGO_ENABLED=0` build check**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly -v ./internal/ui/view/...
go build -mod=readonly ./...
$env:GOOS='linux'; $env:GOARCH='amd64'; $env:CGO_ENABLED='0'
go build -mod=readonly ./...
```
Expected: All PASS and both Windows/Linux pure-Go builds succeed.

- [ ] **Step 6: Commit**

```powershell
git add go.mod go.sum internal/ui/view
git commit -m "feat(ui): lock mygo v1.0.0-beta.15 and add tray, flyout, and dashboard shell"
```

---

### Task 3: Accounts & Mappings, Selective Sync & Ignore Rules, Conflict Center & Activity Log (`internal/ui/view`)

**Files:**
- Create: `internal/ui/view/accounts_mappings.go`
- Create: `internal/ui/view/rules.go`
- Create: `internal/ui/view/conflicts_activity.go`
- Modify: `internal/ui/view/shell.go` (wire all 4 tabs: `Overview`, `Accounts & Mappings`, `Selective Sync & Ignore`, `Conflicts`)
- Create: `internal/ui/view/views_test.go`

**Interfaces:**
- Consumes: `viewState` and helpers from Task 2, `ipcclient.Client` typed RPC methods from Task 1, `pkg/ipc` DTOs, `mygo/ui` widgets (`ui.Dialog`, `ui.AlertDialog`, `ui.SelectNamed`, `ui.Tree`, `ui.TextInput`, `ui.TextArea`, `ui.Checkbox`, `ui.Segmented`, `ui.For`, `ui.Show`, `ui.ScrollView`).
- Produces: complete interactive views inside package `view` for every §6.7.2 module:
  - `func renderAccountsMappingsTab(vs *viewState)`
  - `func renderRulesTab(vs *viewState)`
  - `func renderConflictsTab(vs *viewState)`

- [ ] **Step 1: Write failing headless tests in `internal/ui/view/views_test.go`**

Include tests (using `ui.NewTester` + real `ipcclient.Client` + mock NDJSON JSON-RPC server over `net.Pipe()`, plus injected `PickDirectory` and `OpenExternal`):
- `TestAccountsTab_AddWebDAVAndClearSecrets`: opens Add Account dialog, selects `webdav`, fills display name, URL, user, password, submits -> asserts `account.add_webdav` received exact values, dialog closes, and reopening dialog shows blank password field (no retained secret).
- `TestAccountsTab_OAuthManualFlowAndBYOCID`: opens Add Account dialog, selects `gdrive`, fills BYOCID `client_id` & `client_secret` and checks headless/manual mode, clicks `"Start Authorization"` -> asserts `account.start_oauth` payload includes BYOCID & `Headless: true`; clicks `"Open in Browser"` -> asserts `OpenExternal` invoked with returned `AuthURL`; displays `FallbackReason` notice; pastes callback code, clicks `"Complete Authorization"` -> asserts `account.complete_oauth` sent and secret/code fields cleared.
- `TestMappingsTab_CreateBackupMappingWithDirectoryPickerAndRemoteBrowser`: opens New Mapping dialog, clicks `"Browse…"` -> asserts `PickDirectory` called (off main thread) and fills local path; browses remote directory via `remote.list_tree` and selects subfolder `"Docs"`; switches mode to `backup`, toggles `backup_delete_remote`, picks `conflict_policy: "auto_rename"`, submits -> asserts `mapping.create` sends exact fields.
- `TestRulesTab_SelectiveSyncAndIgnoreEditor`: loads mapping's remote tree via `remote.list_tree` and existing `selective_sync.get`, toggles a folder exclude + `auto_sync_new_children`, clicks `"Save Selective Rules"` -> asserts `selective_sync.set` payload; switches ignore scope between `global` and mapping ID, edits `.gitignore` textarea, saves -> asserts `ignore.set`; verifies server validation error surfaces in UI banner.
- `TestConflictsTab_BackupKeepRemoteGuardBatchAndPolicies`: seeds one `two_way` conflict (`c-two`) and one `backup` conflict (`c-bak`); asserts `Keep Remote` button on `c-bak` is disabled; selects both conflicts for batch resolve and asserts batch `Keep Remote` skips/blocks `c-bak` with visible error while resolving `c-two`, or disables batch `Keep Remote` when any selected conflict belongs to a `backup` mapping (assert exact clear message); resolves `c-bak` with `keep_both` -> asserts `conflict.resolve` sent; switches global policy (`queue`/`auto_rename`) and per-mapping policy (`inherit`/`queue`/`auto_rename`) -> asserts `conflict.set_policy` sent.
- `TestActivityLogDisplaysStreamedEventsAndFilters`: verifies live `event.activity_added` appears immediately and filters cleanly by mapping / search text.

- [ ] **Step 2: Run tests to verify failure**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly -run 'Test(AccountsTab|MappingsTab|RulesTab|ConflictsTab|ActivityLog)' ./internal/ui/view/...
```
Expected: FAIL (missing tab renderers).

- [ ] **Step 3: Implement `accounts_mappings.go`, `rules.go`, `conflicts_activity.go`, and wire into `shell.go`**

Key design details:
- Keep every form dialog's local signals scoped inside the dialog closure so closing the dialog disposes all form state automatically, AND explicitly clear secret signals (`password`, `bearerToken`, `clientSecret`, `codeOrURL`) right before/after RPC submit and on cancel.
- Mask `Password`, `BearerToken`, `ClientSecret` with `.Password(true)` on `ui.TextInput`.
- For `PickDirectory`, call `opts.PickDirectory(mainWin, title)` inside `go func()` and post result back via `c.Post(func() { localRoot.Set(chosen) })` — NEVER block the UI main thread.
- For Remote Folder Browser inside Add/Edit Mapping dialog: call `ListRemoteTree` with `Recursive: false`, show breadcrumb path + `"Up"` + clickable folder rows + `"Use This Folder"` button + editable path input so users can also enter a new remote path that doesn't exist yet.
- For Selective Sync (`rules.go`): call `ListRemoteTree` with `Recursive: true` (filtering `IsDir: true`) + `GetSelectiveSync`, build a tree of `selectiveNode{RelPath, Name, Children}` rendered with `ui.Tree`, show per-row Include/Exclude state toggle (honoring nearest ancestor rule visually) + `auto_sync_new_children` checkbox; persist only explicit rule entries via `SetSelectiveSync`.
- For Conflict Center (`conflicts_activity.go`): parse `LocalMetaJSON` and `RemoteMetaJSON` into human-readable summary lines (size, mod time, hash/etag, falling back to raw JSON if malformed). Show mapping mode badge (`two_way` / `backup`). Disable `"Keep Remote"` on any `backup` conflict row, and on batch `"Keep Remote"` if any checked conflict belongs to a `backup` mapping (showing inline hint `"Keep Remote is unavailable for backup mappings"`). Check `tt.Untracked()` stays empty in tests.

- [ ] **Step 4: Run tests and race detector on `internal/ui/view`**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly -v ./internal/ui/view/...
$env:CGO_ENABLED='1'
go test -mod=readonly -race ./internal/ui/view/...
```
Expected: PASS.

- [ ] **Step 5: Commit**

```powershell
git add internal/ui/view
git commit -m "feat(ui): implement accounts/mappings, selective sync, ignore editor, conflicts, and activity views"
```

---

### Task 4: `cmd/syncui` Entrypoint, Architecture Boundary, Autostart & Hard-Kill Recovery Tests

**Files:**
- Create: `cmd/syncui/cli.go`
- Create: `cmd/syncui/main.go`
- Create: `cmd/syncui/cli_test.go`
- Modify: `tests/contract/recovery_test.go` (build `syncui` binary in `TestMain` alongside `syncd` and `syncctl`)
- Create: `tests/contract/ui_recovery_test.go`

**Interfaces:**
- Consumes: `insync-alt/internal/ui/ipcclient`, `insync-alt/internal/ui/view`.
- Produces:
  - `cmd/syncui` binary supporting `--endpoint`, `--syncd-bin`, `--no-autostart`, `--version` (exits 0 on `--version` / clean quit, 2 on bad flags, 1 on fatal startup error; `SIGINT`/`SIGTERM` exits UI cleanly without calling `daemon.shutdown`).
  - Contract tests pinning M4 exit criteria:
    - `TestArchBoundary_UIPackagesIsolated`
    - `TestSubprocess_AutostartSyncd`
    - `TestSubprocess_UIKillAndReconnectRecovery`

- [ ] **Step 1: Write failing tests in `cmd/syncui/cli_test.go` and `tests/contract/ui_recovery_test.go`**

Include tests:
- `cmd/syncui/cli_test.go`:
  - `TestParseFlags`: checks `--endpoint`, `--syncd-bin`, `--no-autostart`, `--version`, defaults, and unknown flag error (exit code 2).
- `tests/contract/ui_recovery_test.go`:
  - `TestArchBoundary_UIPackagesIsolated`: walks every `.go` file under `internal/ui` and `cmd/syncui` using `go/parser` (`parser.ImportsOnly`):
    - Asserts zero imports matching `insync-alt/internal/(state|watcher|engine|backend|rpc)`, `github.com/rclone/rclone`, `modernc.org/sqlite`, or `github.com/zalando/go-keyring`.
    - Asserts `github.com/egoist/mygo` (or subpackages) is ONLY imported under `internal/ui/view/`.
  - `TestSubprocess_AutostartSyncd`: creates isolated `recoveryEnv` (`HOME`/`USERPROFILE`/`LOCALAPPDATA`/`APPDATA`/`XDG_*`/`RCLONE_CONFIG`/`INSYNC_ALT_MASTER_KEY`), verifies endpoint is not listening, creates `ipcclient.New(ipcclient.Options{Endpoint: re.endpoint, SyncdBin: syncdBin, NoAutostart: false, AutostartTimeout: 10 * time.Second})`, calls `Start(ctx)`, asserts `Connected() == true` and `Status.PID > 0`, calls `Close()`, asserts `syncd` stays alive via `syncctl --json ping` returning the exact same PID, then shuts down cleanly via `syncctl shutdown`.
  - `TestSubprocess_UIKillAndReconnectRecovery`:
    - Starts real `syncd` + `controlledWebDAV` with sentinel password `M4_SENTINEL_PASS_8842_SECRET`.
    - Adds WebDAV account + `two_way` mapping, syncs baseline file, creates a real queued conflict (`conflict.txt` edited on both local and remote) so `pending_conflicts >= 1` and `activity.list` is non-empty, then stages a 512 KiB remote file (`large.bin`) with stalled GET at 64 KiB.
    - Spawns a real child helper process (`exec.Command(os.Args[0], "-test.run=TestHelperUIProcess")` with env `INSYNC_ALT_UI_HELPER=1` + `INSYNC_ALT_UI_ENDPOINT=<ep>` + `INSYNC_ALT_UI_READY_FILE=<path>`) that opens `ipcclient.Client` (`NoAutostart: true`), subscribes, waits until it sees `large.bin` in `ActiveTransfers` AND `pending_conflicts >= 1`, writes a ready marker JSON (`daemon_pid`, `conflict_id`, `activity_count`), and blocks.
    - Hard-kills the child UI helper process via `Process.Kill()` mid-transfer and waits for exit.
    - Releases the stalled WebDAV GET so `syncd` finishes downloading `large.bin` continuously without interruption.
    - Starts a fresh `ipcclient.Client` #2 (`NoAutostart: true`), verifies:
      1. `daemon_pid` is unchanged (`syncd` never restarted).
      2. `large.bin` exists locally byte-exact with zero `.insync-alt.tmp.*` leftovers.
      3. Reconnected `Client` #2 hydrated full status, account, mapping, the exact pending `conflict_id`, and activity history (no loss).
      4. Zero occurrences of `M4_SENTINEL_PASS_8842_SECRET` in IPC snapshot JSON, `state.db`, `credentials.enc`, or `syncd.log`.
    - Note: `TestMain` also compiles `./cmd/syncui` into `syncuiBin`, proving the real desktop binary builds cleanly in the contract suite (without requiring a headless Linux X11/Wayland server during `go test`).

- [ ] **Step 2: Run tests to verify failure**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly ./cmd/syncui/...
go test -mod=readonly -run 'TestArchBoundary_UIPackagesIsolated|TestSubprocess_AutostartSyncd|TestSubprocess_UIKillAndReconnectRecovery' ./tests/contract/...
```
Expected: FAIL (`cmd/syncui` and tests missing).

- [ ] **Step 3: Implement `cmd/syncui/cli.go`, `cmd/syncui/main.go`, and update `tests/contract/recovery_test.go`**

`cmd/syncui/cli.go` parses flags using `flag.NewFlagSet("syncui", flag.ContinueOnError)`:
- `--endpoint` (string)
- `--syncd-bin` (string)
- `--no-autostart` (bool)
- `--version` (bool)
`cmd/syncui/main.go` creates `signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)`, builds `ipcclient.New(ipcclient.Options{Endpoint, SyncdBin, NoAutostart})`, calls `client.Start(ctx)`, defers `client.Close()`, and calls `view.Run(ctx, view.Options{Version: Version, Client: client})`. On context cancel, `view.Run` exits cleanly without calling `daemon.shutdown`.

- [ ] **Step 4: Run full M4 5-command verification gate**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'; go build -mod=readonly ./...
$env:GOOS='linux'; $env:GOARCH='amd64'; $env:CGO_ENABLED='0'; go build -mod=readonly ./...
Remove-Item Env:GOOS,Env:GOARCH -ErrorAction SilentlyContinue
$env:CGO_ENABLED='0'; go vet -mod=readonly ./...
$env:CGO_ENABLED='0'; go test -mod=readonly ./...
$env:CGO_ENABLED='1'; go test -mod=readonly -race ./...
```
Expected: All 5 commands exit 0 with zero failures.

- [ ] **Step 5: Commit**

```powershell
git add cmd/syncui tests/contract/recovery_test.go tests/contract/ui_recovery_test.go
git commit -m "feat(ui): add syncui entrypoint and M4 boundary, autostart, and kill-recovery tests"
```

---

## Self-Review Checklist

- **Spec coverage**:
  - §3 (`CGO_ENABLED=0`, locked `github.com/egoist/mygo@v1.0.0-beta.15`, clean-room boundary): Tasks 2 & 4.
  - §4.2 (all `mygo` imports locked inside `internal/ui/view/`): Task 2 + mechanically enforced in Task 4 (`TestArchBoundary_UIPackagesIsolated`).
  - §6.7.1 (auto-start detached `syncd`, close hides to tray, kill/exit UI keeps `syncd` running, reconnect restores state/progress/conflicts/activities): Tasks 1, 2, & 4.
  - §6.7.2 (Tray + Flyout, Accounts + OAuth2 loopback/manual/BYOCID + WebDAV, Multi-directory mappings with native dir picker + `remote.list_tree` + `two_way`/`backup` + `backup_delete_remote` + conflict policy, Selective Sync tree + Ignore rules editor, Conflict Center single/batch + `backup` `keep_remote` guard + policy switch + Activity log): Tasks 2 & 3.
  - §7 M4 Exit Criteria (Windows + Linux `CGO_ENABLED=0` build, kill/restart UI reconnect recovery): Task 4.
- **Step scan**: Every file path, exact type/function signature, flag name, build command, and test assertion is unambiguous; zero TBD/placeholder steps.
- **Type consistency**: `ipcclient.Options`, `ipcclient.Client`, `ipcclient.Snapshot`, `view.Options`, `view.Tab*`, `view.StateIconPNG`, `view.Run`, and `pkg/ipc` DTOs match verbatim across Tasks 1–4.
- **Review Focus**: All 5 high-risk failure modes are captured above and pinned to owning tasks (Task 1 #1/#5, Task 2 #2, Task 3 #3/#4, Task 4 #5).
- **Proportion**: Compact architectural blueprint + exact contracts/tests, no code transcripts.
