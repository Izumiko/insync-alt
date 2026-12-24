# M3 Headless Daemon, Local IPC, Management CLI & Recovery Suite Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver M3: cross-platform JSON-RPC 2.0 over NDJSON protocol and secure Named Pipe / Unix Domain Socket transport (`pkg/ipc`), dynamic scheduling and full IPC RPC + event streaming server (`internal/rpc` with minimal `internal/state` & `internal/engine` dynamic mapping lifecycle extensions), headless daemon (`cmd/syncd`) with OS background hosting templates (`deploy/`), full management CLI (`cmd/syncctl`), and headless contract + fault/hard-kill crash recovery test suite (`tests/contract`).

**Architecture:** `pkg/ipc` defines the shared JSON-RPC 2.0 + `\n`-delimited NDJSON wire types, bounded 16 MiB `bufio.Reader` + write-serialized codec, bidirectional async client, and platform-secure listeners (`\\.\pipe\insync-alt-syncd-<user-sid>` with protected user-SID-only DACL via `github.com/Microsoft/go-winio` on Windows; `$XDG_RUNTIME_DIR/insync-alt/syncd.sock` / `/tmp/insync-alt-<uid>/syncd.sock` with `0700` dir and `0600` socket on Linux). `internal/engine.Coordinator` gains live `AddMapping`, `RemoveMapping`, `ReloadMapping`, `ReloadAllMappings`, `NotifyMappingChanged`, `States`, `ProgressBus`, and opt-in `TolerateStartupErrors` + `StateOffline` classification so `internal/rpc` can mutate accounts, mappings, selective rules, and ignore rules at runtime without restarting `syncd`. `cmd/syncd` acquires an OS instance lock (`<dataDir>/syncd.lock`), opens `state.Store` + `credentials.Vault` + `rcloneadapter.Manager`/`OAuthService` + `engine.Coordinator` + `rpc.Server`, logs structured redacted JSON, and handles `SIGINT`/`SIGTERM` and `daemon.shutdown`; `cmd/syncctl` wraps every IPC method in a `--json`-capable CLI; `tests/contract` verifies all 29 RPC methods, 5 event streams, network outage recovery, and real subprocess `Process.Kill()` recovery with zero secret leaks.

**Tech Stack:** Go `1.27.5` (`windows/amd64` + `linux/amd64`, `CGO_ENABLED=0`), `github.com/Microsoft/go-winio v0.6.4`, `golang.org/x/sys`, `log/slog`, stdlib `net`, `bufio`, `encoding/json`, `os/signal`, `os/exec`, `net/http/httptest`.

**Spec:** [2026-12-23-insync-alt-design.md](../specs/2026-12-23-insync-alt-design.md) (§5 Repository Layout, §6.2/6.5 Directories & Credential Isolation, §6.6 Local IPC Contract, §6.7.1 Process Lifecycle, §7 M3 Exit Criteria).

## Global Constraints

- Module path is `insync-alt`; Go toolchain `1.27.5`.
- Never move, read as Go vendor, or modify root `vendor/` (holds reference installers). Always pass `-mod=readonly` to `go build`, `go vet`, `go test`, and `go list`.
- Use `GOPROXY=https://goproxy.cn,direct` when running `go get` or `go mod tidy`.
- On this Windows host, `go.exe` and `.git/index.lock` fail inside the terminal sandbox; run `go` and `git add`/`git commit` with `BypassSandbox: true`.
- Full M3 verification gate (all 5 commands MUST pass):
  1. `$env:CGO_ENABLED='0'; go build -mod=readonly ./...`
  2. `$env:GOOS='linux'; $env:GOARCH='amd64'; $env:CGO_ENABLED='0'; go build -mod=readonly ./...`
  3. `$env:CGO_ENABLED='0'; go vet -mod=readonly ./...`
  4. `$env:CGO_ENABLED='0'; go test -mod=readonly ./...`
  5. `$env:CGO_ENABLED='1'; go test -mod=readonly -race ./...`
- Never read or write `~/.config/rclone/rclone.conf`.
- Never leak plaintext OAuth tokens, client secrets, WebDAV passwords, or bearer tokens into SQLite (`state.db`), logs, or IPC responses/errors.
- Never embed or reference proprietary code or binaries from `vendor/`.
- Keep all existing M1/M2 behavior and tests passing without weakening assertions.

## Review Focus

1. **Windows Named Pipe ACL & Single-Instance Protection**: `winio.ListenPipe` allows multiple pipe instances unless guarded; `Listen` MUST build a protected SDDL `"D:P(A;;GA;;;<current-user-sid>)"` (no `Everyone`/`Users` ACEs) AND probe with a short-timeout `winio.DialPipe` to return `ErrEndpointInUse` when an active daemon owns the pipe, paired with `<dataDir>/syncd.lock` (`LockFileEx`) in `cmd/syncd`. (Pinned in Tasks 1 & 4.)
2. **Linux Stale Socket Cleanup Without Clobbering Active Daemon Or Regular Files**: `Listen` on Linux MUST create/chmod the parent dir `0700`, check existing path via `os.Lstat` (refusing to unlink non-socket files), dial existing sockets (returning `ErrEndpointInUse` if alive, unlinking only on stale dial failure), and `chmod 0600` the bound socket. (Pinned in Task 1.)
3. **Full-Duplex NDJSON Interleaving & Large Frames**: A single IPC connection carries both RPC responses and `daemon.subscribe` notifications concurrently; writes MUST be mutex-serialized per connection with newline rejection, and reads MUST use `bufio.Reader` up to `16 MiB` (`MaxFrameSize`) rather than `bufio.Scanner`'s 64 KiB cap so large `remote.list_tree`/`activity.list` payloads succeed. (Pinned in Task 1.)
4. **OAuth Dual-Completion Race, Server Context Lifetime & Reauth Reload**: `StartOAuth` MUST derive from the server's lifetime context (not a short RPC call timeout) so the loopback listener stays alive after `account.start_oauth` returns; both loopback completion and `account.complete_oauth` MUST synchronize via `sync.Once` finalization so SQLite account upsert + `InvalidateAccount` + mapping reload run once; `Server.Close()` MUST cancel active OAuth sessions to release bound ports. (Pinned in Task 3.)
5. **Dynamic Mapping Removal vs `BatchWriter` Flush & Offline Startup Resilience**: `mapping.delete` and `account.remove` MUST call `Coordinator.RemoveMapping` (stopping the actor/watcher and flushing `BatchWriter`) BEFORE deleting SQLite rows so no stale writes race with cascaded deletes; `syncd` MUST start cleanly even when remotes are offline (`TolerateStartupErrors: true`) and recover automatically or via `sync.retry_all`. (Pinned in Tasks 2, 3, & 6.)

---

### Task 1: Shared IPC Protocol, NDJSON Codec, Secure Transport & Client (`pkg/ipc`)

**Files:**
- Modify: `go.mod`, `go.sum`
- Create: `pkg/ipc/protocol.go`
- Create: `pkg/ipc/codec.go`
- Create: `pkg/ipc/transport.go`
- Create: `pkg/ipc/transport_windows.go`
- Create: `pkg/ipc/transport_linux.go`
- Create: `pkg/ipc/client.go`
- Create: `pkg/ipc/ipc_test.go`
- Create: `pkg/ipc/transport_windows_test.go`
- Create: `pkg/ipc/transport_linux_test.go`

**Interfaces:**
- Consumes: `github.com/Microsoft/go-winio v0.6.4`, `golang.org/x/sys/windows` (Windows SID + ACL inspection), stdlib `net`, `bufio`, `encoding/json`, `context`.
- Produces in package `ipc`:
  - `JSONRPCVersion = "2.0"`, `MaxFrameSize = 16 * 1024 * 1024`.
  - JSON-RPC 2.0 standard codes: `CodeParseError = -32700`, `CodeInvalidRequest = -32600`, `CodeMethodNotFound = -32601`, `CodeInvalidParams = -32602`, `CodeInternalError = -32603`.
  - Application codes: `CodeNotFound = -32001`, `CodePathOverlap = -32002`, `CodeConflict = -32003`, `CodeAuthRequired = -32004`, `CodePermissionDenied = -32005`, `CodeRateLimited = -32006`, `CodeTransient = -32007`, `CodePaused = -32008`, `CodeInvalidState = -32009`.
  - Method constants (29): `MethodDaemonPing`, `MethodDaemonStatus`, `MethodDaemonSubscribe`, `MethodDaemonShutdown`, `MethodAccountList`, `MethodAccountStartOAuth`, `MethodAccountCompleteOAuth`, `MethodAccountAddWebDAV`, `MethodAccountRemove`, `MethodAccountReauth`, `MethodMappingList`, `MethodMappingCreate`, `MethodMappingUpdate`, `MethodMappingDelete`, `MethodMappingPause`, `MethodMappingResume`, `MethodRemoteListTree`, `MethodSelectiveSyncGet`, `MethodSelectiveSyncSet`, `MethodIgnoreGet`, `MethodIgnoreSet`, `MethodConflictList`, `MethodConflictResolve`, `MethodConflictSetPolicy`, `MethodActivityList`, `MethodSyncTriggerScan`, `MethodSyncPauseAll`, `MethodSyncResumeAll`, `MethodSyncRetryAll`.
  - Event constants (5): `EventStateChanged = "event.state_changed"`, `EventTransferProgress = "event.transfer_progress"`, `EventConflictDetected = "event.conflict_detected"`, `EventConflictResolved = "event.conflict_resolved"`, `EventActivityAdded = "event.activity_added"`.
  - Wire envelopes: `Request`, `Response`, `Notification`, `RPCError` (`Error() string`).
  - DTOs for every method and event (`PingResult`, `DaemonStatusResult`, `SubscribeParams`/`SubscribeResult`, `ShutdownResult`, `AccountInfo` [never contains `CredentialKey` or secrets], `AccountListResult`, `StartOAuthParams`/`StartOAuthResult`, `CompleteOAuthParams`/`CompleteOAuthResult`, `AddWebDAVParams`/`AddWebDAVResult`, `AccountRemoveParams`, `AccountReauthParams`/`AccountReauthResult`, `MappingInfo`, `MappingListResult`, `MappingCreateParams`, `MappingUpdateParams`, `MappingIDParams`, `RemoteListTreeParams`/`RemoteTreeEntry`/`RemoteListTreeResult`, `SelectiveRuleDTO`, `SelectiveSyncGetParams`/`SelectiveSyncGetResult`/`SelectiveSyncSetParams`, `IgnoreGetParams`/`IgnoreGetResult`/`IgnoreSetParams`, `ConflictInfo`/`ConflictListParams`/`ConflictListResult`/`ConflictResolveParams`/`ConflictSetPolicyParams`, `ActivityInfo`/`ActivityListParams`/`ActivityListResult`, `SyncTriggerScanParams`, `TransferProgressItem`, and event payloads `StateChangedEvent`, `TransferProgressEvent`, `ConflictEvent`, `ActivityAddedEvent`).
  - `Codec`: `NewCodec(rwc io.ReadWriteCloser) *Codec`, `(*Codec).WriteJSON(v any) error`, `(*Codec).ReadRawFrame() ([]byte, error)`, `(*Codec).Close() error`.
  - Transport: `ErrEndpointInUse`, `DefaultEndpoint() (string, error)`, `Listen(endpoint string) (net.Listener, error)`, `Dial(ctx context.Context, endpoint string) (net.Conn, error)`.
  - Client: `DialClient(ctx context.Context, endpoint string) (*Client, error)`, `NewClient(conn net.Conn) *Client`, `(*Client).Call(ctx context.Context, method string, params any, resultOut any) error`, `(*Client).Events() <-chan Notification`, `(*Client).Close() error`.

- [ ] **Step 1: Add `github.com/Microsoft/go-winio@v0.6.4`**

Run (with `BypassSandbox: true`):
```powershell
$env:GOPROXY='https://goproxy.cn,direct'
go get github.com/Microsoft/go-winio@v0.6.4
```
Expected: `go.mod` and `go.sum` updated cleanly; `vendor/` untouched.

- [ ] **Step 2: Write failing tests in `pkg/ipc/ipc_test.go`, `pkg/ipc/transport_windows_test.go`, and `pkg/ipc/transport_linux_test.go`**

Include tests:
- `pkg/ipc/ipc_test.go`:
  - `TestCodec_LargeFrameAndNewlineRejection`: round-trips a `> 256 KiB` JSON payload over `net.Pipe()`, rejects frames exceeding `MaxFrameSize`, and validates compact single-line NDJSON emission.
  - `TestClient_ConcurrentCallsAndInterleavedNotifications`: verifies concurrent `Call` requests match responses by `id` out-of-order while interleaved `Notification` frames (`event.*`) arrive intact on `Events()`, and `Close`/disconnect unblocks pending `Call`s cleanly without leaked goroutines.
  - `TestClient_RPCErrorReturned`: verifies remote `RPCError` (`Code`, `Message`) decodes into `*ipc.RPCError` via `errors.As`.
- `pkg/ipc/transport_windows_test.go` (`//go:build windows`):
  - `TestWindowsDefaultEndpointFormat`: asserts `DefaultEndpoint()` starts with `\\.\pipe\insync-alt-syncd-S-1-`.
  - `TestWindowsListenACLAndSingleInstance`: calls `Listen` on a unique test pipe name, inspects its DACL via `windows.GetNamedSecurityInfo` / `windows.GetSecurityInfo` + `GetExplicitEntriesFromAcl` (verifying only the current user SID has `GENERIC_ALL`/pipe access and zero `World`/`Everyone`/`Users` SIDs are granted access), verifies `Dial` round-trip succeeds, and asserts a second `Listen` on the same active pipe returns `errors.Is(err, ErrEndpointInUse)`.
- `pkg/ipc/transport_linux_test.go` (`//go:build linux`):
  - `TestLinuxDefaultEndpointEnvAndFallback`: checks `XDG_RUNTIME_DIR` -> `<dir>/insync-alt/syncd.sock` and empty env -> `/tmp/insync-alt-<uid>/syncd.sock`.
  - `TestLinuxListenPermissionsAndStaleSocket`: checks `0700` dir and `0600` socket perms, stale socket removal when inactive, `ErrEndpointInUse` when active, and refusal to unlink a regular file at the endpoint path.

- [ ] **Step 3: Run tests to verify failure**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly ./pkg/ipc/...
```
Expected: FAIL (package/types undefined).

- [ ] **Step 4: Implement `protocol.go`, `codec.go`, `transport.go`, `transport_windows.go`, `transport_linux.go`, and `client.go`**

- `protocol.go`: define all 29 method names, 5 event names, error codes, JSON-RPC 2.0 envelopes (`Request`, `Response`, `Notification`, `RPCError`), and all DTO structs (strictly excluding `CredentialKey` and any secret material from `AccountInfo`).
- `codec.go`: wrap `bufio.NewReaderSize(rwc, 64*1024)` for `ReadRawFrame()` (reading until `'\n'` up to `MaxFrameSize` and handling final EOF frame) and `sync.Mutex`-guarded `WriteJSON(v)` (compact `json.Marshal`, verify no raw `\n`/`\r`, append `'\n'`).
- `transport.go` + OS files:
  - `transport_windows.go`: resolve current user SID via `windows.GetCurrentProcessToken().GetTokenUser()`; probe `winio.DialPipe` (`150ms` timeout) to return `ErrEndpointInUse` if active/busy (`ERROR_PIPE_BUSY`); listen with SDDL `"D:P(A;;GA;;;" + sid + ")"` (`InputBufferSize: 65536`, `OutputBufferSize: 65536`).
  - `transport_linux.go`: `MkdirAll(dir, 0o700)` + `Chmod(dir, 0o700)`; `Lstat` existing path (fail if not `fs.ModeSocket`, probe dial `150ms` -> `ErrEndpointInUse` if connected, else `Remove`); `net.Listen("unix", endpoint)` + `Chmod(endpoint, 0o600)`; wrap `Listener.Close()` to remove socket file.
- `client.go`: `Client` reads frames in a single reader loop, routes responses by canonical JSON `id` string to per-call wait channels, routes notifications (`len(id) == 0 && method != ""`) non-blockingly (or closing drop policy: buffer 256 events, close `events` on EOF), and wakes all pending callers with connection error on disconnect.

- [ ] **Step 5: Run tests and Linux cross-test compile to verify pass**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly -v ./pkg/ipc/...
$env:GOOS='linux'; $env:GOARCH='amd64'; $env:CGO_ENABLED='0'
go test -mod=readonly -c -o NUL ./pkg/ipc/...
Remove-Item Env:GOOS, Env:GOARCH
```
Expected: All Windows `pkg/ipc` tests pass and Linux test binary compiles cleanly with zero errors.

- [ ] **Step 6: Commit**

```powershell
git add go.mod go.sum pkg/ipc
git commit -m "feat(m3): add shared IPC JSON-RPC 2.0 NDJSON protocol, secure transport, and client"
```

---

### Task 2: Minimal `state` Account Accessors & `engine.Coordinator` Dynamic Lifecycle (`internal/state`, `internal/engine`)

**Files:**
- Modify: `internal/state/store.go`, `internal/state/store_test.go`
- Modify: `internal/engine/progress.go`, `internal/engine/coordinator.go`
- Create: `internal/engine/dynamic_test.go`

**Interfaces:**
- Consumes: existing `internal/state.Store`, `internal/engine.Coordinator`, `internal/engine.ProgressBus`, `internal/watcher.Watcher`.
- Produces:
  - In `internal/state.Store`:
    - `(*Store).GetAccount(ctx context.Context, id string) (Account, error)`
    - `(*Store).UpdateAccount(ctx context.Context, a Account) (Account, error)`
  - In `internal/engine`:
    - `StateOffline = "offline"`
    - `Options.TolerateStartupErrors bool`
    - `(*Coordinator).AddMapping(ctx context.Context, mappingID string) error`
    - `(*Coordinator).RemoveMapping(ctx context.Context, mappingID string) error`
    - `(*Coordinator).ReloadMapping(ctx context.Context, mappingID string) error`
    - `(*Coordinator).ReloadAllMappings(ctx context.Context) error`
    - `(*Coordinator).NotifyMappingChanged(mappingID string)`
    - `(*Coordinator).States() map[string]string`
    - `(*Coordinator).ProgressBus() *ProgressBus`

- [ ] **Step 1: Write failing tests in `internal/state/store_test.go` and `internal/engine/dynamic_test.go`**

Include tests:
- `internal/state/store_test.go`:
  - `TestStore_GetAndUpdateAccount`: creates an account, verifies `GetAccount` returns it and missing ID returns `ErrNotFound`; updates `DisplayName`, `CredentialKey`, and `Status`, verifies `Provider` and `CreatedAt` remain unchanged and `UpdatedAt` advances; verifies `UpdateAccount` on missing ID returns `ErrNotFound`.
- `internal/engine/dynamic_test.go`:
  - `TestCoordinator_DynamicAddReloadRemoveMapping`: starts `Coordinator` with zero mappings; creates account + mapping in `Store` and calls `AddMapping` -> verifies local file syncs to `mockdrive` and state reaches `StateIdle`; updates ignore rules (`*.tmpignore`) and calls `ReloadMapping` -> verifies newly ignored files do not upload; calls `RemoveMapping` -> verifies watcher stops and `Store.DeleteMapping` succeeds cleanly without race or lingering writes.
  - `TestCoordinator_TolerateStartupErrorsAndOfflineRecovery`: starts `Coordinator` with `TolerateStartupErrors: true` while `StoreFactory` returns a `*net.OpError{Op: "dial", Err: errors.New("connection refused")}` -> verifies `Start` returns `nil`, mapping enters `StateOffline`, switching `StoreFactory` to succeed + calling `RetryAll` transitions mapping to `StateIdle` and syncs pending files; also tests `failPass` mapping `*net.OpError{Op: "dial"}` -> `StateOffline` vs `backend.ErrTransient` -> `StateDegraded`.

- [ ] **Step 2: Run tests to verify failure**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly ./internal/state/... ./internal/engine/...
```
Expected: FAIL (missing `GetAccount`/`UpdateAccount` and `Coordinator` dynamic methods).

- [ ] **Step 3: Implement `state` account accessors & `engine` dynamic lifecycle**

- `internal/state/store.go`: add `GetAccount` and `UpdateAccount` following `GetMapping`/`UpdateMapping` conventions (preserving `provider` and `created_at_ns`, validating non-empty `ID` and `CredentialKey`).
- `internal/engine/progress.go`: add `StateOffline = "offline"`.
- `internal/engine/coordinator.go`:
  - Add `TolerateStartupErrors bool` to `Options` and `runCtx context.Context` to `Coordinator`.
  - Give each `mappingActor` its own `actorCtx`, `actorCancel context.CancelFunc`, `wg sync.WaitGroup`, and `remoteMu sync.Mutex` (protecting `remote`). Add `actor.stop()` (cancels `actorCancel` & active pass, closes `watch`, waits `actor.wg`).
  - Extract `buildActor(runCtx, acct, m)` and `startActor(actor, paused)`:
    - If `c.storeFactory` fails and `TolerateStartupErrors` is true, construct actor with `remote: nil`, classify initial state via `classifyErrorState(err)` (`StateOffline` for dial/DNS `*net.OpError`/`*net.DNSError`, else `StateDegraded`), record `mapping_sync_state.last_error`, and keep `ensureRemote(ctx)` lazy initialization inside `runSinglePass`/`pumpEvents`.
  - Update `failPass` to use `classifyErrorState(err)` so dial/DNS errors transition to `StateOffline` while all other errors keep `StateDegraded`.
  - Implement `AddMapping`, `RemoveMapping` (idempotent when absent; stops actor, clears transfers on `bus`, flushes `batchWriter`), `ReloadMapping`, `ReloadAllMappings`, `NotifyMappingChanged`, `States`, and `ProgressBus`.
  - Ensure `Stop(ctx)` cancels `c.cancel`, stops all remaining actors cleanly, waits, and closes `batchWriter`.

- [ ] **Step 4: Run tests (including `-race`) to verify pass**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly -v ./internal/state/... ./internal/engine/...
$env:CGO_ENABLED='1'
go test -mod=readonly -race ./internal/state/... ./internal/engine/...
```
Expected: All existing M1 tests plus new M3 tests PASS with zero data races.

- [ ] **Step 5: Commit**

```powershell
git add internal/state/store.go internal/state/store_test.go internal/engine/progress.go internal/engine/coordinator.go internal/engine/dynamic_test.go
git commit -m "feat(m3): add state account accessors and dynamic Coordinator mapping lifecycle"
```

---

### Task 3: Daemon IPC Server, All 29 RPC Methods & Event Pub/Sub (`internal/rpc`)

**Files:**
- Create: `internal/rpc/server.go`
- Create: `internal/rpc/errors.go`
- Create: `internal/rpc/handlers_daemon.go`
- Create: `internal/rpc/handlers_account.go`
- Create: `internal/rpc/handlers_mapping.go`
- Create: `internal/rpc/handlers_sync.go`
- Create: `internal/rpc/rpc_test.go`

**Interfaces:**
- Consumes: `pkg/ipc`, `internal/state`, `internal/backend`, `internal/backend/credentials`, `internal/backend/rcloneadapter`, `internal/engine`.
- Produces in package `rpc`:
  - `Options` struct: `Store *state.Store`, `Vault credentials.CredentialStore`, `StoreFactory engine.StoreFactory`, `InvalidateAccount func(accountID string)`, `OAuth *rcloneadapter.OAuthService`, `Coordinator *engine.Coordinator`, `ProgressBus *engine.ProgressBus`, `Version string`, `Logger *slog.Logger`, `OnShutdown func()`.
  - `NewServer(opts Options) (*Server, error)`
  - `(*Server).Serve(ctx context.Context, ln net.Listener) error`
  - `(*Server).ServeConn(ctx context.Context, conn net.Conn)`
  - `(*Server).Close() error`

- [ ] **Step 1: Write failing tests in `internal/rpc/rpc_test.go`**

Wire a test harness using real `state.Store`, `credentials.Vault`, `mockdrive` or `rcloneadapter.Manager` (plus an `httptest` OAuth2 token server and WebDAV server) and `ipc.Listen`/`ipc.DialClient`:
- `TestRPC_DaemonPingStatusSubscribeAndShutdown`: checks `daemon.ping`, aggregate `daemon.status`, `daemon.subscribe` streaming of `event.state_changed`, `event.transfer_progress`, `event.conflict_detected`, `event.conflict_resolved`, and `event.activity_added`, and `daemon.shutdown` returning `{"shutting_down": true}` before invoking `OnShutdown`.
- `TestRPC_AccountsOAuthWebDAVAndReauth`: tests `account.add_webdav`, `account.list` (verifies zero secrets/CredentialKey in response), `account.reauth` (WebDAV password update + cache invalidation), `account.start_oauth` + `account.complete_oauth` (using `httptest` OAuth2 server in both manual and loopback modes, asserting `sync.Once` handles loopback completion cleanly without double-create), and `account.remove` (stops dependent mappings cleanly and deletes vault entry).
- `TestRPC_MappingsSelectiveIgnoreAndRemoteTree`: tests `mapping.create`, overlap rejection (`CodePathOverlap`), `mapping.list`, `mapping.update` (live reload), `mapping.pause`, `mapping.resume`, `mapping.delete`, `remote.list_tree`, `selective_sync.get`/`set`, and `ignore.get`/`set` (global & mapping scope hot-reload).
- `TestRPC_ConflictsActivityAndSyncControls`: tests `conflict.list`, `conflict.resolve` (including backup `keep_remote` returning `CodeConflict`), `conflict.set_policy` (rejecting `"inherit"` for global scope), `activity.list`, `sync.trigger_scan`, `sync.pause_all`, `sync.resume_all`, `sync.retry_all`.
- `TestRPC_ErrorCodesAndSecretRedaction`: tests `-32700`, `-32600`, `-32601`, `-32602`, `-32001`, `-32002`, `-32003`, and confirms secret fields (`WebDAVPass`, `ClientSecret`, `TokenJSON`) never appear in `slog` logs or RPC error messages.

- [ ] **Step 2: Run tests to verify failure**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly ./internal/rpc/...
```
Expected: FAIL (`internal/rpc` undefined).

- [ ] **Step 3: Implement `server.go`, `errors.go`, `handlers_daemon.go`, `handlers_account.go`, `handlers_mapping.go`, and `handlers_sync.go`**

- `server.go`:
  - Maintain server lifetime `ctx`/`cancel`, active OAuth session map (`sync.Mutex`), active connections waitgroup, and `startedAt`.
  - `Serve` accepts connections until `ctx` or `Close()` cancels; `ServeConn` wraps each connection in `*ipc.Codec` with an optional subscription forwarder (`daemon.subscribe`), validates JSON-RPC 2.0 request envelopes, dispatches to method handler, logs method name/latency/code (NEVER logging params for `account.*`), and cleans up subscriptions on EOF/close.
  - `Close()` cancels server lifetime context (aborting pending OAuth sessions & subscriptions), waits for active `ServeConn` goroutines.
- `errors.go`: map domain/state/backend/engine errors to `ipc` error codes (`CodeNotFound`, `CodePathOverlap`, `CodeConflict`, `CodeAuthRequired`, `CodePermissionDenied`, `CodeRateLimited`, `CodeTransient`, `CodePaused`, `CodeInvalidParams`, `CodeInternalError`) and redact accidental credential substrings in error strings.
- `handlers_account.go`:
  - Start OAuth sessions with `s.ctx` (server lifetime context, NOT per-request timeout!) so the loopback HTTP server remains alive after `account.start_oauth` returns.
  - Use a `sync.Once`-guarded `finalizeOAuthSession` invoked by BOTH the background watcher goroutine reading `sess.ResultCh` (for loopback callback completion) AND `account.complete_oauth` (for manual code/URL paste), ensuring atomic SQLite account creation (new account) or update (`reauth` existing account), `InvalidateAccount`, and `ReloadMapping` on affected mappings.
  - If an OAuth account is created only after authorization completes, write credentials under a new `credKey = "acct-" + accountID` so cancelled OAuth sessions leave zero orphan entries in SQLite or `credentials.Vault`.
- `handlers_mapping.go` & `handlers_sync.go`: implement all remaining RPC methods with strict input validation (`local_root` exists and is a directory on `mapping.create`/`mapping.update`; rollback SQLite insert if `coord.AddMapping` fails; `RemoveMapping` BEFORE `DeleteMapping`/`DeleteAccount`).

- [ ] **Step 4: Run tests (including `-race`) to verify pass**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly -v ./internal/rpc/...
$env:CGO_ENABLED='1'
go test -mod=readonly -race ./internal/rpc/...
```
Expected: PASS, pristine output, zero races.

- [ ] **Step 5: Commit**

```powershell
git add internal/rpc
git commit -m "feat(m3): implement daemon IPC RPC server for all 29 methods and live event streaming"
```

---

### Task 4: Headless Daemon (`cmd/syncd`) & Background Hosting Templates (`deploy/`)

**Files:**
- Create: `cmd/syncd/main.go`
- Create: `cmd/syncd/paths.go`
- Create: `cmd/syncd/lock_windows.go`
- Create: `cmd/syncd/lock_unix.go`
- Create: `cmd/syncd/daemon.go`
- Create: `cmd/syncd/daemon_test.go`
- Create: `deploy/linux/insync-alt-syncd.service`
- Create: `deploy/windows/install-task.ps1`
- Create: `deploy/windows/uninstall-task.ps1`
- Create: `deploy/README.md`

**Interfaces:**
- Consumes: `pkg/ipc`, `internal/state`, `internal/backend/credentials`, `internal/backend/rcloneadapter`, `internal/engine`, `internal/rpc`.
- Produces:
  - `cmd/syncd` binary (`--data-dir`, `--config-dir`, `--endpoint`, `--log-level`, `--log-file`, `--reconcile-interval`, `--debounce`, `--version`).
  - `DefaultDirs(goos string, lookupEnv func(string) (string, bool), homeDir string) (dataDir, configDir string, err error)`.
  - `AcquireInstanceLock(lockPath string) (*InstanceLock, error)` + `(*InstanceLock).Release() error`.
  - `Run(ctx context.Context, cfg Config) error`.
  - `deploy/linux/insync-alt-syncd.service`, `deploy/windows/install-task.ps1`, `deploy/windows/uninstall-task.ps1`, `deploy/README.md`.

- [ ] **Step 1: Write failing tests in `cmd/syncd/daemon_test.go`**

Include tests:
- `TestDefaultDirs_WindowsAndLinux`: tests `%LocalAppData%` / `%AppData%` and `$XDG_DATA_HOME` / `$XDG_CONFIG_HOME` along with home-dir fallbacks.
- `TestAcquireInstanceLock`: acquires `<temp>/syncd.lock`, confirms a second `AcquireInstanceLock` fails while held, releases first lock, and confirms re-acquire succeeds.
- `TestDaemonRun_PingAndGracefulShutdown`: runs `Run(ctx, cfg)` in a goroutine with custom temp `--data-dir`, `--config-dir`, `--endpoint`, `--log-file`; connects via `ipc.DialClient`, calls `daemon.ping` and `daemon.status`, calls `daemon.shutdown`, asserts `Run` exits with `nil`, and checks `syncd.lock` is released.
- `TestDaemonRun_CorruptDBRecoveryLogsNotice`: writes corrupt bytes to `<dataDir>/state.db`, calls `Run`, waits for `daemon.ping`, asserts `state.db.corrupt.*` backup exists, `activity.list` contains the corruption recovery notice, and clean `daemon.shutdown` succeeds.

- [ ] **Step 2: Run tests to verify failure**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly ./cmd/syncd/...
```
Expected: FAIL (`cmd/syncd` undefined).

- [ ] **Step 3: Implement `paths.go`, `lock_windows.go`, `lock_unix.go`, `daemon.go`, `main.go`, and `deploy/` templates**

- `paths.go`: OS-specific path resolution (`filepath.Join` / `strings.TrimRight` clean handling so cross-OS tests pass accurately).
- `lock_windows.go` (`windows.LockFileEx` with `LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY`) and `lock_unix.go` (`//go:build !windows`, `syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)`).
- `daemon.go`: wires `state.Open`, `credentials.OpenVault(filepath.Join(dataDir, "credentials.enc"), credentials.DefaultMasterKeyProvider(dataDir))`, `rcloneadapter.NewManager`, `rcloneadapter.NewOAuthService`, `engine.NewProgressBus`, `engine.NewCoordinator` (`TolerateStartupErrors: true`), `rpc.NewServer`, `ipc.Listen`, and graceful shutdown sequence (closing listener -> draining RPC server -> stopping coordinator with bounded timeout -> closing state store -> releasing lock).
- `main.go`: flag parsing + `signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)`.
- `deploy/`: systemd user unit (`systemd --user`, `Restart=on-failure`, `KillSignal=SIGTERM`, `TimeoutStopSec=15`, documented optional `LoadCredential`), Windows Task Scheduler install/uninstall PowerShell scripts (`Register-ScheduledTask` / `Unregister-ScheduledTask` at user logon), and concise `deploy/README.md`.

- [ ] **Step 4: Run tests and Linux cross-build to verify pass**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly -v ./cmd/syncd/...
$env:GOOS='linux'; $env:GOARCH='amd64'; $env:CGO_ENABLED='0'
go build -mod=readonly ./cmd/syncd/...
Remove-Item Env:GOOS, Env:GOARCH
```
Expected: PASS and Linux cross-build exits `0`.

- [ ] **Step 5: Commit**

```powershell
git add cmd/syncd deploy
git commit -m "feat(m3): add headless syncd daemon and Windows/Linux background hosting templates"
```

---

### Task 5: Management CLI (`cmd/syncctl`)

**Files:**
- Create: `cmd/syncctl/main.go`
- Create: `cmd/syncctl/cli.go`
- Create: `cmd/syncctl/cli_test.go`

**Interfaces:**
- Consumes: `pkg/ipc` (`DialClient`, method constants, DTOs).
- Produces:
  - `Run(ctx context.Context, args []string, stdout, stderr io.Writer) int`
  - `cmd/syncctl` CLI covering all 29 RPC methods with `--endpoint`, `--json`, and `--timeout` flags accepted anywhere around subcommands.

- [ ] **Step 1: Write failing tests in `cmd/syncctl/cli_test.go`**

Start an in-process `rpc.Server` + `engine.Coordinator` + `httptest` WebDAV server on a temp IPC endpoint and verify:
- `syncctl --json status` / `syncctl status --json`
- `syncctl account add-webdav ... --pass-env TEST_DAV_PASS`, `account list --json`, `account reauth ...`, `account remove`
- `syncctl mapping create ...`, `mapping list`, `mapping pause`, `mapping resume`, `mapping update`, `mapping delete`
- `syncctl remote ls --account ...`, `selective set/get`, `ignore set/get`
- `syncctl conflict list`, `conflict set-policy`, `conflict resolve`
- `syncctl activity list`, `sync scan`, `sync pause-all`, `sync resume-all`, `sync retry-all`
- `syncctl watch --events state_changed --count 1 --json`
- `syncctl shutdown` and non-zero exit code on RPC/flag error without leaking secrets in stdout/stderr.

- [ ] **Step 2: Run tests to verify failure**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly ./cmd/syncctl/...
```
Expected: FAIL (`cmd/syncctl` undefined).

- [ ] **Step 3: Implement `cmd/syncctl/cli.go` and `cmd/syncctl/main.go`**

- Parse global flags (`--endpoint`, `--json`, `--timeout`) cleanly regardless of whether they precede or follow the subcommand/sub-action (custom pre-pass or shared flag parser).
- Support `--pass-env` and `--bearer-env` on `account add-webdav`/`reauth` and `--client-secret-env` on `start-oauth`/`reauth` so secrets don't need to be passed directly as CLI arguments.
- Output structured JSON cleanly when `--json` is enabled (and NDJSON lines in `watch`), or crisp aligned human-readable tables/status in default text mode. Return exit code `0` on success, `2` on usage errors, `1` on IPC/RPC failure.

- [ ] **Step 4: Run tests to verify pass**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly -v ./cmd/syncctl/...
```
Expected: PASS, pristine output.

- [ ] **Step 5: Commit**

```powershell
git add cmd/syncctl
git commit -m "feat(m3): implement syncctl CLI covering all daemon IPC operations and --json output"
```

---

### Task 6: Headless Contract, Fault-Recovery & Hard-Kill Crash-Recovery Suite (`tests/contract`) & Final M3 Gate

**Files:**
- Create: `tests/contract/ipc_contract_test.go`
- Create: `tests/contract/recovery_test.go`
- Modify (if needed by `go mod tidy`): `go.mod`, `go.sum`

**Interfaces:**
- Consumes: `pkg/ipc`, `internal/rpc`, `internal/state`, `internal/backend/credentials`, `internal/backend/rcloneadapter`, `internal/engine`, `cmd/syncd`, `cmd/syncctl`, `tests/mockdrive`.
- Produces: Comprehensive contract & crash/network recovery verification tests in `tests/contract`.

- [ ] **Step 1: Write `tests/contract/ipc_contract_test.go` and `tests/contract/recovery_test.go`**

- `tests/contract/ipc_contract_test.go`:
  - `TestContract_AllRPCMethodsAndErrorCodes`: exercises all 29 IPC methods over real platform transport (Named Pipe / Unix Socket), verifies JSON-RPC 2.0 wire error codes (`-32700`, `-32600`, `-32601`, `-32602`, `-32001`, `-32002`, `-32003`, `-32004`), and asserts zero `~/.config/rclone/rclone.conf` reads/writes under isolated env.
  - `TestContract_SubscribeStreamAndProgressThrottle`: exercises `daemon.subscribe` across all 5 `event.*` types (`state_changed`, `transfer_progress`, `conflict_detected`, `conflict_resolved`, `activity_added`), asserting `transfer_progress` events obey ~10 Hz throttling during multi-megabyte transfers.
- `tests/contract/recovery_test.go`:
  - Builds real `syncd` and `syncctl` binaries once via `TestMain` or helper into `t.TempDir()` (`go build -mod=readonly`).
  - `TestSubprocess_NetworkOutageBackoffAndRecovery`: starts real `syncd` subprocess, adds WebDAV account + two-way mapping via `syncctl`, syncs baseline files, switches WebDAV server to persistent 503 outage -> verifies mapping enters `degraded` (and local files stay intact), restores server, triggers `syncctl sync retry-all`, verifies convergence to `idle` and byte-exact parity, then `syncctl shutdown`.
  - `TestSubprocess_HardKillCrashRecoveryAndZeroSecretLeak`: starts real `syncd` subprocess with a unique sentinel WebDAV password `M3_SENTINEL_PASS_9981_SECRET` passed via `--pass-env`, syncs baseline files, drops leftover `.insync-alt.tmp.<uuid>` staging files + simulates an interrupted download (stalled Range/GET in flight while killing), executes `cmd.Process.Kill()` on `syncd`, restarts a fresh `syncd` subprocess pointing at the same `--data-dir` and `--endpoint`, verifies stale lock/pipe/socket recovery succeeds immediately, asserts `.insync-alt.tmp.*` files are cleaned up, verifies newly added/pending files finish syncing with zero lost data, scans raw bytes of `state.db`, `state.db-wal`, `credentials.enc`, `syncd` log file, and `syncctl --json` responses (`account list`, `status`, `activity list`) asserting ZERO occurrences of `M3_SENTINEL_PASS_9981_SECRET`, and ends with `syncctl shutdown` exiting `0`.

- [ ] **Step 2: Run contract & recovery tests, tidy module metadata if needed, and run full 5-command M3 gate**

Run (with `BypassSandbox: true`):
```powershell
$env:GOPROXY='https://goproxy.cn,direct'; go mod tidy
$env:CGO_ENABLED='0'
go test -mod=readonly -v ./tests/contract/...
go build -mod=readonly ./...
go vet -mod=readonly ./...
go test -mod=readonly ./...
$env:GOOS='linux'; $env:GOARCH='amd64'; $env:CGO_ENABLED='0'
go build -mod=readonly ./...
Remove-Item Env:GOOS, Env:GOARCH
$env:CGO_ENABLED='1'
go test -mod=readonly -race ./...
git status --short
```
Expected: Every command exits `0`, `vendor/` is completely untouched, and test output is pristine.

- [ ] **Step 3: Commit**

```powershell
git add go.mod go.sum tests/contract
git commit -m "test(m3): add headless IPC contract, outage recovery, and hard-kill crash recovery suite"
```

---

## Self-Review

1. **Spec coverage**:
   - §5 Monorepo layout (`pkg/ipc`, `internal/rpc`, `cmd/syncd`, `cmd/syncctl`, `tests/contract`) -> Tasks 1–6.
   - §6.2 & §6.5 user directories (`%LocalAppData%\insync-alt` / `%AppData%\insync-alt`, `$XDG_DATA_HOME/insync-alt` / `$XDG_CONFIG_HOME/insync-alt`), zero `rclone.conf`, zero plaintext secrets -> Tasks 1, 3, 4, 6.
   - §6.6 Local IPC Contract (Named Pipe SID ACL / Unix socket `0700`/`0600`, JSON-RPC 2.0 + NDJSON, all 29 methods, all 5 `event.*` notifications, ~10 Hz progress throttling) -> Tasks 1, 3, 6.
   - §6.7.1 & §7 M3 exit criteria (`syncd` headless daemon, `syncctl` CLI, Windows/Linux hosting configs, IPC contract tests, outage backoff/recovery, hard-kill crash recovery & `.insync-alt.tmp.*` cleanup) -> Tasks 4, 5, 6.
2. **Step scan**: Every task specifies exact files, interfaces, exact codes/paths/flags/constants, TDD test names/assertions, and concrete verification commands.
3. **Type consistency**: `ipc` constants/DTOs match across `pkg/ipc`, `internal/rpc`, `cmd/syncctl`, and `tests/contract`; `state.Store` `GetAccount`/`UpdateAccount` match `internal/rpc`; `engine.Coordinator` dynamic methods (`AddMapping`/`RemoveMapping`/`ReloadMapping`/`ReloadAllMappings`/`NotifyMappingChanged`/`States`/`ProgressBus`/`TolerateStartupErrors`/`StateOffline`) match `internal/rpc` and `cmd/syncd`.
4. **Review Focus**: All 5 high-risk edge cases are explicitly pinned with tests in Tasks 1, 2, 3, 4, and 6.
5. **Proportion**: Concise decision plan with exact interfaces and assertions; zero implementation bloat.
