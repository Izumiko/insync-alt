# M2 Embedded `rclone/fs` Adapter & Credential Vault Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Deliver M2: envelope-encrypted credential storage (OS Keyring + headless Linux `AES-256-GCM` auto-unlock fallback), isolated in-memory `rclone/fs` multi-provider adapter (`drive`/`onedrive`/`dropbox`/`webdav`), OAuth2 loopback+manual flow with live refreshed-token write-back, and deterministic `httptest` WebDAV + OAuth2 + fault-injection E2E verification wired into M1 `engine.Coordinator`.

**Architecture:** `internal/backend/credentials` stores arbitrary-size account credentials (OAuth2 tokens, optional BYOCID `client_id`/`client_secret`, WebDAV passwords/tokens) encrypted with `AES-256-GCM` in `<dataDir>/credentials.enc` (`0600`), unlocking a 32-byte master key via OS Keyring (`github.com/zalando/go-keyring`, 44-byte base64 key to stay well below Windows Credential Manager's 2560-byte cap), `INSYNC_ALT_MASTER_KEY`, `systemd` `$CREDENTIALS_DIRECTORY/insync-alt-master-key`, or a `0600` local `master.key` fallback on headless Linux without D-Bus. `internal/backend/rcloneadapter` blank-imports only `drive`, `onedrive`, `dropbox`, and `webdav`, instantiates `fs.Fs` directly via `regInfo.NewFs` with an in-memory `configmap.Mapper` (never touching `~/.config/rclone/rclone.conf`), persists refreshed tokens via `Set("token", ...)` callbacks into `credentials.CredentialStore`, caches `*Store` by `(account_id, remote_drive_id)`, maps provider/HTTP/OAuth errors into `internal/backend` sentinels/`*ErrRateLimit`, bridges `fs.Features.ChangeNotify` to `WatchChanges`, and performs Range-resumed streaming downloads.

**Tech Stack:** Go `1.27.5` (`windows/amd64` + `linux/amd64`, `CGO_ENABLED=0`), `github.com/rclone/rclone v1.76.1`, `github.com/zalando/go-keyring v0.2.9`, `golang.org/x/net v0.65.0` (test `webdav` server), stdlib `crypto/aes`, `crypto/cipher`, `crypto/rand`, `net/http/httptest`.

**Spec:** [2026-12-23-insync-alt-design.md](../specs/2026-12-23-insync-alt-design.md) (§6.5 & §7 M2 exit criteria, plus `(account_id, remote_drive_id)` reservation).

## Global Constraints

- Module path is `insync-alt`; Go toolchain `1.27.5`; all `go` commands MUST pass `-mod=readonly` after `go.mod`/`go.sum` updates so root `vendor/` is never read, moved, or modified.
- Use `GOPROXY=https://goproxy.cn,direct` when downloading Go modules (`goproxy.io` resets `rclone@v1.76.1.zip`; `rclone@v1.76.1`, `go-keyring@v0.2.9`, and `golang.org/x/net@v0.65.0` are already cached in `GOMODCACHE`).
- On this Windows host, `go.exe` and `.git/index.lock` fail inside the terminal sandbox; run `go` and `git add`/`git commit` with `BypassSandbox: true`.
- Must pass `CGO_ENABLED=0 go build -mod=readonly ./...`, `GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -mod=readonly ./...`, `CGO_ENABLED=0 go vet -mod=readonly ./...`, `CGO_ENABLED=0 go test -mod=readonly ./...`, and `CGO_ENABLED=1 go test -mod=readonly -race ./...`.
- Zero proprietary code or binaries from `vendor/` may be embedded or referenced.
- Zero plaintext OAuth tokens, client secrets, or WebDAV passwords may ever be written to SQLite, `rclone.conf`, or logs.
- Never read or write `~/.config/rclone/rclone.conf`; instantiate backends strictly via `fs.Find(name)` -> `regInfo.NewFs(fsCtx, fsName, "", memCfg)`.
- Blank-import ONLY 4 `rclone` drivers: `github.com/rclone/rclone/backend/drive`, `onedrive`, `dropbox`, `webdav`.
- Google Drive (`provider == "gdrive"` -> rclone `"drive"`) MUST force `skip_gdocs = "true"` and map non-empty `mapping.RemoteDriveID` to `"team_drive"`; OneDrive maps non-empty `RemoteDriveID`/`RemoteDriveType` to `"drive_id"`/`"drive_type"`.
- Backend cache key is `(account_id, remote_drive_id)` (`""` = primary drive).
- OAuth2 loopback callback default address is `127.0.0.1:53682` (matching `rclone` public redirect URIs); support optional BYOCID (`client_id`/`client_secret`) without hardcoding project secrets or running an external OAuth proxy; fall back to manual code/callback paste (`CompleteOAuth`) when port `53682` is unavailable or `Headless` is true.
- `rcloneadapter` sets `ci.LowLevelRetries = 1` via `fs.AddConfig(ctx)` so M1 `engine.BackoffPolicy` owns retries and avoids double-retry loops.
- `backend.RemoteEntry.ContentHash` MUST be populated strictly from `hash.SHA256` (lowercased) because M1 `executor.go` compares `meta.ContentHash` against local SHA-256 hex; `Capabilities().SupportsHash` is `true` only when `rfs.Hashes().Contains(hash.SHA256)`.
- Do not modify M1 packages (`internal/pathutil`, `internal/ignore`, `internal/state`, `internal/watcher`, `internal/planner`, `internal/engine`, `tests/mockdrive`) unless a concrete bug blocks M2 integration (record any ruling before touching M1).

## Review Focus

1. **Windows Credential Manager 2560-byte cap on large OAuth2 tokens**: `go-keyring`'s Windows provider rejects values `> 2560` bytes with `ErrSetDataTooBig` (OneDrive/Google Drive JWTs routinely exceed this). Envelope encryption stores only the 44-byte base64 master key in the keyring while arbitrary-size payloads live in `credentials.enc` (pinned in Task 1 with a `> 4 KiB` payload test).
2. **Headless Linux key continuity across D-Bus transitions**: If D-Bus fails, `DefaultMasterKeyProvider` falls back to `<dataDir>/master.key` (`0600`). If `master.key` already exists on disk when the OS keyring returns `ErrNotFound`, it MUST reuse `master.key` rather than minting a new keyring key that cannot decrypt existing `credentials.enc` (pinned in Task 1).
3. **OAuth2 loopback port collision, CSRF `state` mismatch, and pasted callback URLs**: Port bind failure must return `Mode: "manual"` without error; mismatched `state` must be rejected on both the HTTP callback handler and `CompleteOAuth` URL paste; `CancelOAuth` must close the listener so the port is immediately reusable (pinned in Task 3).
4. **Non-SHA256 remote hashes corrupting download verification**: Backends exposing MD5/QuickXorHash/DropboxHash/no hash must report `SupportsHash: false` (unless `hash.SHA256` is present) and leave `ContentHash: ""` so M1 `executor.go` never fails valid downloads with `download sha256 mismatch`, while `ETag` remains deterministic across `Upload` and `List` (pinned in Task 4).
5. **Interrupted downloads and mid-transfer remote version drift during HTTP Range resume**: `rcloneadapter.Download` resumes via `fs.RangeOption` only after verifying `Size` and `ModTime` match the initial `Object`; if the object mutated or the server ignores Range (`fs.ErrorRangeIgnored`), it returns `backend.ErrTransient` so `engine.Coordinator` retries cleanly from byte 0 rather than splicing mixed content (pinned in Tasks 4 & 5).

---

### Task 1: Dependencies & Envelope-Encrypted Credential Vault (`internal/backend/credentials`)

**Files:**
- Modify: `go.mod`, `go.sum`
- Create: `internal/backend/credentials/store.go`
- Create: `internal/backend/credentials/keyprovider.go`
- Create: `internal/backend/credentials/credentials_test.go`

**Interfaces:**
- Consumes: `github.com/zalando/go-keyring v0.2.9`, stdlib crypto/os/json.
- Produces:
  - Types in package `credentials`:
    - `Credentials` struct: `TokenJSON`, `ClientID`, `ClientSecret`, `AuthURL`, `TokenURL`, `WebDAVURL`, `WebDAVVendor`, `WebDAVUser`, `WebDAVPass`, `WebDAVBearerToken`, `Region`, `Tenant string`, `Extra map[string]string` (with redacted `String() string` and `GoString() string`).
    - `CredentialStore` interface: `Get(key string) (Credentials, error)`, `Set(key string, creds Credentials) error`, `Delete(key string) error`, `ListKeys() ([]string, error)`.
    - `ErrNotFound` sentinel error.
    - `MasterKeyProvider` interface: `LoadOrCreate() ([]byte, error)`, `Source() string`.
    - `KeyringBackend` interface: `Get(service, user string) (string, error)`, `Set(service, user, password string) error` (implemented by default via `go-keyring`).
    - `KeyringProvider` (service `"insync-alt"`, user `"master-key"`), `EnvKeyProvider` (env `"INSYNC_ALT_MASTER_KEY"`), `SystemdCredentialProvider` (env `"CREDENTIALS_DIRECTORY"`, file `"insync-alt-master-key"`), `FileKeyProvider` (`<dataDir>/master.key`, mode `0600`).
    - `DefaultMasterKeyProvider(dataDir string) MasterKeyProvider`
    - `OpenVault(vaultPath string, keyProvider MasterKeyProvider) (*Vault, error)`
    - `(*Vault).Get/Set/Delete/ListKeys`, `(*Vault).KeySource() string`

- [ ] **Step 1: Add M2 Go dependencies**

Run (with `BypassSandbox: true`):
```powershell
$env:GOPROXY='https://goproxy.cn,direct'
go get github.com/rclone/rclone@v1.76.1 github.com/zalando/go-keyring@v0.2.9 golang.org/x/net@v0.65.0
```
Expected: `go.mod` and `go.sum` updated cleanly; `vendor/` untouched. Do NOT run `go mod tidy` until packages importing these modules exist (or re-run in Task 5).

- [ ] **Step 2: Write failing tests in `internal/backend/credentials/credentials_test.go`**

Include tests:
- `TestVault_RoundTripLargePayloadAndAtomicReload`: stores a `Credentials` entry whose `TokenJSON` exceeds `5000` bytes (well above Windows' 2560-byte keyring limit), verifies `Get`/`ListKeys`/`Delete`/overwrite, verifies raw `credentials.enc` bytes contain zero plaintext secret substrings, reopens a fresh `Vault` on the same file, and confirms exact reload; verifies `KeyringBackend.Set` received only a 44-byte base64 32-byte key.
- `TestVault_NonceUniquenessAndTamperRejection`: encrypting identical credentials twice yields distinct ciphertext; flipping a byte in ciphertext or attempting decrypt with a different key or copying ciphertext under a different `credential_key` (AAD mismatch) returns an error.
- `TestCredentials_RedactsSecrets`: `fmt.Sprintf("%v", creds)` and `fmt.Sprintf("%#v", creds)` do not contain `TokenJSON`, `ClientSecret`, `WebDAVPass`, or `WebDAVBearerToken`.
- `TestKeyProviders`: covers `EnvKeyProvider` (base64 & hex & invalid length), `SystemdCredentialProvider` (reads `$CREDENTIALS_DIRECTORY/insync-alt-master-key`), `FileKeyProvider` (creates 32-byte key, reloads identically, Unix `0600` mode check and rejects group/world-readable key file on non-Windows).
- `TestDefaultMasterKeyProvider_PrecedenceAndHeadlessFallback`: (a) env overrides systemd/keyring; (b) systemd overrides keyring when credential file exists; (c) failing keyring (`errors.New("dbus unavailable")`) falls back to `<dataDir>/master.key` without error and persists across reopen; (d) when `master.key` already exists on disk and keyring returns `ErrNotFound`, reuses `master.key` instead of calling `keyring.Set`.

- [ ] **Step 3: Run tests to verify failure**

Run: `$env:CGO_ENABLED='0'; go test -mod=readonly ./internal/backend/credentials/...`
Expected: FAIL (package/symbols undefined).

- [ ] **Step 4: Implement `store.go` and `keyprovider.go`**

- `store.go`:
  - Vault file JSON envelope: `{"version":1,"entries":{"<key>":"<base64(nonce12 || aes256gcm_ciphertext)>"}}`.
  - Use `cipher.NewGCM` with 12-byte `crypto/rand` nonce and `[]byte(key)` as AAD.
  - Validate non-empty key in `Get`/`Set`/`Delete`; `Get` returns `ErrNotFound` when absent; `Delete` returns `ErrNotFound` when absent (or Wait — idempotent? Return `nil` on missing delete? Let's make `Delete` return `ErrNotFound` only if caller checks, actually let's specify: `Delete` is idempotent and returns `nil` when absent, keeping account cleanup simple and race-safe).
  - Persist via temp file in same directory (`credentials.enc.tmp.<random>`), mode `0600`, `Sync()`, `Close()`, atomic `os.Rename`. Protect all reads/writes with `sync.Mutex`.
  - Reject corrupt/non-empty unparseable `credentials.enc` on `OpenVault` (never silently wipe stored credentials).
  - `OpenVault` creates the parent directory (`0700`) if missing, loads master key via `keyProvider.LoadOrCreate()` (must be exactly 32 bytes), and reads existing `credentials.enc` if present.
  - Verify decryption fails fast on wrong key? Verify on `Get` (or if `len(entries) > 0`, verify at least one entry decrypts? Even better: verify all entries decrypt cleanly or lazily? Verifying on `OpenVault` fails fast if someone swaps `master.key` or `INSYNC_ALT_MASTER_KEY`, preventing silent corruption when `Set` overwrites!).
- `keyprovider.go`:
  - `parseMasterKey(raw []byte) ([]byte, error)` accepting raw 32 bytes, base64 (std/raw/url), or 64-char hex.
  - `FileKeyProvider`: atomic exclusive create (`O_CREATE|O_EXCL`, `0600`) writing base64-encoded 32 random bytes; on Unix (`runtime.GOOS != "windows"`), reject if `mode.Perm()&0o077 != 0`.
  - `DefaultMasterKeyProvider(dataDir)` returning a `*FallbackKeyProvider` checking in order:
    1. `INSYNC_ALT_MASTER_KEY` env var if non-empty.
    2. `$CREDENTIALS_DIRECTORY/insync-alt-master-key` if file exists.
    3. If `<dataDir>/master.key` does NOT exist: try keyring `Get`/`Set`; on non-`ErrNotFound` error fall back to `FileKeyProvider`.
    4. If `<dataDir>/master.key` DOES exist: try keyring `Get`; on `ErrNotFound` or any error, reuse `<dataDir>/master.key` instead of calling `keyring.Set` (avoids minting a mismatched key after a headless boot!).

- [ ] **Step 5: Run tests to verify pass**

Run: `$env:CGO_ENABLED='0'; go test -mod=readonly -v ./internal/backend/credentials/...`
Expected: PASS, pristine output.

- [ ] **Step 6: Commit**

```powershell
git add go.mod go.sum internal/backend/credentials
git commit -m "feat(m2): add envelope-encrypted credential vault and headless Linux key fallback"
```

---

### Task 2: In-Memory `rclone` Driver Registration, `MemoryConfigMap` & Error Mapping (`internal/backend/rcloneadapter`)

**Files:**
- Create: `internal/backend/rcloneadapter/drivers.go`
- Create: `internal/backend/rcloneadapter/configmap.go`
- Create: `internal/backend/rcloneadapter/errors.go`
- Create: `internal/backend/rcloneadapter/config_errors_test.go`

**Interfaces:**
- Consumes: `internal/backend` errors, `internal/backend/credentials.Credentials`, `internal/state.Mapping`, `github.com/rclone/rclone` (`fs`, `fs/config/configmap`, `fs/config/obscure`, `fs/fserrors`, `lib/oauthutil`, `backend/{drive,onedrive,dropbox,webdav}`, `backend/webdav/api`), `google.golang.org/api/googleapi`, `golang.org/x/oauth2`.
- Produces:
  - `NormalizeProvider(provider string) (rcloneName string, err error)` (`"gdrive"`/`"drive"` -> `"drive"`, `"onedrive"` -> `"onedrive"`, `"dropbox"` -> `"dropbox"`, `"webdav"` -> `"webdav"`).
  - `BuildConfigValues(rcloneName string, creds credentials.Credentials, remoteDriveID, remoteDriveType string) (map[string]string, error)` (forces `skip_gdocs="true"` for `"drive"`, maps `team_drive`/`drive_id`/`drive_type`, calls `obscure.Obscure` for WebDAV `pass`).
  - `NewMemoryConfigMap(initial map[string]string, onTokenUpdate func(tokenJSON string) error) *MemoryConfigMap` implementing `configmap.Mapper` with `Snapshot() map[string]string` and `LastPersistError() error`.
  - `mapError(err error) error` and `parseRetryAfter(headerVal string, now time.Time) time.Duration`.

- [ ] **Step 1: Write failing tests in `internal/backend/rcloneadapter/config_errors_test.go`**

Include tests:
- `TestRegisteredDrivers_OnlyFour`: `fs.Find` succeeds for `"drive"`, `"onedrive"`, `"dropbox"`, `"webdav"`, and fails for `"s3"` and `"local"` (proving minimal blank imports).
- `TestBuildConfigValues`: verifies `"drive"` always sets `skip_gdocs="true"`, sets `team_drive` when `remoteDriveID != ""`, forwards `token`/`client_id`/`client_secret`/`auth_url`/`token_url`; `"onedrive"` sets `drive_id`/`drive_type`/`region`/`tenant`; `"dropbox"` sets `token`/BYOCID; `"webdav"` defaults `vendor="other"`, sets `url`/`user`, obscures `pass` so `obscure.Reveal` recovers it and raw map value differs from plaintext; rejects unsupported provider or missing WebDAV URL.
- `TestMemoryConfigMap_TokenCallbackAndIsolation`: verifies `Set("token", newJSON)` invokes `onTokenUpdate` immediately, ignores unchanged writes (optional? Better: invoke only when `newJSON != prev` or always — invoke whenever `value != prev`), records `LastPersistError()` if callback fails without leaking `newJSON` in the error message, is race-free under concurrent `Get`/`Set`, and never creates or touches `rclone.conf` under an isolated `HOME`/`XDG_CONFIG_HOME`/`RCLONE_CONFIG`.
- `TestMemoryConfigMap_WithRcloneOAuthTokenSourceRefresh`: wires `oauthutil.NewClientWithBaseClient` against an `httptest` OAuth2 token endpoint with an expired token in `credentials.Vault` and a `MemoryConfigMap` whose callback writes `creds.TokenJSON` back to `Vault`; triggers a request; asserts the server received `grant_type=refresh_token`, the client used the refreshed bearer token, and reopening `Vault` from disk returns the updated `access_token` and rotated `refresh_token` with zero plaintext in `credentials.enc`.
- `TestMapError_AndParseRetryAfter`: table-driven tests covering `nil`, `context.Canceled`, `context.DeadlineExceeded`, `fserrors.NewErrorRetryAfter(3*time.Second)`, `*googleapi.Error` 429 with `Retry-After: 5` and HTTP-date `Retry-After`, `*googleapi.Error` 403 (`rateLimitExceeded` -> `*ErrRateLimit` vs normal 403 -> `ErrPermissionDenied`), `*googleapi.Error` 401/404/503, `*webdavapi.Error` 429/503/502/504/423/401/403/404, `*oauth2.RetrieveError` 400/401/503, `fs.ErrorObjectNotFound`, `fs.ErrorDirNotFound`, `fs.ErrorPermissionDenied`, `io.ErrUnexpectedEOF`, `fserrors.RetryError(...)`.

- [ ] **Step 2: Run tests to verify failure**

Run: `$env:CGO_ENABLED='0'; go test -mod=readonly ./internal/backend/rcloneadapter/...`
Expected: FAIL (package/symbols undefined).

- [ ] **Step 3: Implement `drivers.go`, `configmap.go`, `errors.go`**

- `drivers.go`: blank-import exactly `drive`, `onedrive`, `dropbox`, `webdav`; implement `NormalizeProvider` and `BuildConfigValues`. Never put secrets or hardcoded client IDs here.
- `configmap.go`: `sync.RWMutex`-guarded `MemoryConfigMap` implementing `configmap.Mapper`. Copy `initial` on construction. In `Set(key, value)`: update map under lock; if `key == "token"` and `value != prev` and `onTokenUpdate != nil`, call callback outside the lock, storing any returned error (wrapped with a generic non-secret message if needed? Store `fmt.Errorf("persist refreshed token: %w", err)` — `credentials.Vault` errors never contain plaintext secrets). Serialize token callbacks via a dedicated `persistMu` so out-of-order concurrent refreshes cannot overwrite a newer token with an older one!
- `errors.go`: implement `parseRetryAfter` (integer seconds or `http.ParseTime`, clamping negative durations to `0`) and `mapError` handling all sentinel/typed errors listed in Step 1. Note: preserve `errors.As(err, &rl)` compatibility for `*backend.ErrRateLimit` and `errors.Is` for `ErrTransient`, `ErrNotFound`, `ErrAuthRequired`, `ErrPermissionDenied`.

- [ ] **Step 4: Run tests to verify pass**

Run: `$env:CGO_ENABLED='0'; go test -mod=readonly -v ./internal/backend/rcloneadapter/...`
Expected: PASS, pristine output.

- [ ] **Step 5: Commit**

```powershell
git add internal/backend/rcloneadapter/drivers.go internal/backend/rcloneadapter/configmap.go internal/backend/rcloneadapter/errors.go internal/backend/rcloneadapter/config_errors_test.go
git commit -m "feat(m2): add minimal rclone drivers, in-memory configmap token persistence, and error mapping"
```

---

### Task 3: OAuth2 Loopback & Manual Flow Manager (`internal/backend/rcloneadapter/oauth.go`)

**Files:**
- Create: `internal/backend/rcloneadapter/oauth.go`
- Create: `internal/backend/rcloneadapter/oauth_test.go`

**Interfaces:**
- Consumes: `NormalizeProvider`, `NewMemoryConfigMap`, `credentials.CredentialStore`, `credentials.Credentials`, `github.com/rclone/rclone/fs`, `github.com/rclone/rclone/lib/oauthutil`, `golang.org/x/oauth2`.
- Produces:
  - `DefaultOAuthListenAddr = "127.0.0.1:53682"`
  - `StartOAuthRequest` struct: `AccountKey`, `Provider`, `ClientID`, `ClientSecret`, `AuthURL`, `TokenURL`, `Region`, `Tenant`, `ListenAddr` (defaults to `DefaultOAuthListenAddr`), `Headless bool`.
  - `OAuthSession` struct: `SessionID`, `Mode` (`"loopback"` | `"manual"`), `AuthURL`, `RedirectURL`, `State`, `FallbackReason string`, `ResultCh <-chan OAuthResult`.
  - `OAuthResult` struct: `Credentials credentials.Credentials`, `Err error`.
  - `CompleteOAuthRequest` struct: `SessionID`, `CodeOrCallbackURL string`.
  - `NewOAuthService(creds credentials.CredentialStore) *OAuthService`
  - `(*OAuthService).StartOAuth(ctx context.Context, req StartOAuthRequest) (*OAuthSession, error)`
  - `(*OAuthService).CompleteOAuth(ctx context.Context, req CompleteOAuthRequest) (credentials.Credentials, error)`
  - `(*OAuthService).CancelOAuth(sessionID string) error`

- [ ] **Step 1: Write failing tests in `internal/backend/rcloneadapter/oauth_test.go`**

Include tests:
- `TestOAuthService_ExtractsRcloneEmbeddedDefaults`: calls `resolveOAuthConfig` for `"gdrive"`, `"onedrive"`, `"dropbox"` with empty BYOCID and asserts non-empty `ClientID`, `AuthURL`, `TokenURL`, `Scopes` extracted from `rclone`'s registry `Config` (zero hardcoded credentials in repo), and verifies custom `ClientID`/`ClientSecret` overrides them.
- `TestOAuthService_LoopbackFlow`: starts an `httptest` OAuth2 token server, invokes `StartOAuth` on `"127.0.0.1:0"` (using real resolved bound port in `RedirectURL`? Wait: keep `http://127.0.0.1:53682/` when `ListenAddr` is empty/default, and use `http://<boundAddr>/` when a custom `ListenAddr` like `127.0.0.1:0` is passed!), verifies bad `state` returns HTTP 400 and does NOT finish session, then hits callback URL with matching `state` + `code=abc`, asserts HTTP 200, `ResultCh` yields saved `Credentials`, and `CredentialStore.Get(accountKey)` has the exchanged token JSON (plus BYOCID/custom URLs).
- `TestOAuthService_PortBusyFallsBackToManual`: binds a dummy `net.Listen("tcp", "127.0.0.1:0")`, calls `StartOAuth` with that occupied `ListenAddr`, asserts no error, `session.Mode == "manual"`, `session.FallbackReason != ""`, `session.AuthURL != ""`; finishes via `CompleteOAuth` with raw code `"manual-code-1"`.
- `TestOAuthService_CompleteOAuth_CallbackURLAndStateCheck`: starts `Headless: true` session, verifies pasting a callback URL with wrong `state` fails without closing session, pasting `http://127.0.0.1:53682/?code=url-code&state=<valid>` succeeds and persists credentials, and calling `CompleteOAuth` again on the completed session returns an error.
- `TestOAuthService_CancelOAuthReleasesPort`: starts loopback session on a fixed free ephemeral port, calls `CancelOAuth(session.SessionID)`, then confirms `net.Listen("tcp", addr)` immediately succeeds again.
- `TestOAuthService_PKCEVerifierForwarded`: verifies when `oauthCfg.UsePKCE == true` the generated `AuthURL` includes `code_challenge` & `code_challenge_method=S256` and token exchange receives `code_verifier`.

- [ ] **Step 2: Run tests to verify failure**

Run: `$env:CGO_ENABLED='0'; go test -mod=readonly ./internal/backend/rcloneadapter/...`
Expected: FAIL (OAuth symbols undefined).

- [ ] **Step 3: Implement `internal/backend/rcloneadapter/oauth.go`**

- Resolve `rclone`'s embedded OAuth2 config by calling `ri.Config(ctx, rcloneName, cfgMap, fs.ConfigIn{State: initialState})` where `initialState` is `"oauth"` for `"drive"` and `""` for `"onedrive"` / `"dropbox"`. Assert `out.OAuth.(*oauthutil.Options)` is non-nil. Apply `oauthutil.OverrideCredentials` with `cfgMap` (populated from optional BYOCID `ClientID`/`ClientSecret` and optional `AuthURL`/`TokenURL`).
- Copy `*oauthutil.Config` before mutating `RedirectURL` so package globals inside `rclone` (`driveConfig`, `oauthConfig`, `dropboxConfig`) are never mutated!
- Generate 32-byte base64url CSRF `state` with `crypto/rand`; generate PKCE verifier (`oauth2.GenerateVerifier()`) when `oauthCfg.UsePKCE` is true.
- When `!req.Headless`: attempt `net.Listen("tcp", listenAddr)`. On bind error, set `mode = "manual"` and `fallbackReason = err.Error()`. On success, update `oauthCfg.RedirectURL = "http://" + ln.Addr().String() + "/"` (when `req.ListenAddr != "" && req.ListenAddr != DefaultOAuthListenAddr`, keep `http://127.0.0.1:53682/` when using default).
- Guard session completion with `sync.Mutex` + removal from `s.sessions` so callback HTTP handler, `CompleteOAuth`, and `CancelOAuth` cannot race or double-exchange a code. Always close the listener & HTTP server cleanly on completion, cancel, or `ctx.Done()`.
- `CompleteOAuth` accepts raw code OR full URL/query string (detect `strings.Contains(s, "code=")` or `strings.HasPrefix(s, "http")`), extracts `code` and validates `state` if present, rejects `error=` OAuth errors, exchanges token via `oauth2.Config.Exchange`, and saves `Credentials` (preserving BYOCID + custom URLs + `Region`/`Tenant`) to `CredentialStore`.

- [ ] **Step 4: Run tests to verify pass**

Run: `$env:CGO_ENABLED='0'; go test -mod=readonly -v ./internal/backend/rcloneadapter/...`
Expected: PASS, pristine output.

- [ ] **Step 5: Commit**

```powershell
git add internal/backend/rcloneadapter/oauth.go internal/backend/rcloneadapter/oauth_test.go
git commit -m "feat(m2): add OAuth2 loopback and manual fallback flow using rclone embedded config"
```

---

### Task 4: `rclone/fs` `RemoteStore` Adapter, Range Resume & `(account_id, remote_drive_id)` Cache (`internal/backend/rcloneadapter/adapter.go`)

**Files:**
- Create: `internal/backend/rcloneadapter/adapter.go`
- Create: `internal/backend/rcloneadapter/adapter_test.go`

**Interfaces:**
- Consumes: `internal/backend` (`RemoteStore`, `Capabilities`, `RemoteEntry`, `ChangeEvent`, `ProgressFunc`, errors), `internal/backend/credentials.CredentialStore`, `internal/pathutil`, `internal/state` (`Account`, `Mapping`), `drivers.go`, `configmap.go`, `errors.go`.
- Produces:
  - `ManagerOptions` struct: `Credentials credentials.CredentialStore`, `LowLevelRetries int` (defaults to `1`), `ChangeNotifyPollInterval time.Duration` (defaults to `15 * time.Second`).
  - `NewManager(opts ManagerOptions) (*Manager, error)`
  - `(*Manager).StoreFor(ctx context.Context, account state.Account, mapping state.Mapping) (*Store, error)`
  - `(*Manager).StoreFactory() func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error)`
  - `(*Manager).Invalidate(accountID, remoteDriveID string)`
  - `(*Manager).InvalidateAccount(accountID string)`
  - `(*Store)` implementing `backend.RemoteStore` (`Capabilities`, `List`, `Stat`, `Upload`, `Download`, `Move`, `Mkdir`, `Delete`, `WatchChanges`).

- [ ] **Step 1: Write failing tests in `internal/backend/rcloneadapter/adapter_test.go`**

Spin up an `httptest` server backed by `golang.org/x/net/webdav` (with Basic Auth check and optional Range-fault injection wrapper):
- `TestAdapter_CRUDAndProgress`: tests `Capabilities` (`SupportsChangeNotify == false`, `SupportsServerMove == true`, `SupportsHash == false`, `CaseSensitive == true`), `Mkdir`, `Upload` (asserts progress ticks reach `size` and returns `RemoteEntry` matching subsequent `List`), zero-byte `Upload`/`Download` (asserts `progress(0, 0)` called), `Stat` (file, dir, missing -> `backend.ErrNotFound`), `List` (nested dirs/files sorted deterministically with NFC `/` paths, missing non-root -> `backend.ErrNotFound`), `Move` (file & dir preserving contents), `Delete` (file, nested dir, missing -> `backend.ErrNotFound`).
- `TestAdapter_HashAndETagSemantics`: verifies WebDAV returns `ContentHash == ""` (no fake SHA-256) and identical deterministic `ETag` between `Upload` and subsequent `List`/`Stat`.
- `TestAdapter_DownloadRangeResumeAndDrift`: (a) server drops connection mid-body once at 64 KiB on a 256 KiB file — asserts `Download` issues a `Range: bytes=65536-262143` request, receives `206 Partial Content`, and writes the exact 256 KiB byte stream matching SHA-256; (b) server ignores `Range` (returns `200`) on resume — asserts `Download` returns `backend.ErrTransient`; (c) file changes size/mtime before resume — asserts `Download` returns `backend.ErrTransient` rather than splicing mixed versions.
- `TestManager_CacheByAccountAndRemoteDriveID`: verifies two mappings sharing `(accountID, "")` return the exact same `*Store` instance, a mapping with `(accountID, "drive-2")` returns a distinct `*Store` instance, `InvalidateAccount(accountID)` clears both entries so subsequent `StoreFor` builds a fresh `*Store`, and `Credentials` are read only from `CredentialStore` (zero `rclone.conf` creation).
- `TestAdapter_WatchChangesBridge`: uses an in-package fake `fs.Fs` implementing `Features().ChangeNotify` to verify events are normalized via `pathutil.NormalizeRelPath`, forwarded on the channel, and closed cleanly when `ctx` is canceled; verifies WebDAV `WatchChanges` returns an explicit error.

- [ ] **Step 2: Run tests to verify failure**

Run: `$env:CGO_ENABLED='0'; go test -mod=readonly ./internal/backend/rcloneadapter/...`
Expected: FAIL (`Manager` / `Store` undefined).

- [ ] **Step 3: Implement `internal/backend/rcloneadapter/adapter.go`**

- Key cache by `storeCacheKey{accountID, remoteDriveID}` protected by `sync.Mutex`.
- When instantiating a `*Store`, call `fs.AddConfig(ctx)` and set `ci.LowLevelRetries = m.lowLevelRetries` (default `1`). Build `MemoryConfigMap` from `creds` with `onTokenUpdate` loading the latest `Credentials`, updating `TokenJSON`, and writing back via `m.credentials.Set(account.CredentialKey, latest)`. Look up `ri, err := fs.Find(rcloneName)` and call `ri.NewFs(fsCtx, fsName, "", cfgMap)` (never `fs.NewFs`!).
- Implement `objectToRemoteEntry` & `dirToRemoteEntry`:
  - `RemoteID`: `id.ID()` if entry implements `fs.IDer`, else `""`.
  - `ContentHash`: ONLY when `rfs.Hashes().Contains(hash.SHA256)`, call `obj.Hash(ctx, hash.SHA256)` and `strings.ToLower`.
  - `ETag`: if `fs.Metadataer` returns non-empty `"etag"`, use it; else if object has a non-empty supported hash (MD5/SHA1/QuickXor/Dropbox) format `fmt.Sprintf("%s:%s", ht, h)`; else for files `fmt.Sprintf("sz%d-mt%d", size, modTime.UTC().UnixNano())`; else `""`.
- `Upload`: wrap `r` in `progressReader`, build `object.NewStaticObjectInfo(rel, modTime, size, true, nil, rfs)`, call `rfs.Put(ctx, pr, info)`, map errors via `mapError`.
- `Download`: open `obj`, stream with `progressWriter` (emitting `progress(0, 0)` on zero-byte files). On retryable stream error (`errors.Is(mapError(err), backend.ErrTransient)` while `ctx.Err() == nil`) with `written > 0 && obj.Size() > written && resumes < 3`: re-stat via `rfs.NewObject(ctx, rel)`; if `Size` or `ModTime` changed, return `backend.ErrTransient`; otherwise reopen with `&fs.RangeOption{Start: written, End: obj.Size() - 1}` (returning `backend.ErrTransient` on `fs.ErrorRangeIgnored`).
- `List`: BFS over `rfs.List(ctx, dir)` returning sorted normalized `RemoteEntry` slice; return `backend.ErrNotFound` if non-root `remoteRelRoot` yields `fs.ErrorDirNotFound`.
- `Stat`: try `rfs.NewObject(ctx, rel)`; on `fs.ErrorIsDir` return dir entry; on `fs.ErrorObjectNotFound` check parent `rfs.List` for matching `fs.Directory` before returning `backend.ErrNotFound`.
- `Move`: check object vs directory, invoke `feats.Move` or `feats.DirMove`.
- `Mkdir`: idempotent `rfs.Mkdir(ctx, rel)`.
- `Delete`: object `Remove`, dir `feats.Purge` or recursive bottom-up delete + `Rmdir`; missing -> `backend.ErrNotFound`.
- `WatchChanges`: return explicit error when `feats.ChangeNotify == nil`; otherwise start `feats.ChangeNotify` with buffered channel (64), non-blocking send, normalized paths, closing channel when `ctx` cancels.

- [ ] **Step 4: Run tests to verify pass**

Run: `$env:CGO_ENABLED='0'; go test -mod=readonly -v ./internal/backend/rcloneadapter/...`
Expected: PASS, pristine output.

- [ ] **Step 5: Commit**

```powershell
git add internal/backend/rcloneadapter/adapter.go internal/backend/rcloneadapter/adapter_test.go
git commit -m "feat(m2): implement rclone RemoteStore adapter with Range resume, ChangeNotify bridge, and Fs cache"
```

---

### Task 5: End-to-End Integration Verification (`rcloneadapter` + `engine.Coordinator` + `httptest` WebDAV/OAuth/Faults) & Full M2 Gate

**Files:**
- Create: `internal/backend/rcloneadapter/integration_test.go`
- Modify (if needed by `go mod tidy`): `go.mod`, `go.sum`

**Interfaces:**
- Consumes: `internal/state`, `internal/backend`, `internal/backend/credentials`, `internal/backend/rcloneadapter`, `internal/engine`, `golang.org/x/net/webdav`.
- Produces: Deterministic E2E integration tests verifying M2 exit criteria against real `engine.Coordinator`, real `state.Store`, real `credentials.Vault`, real `rcloneadapter.Manager`, and local `httptest` WebDAV + OAuth2 servers.

- [ ] **Step 1: Write `internal/backend/rcloneadapter/integration_test.go`**

Wire a reusable `newFaultyWebDAVServer(t)` helper (wrapping `golang.org/x/net/webdav.Handler` with Basic Auth verification, configurable one-shot HTTP `429` + `Retry-After: 1`, `503`, `401`, and mid-body `GET` connection drop/reset injection) plus isolated `HOME`/`XDG_CONFIG_HOME`/`RCLONE_CONFIG` env pointing to a temp dir:
1. `TestIntegration_TwoWaySyncWebDAV`: real `engine.Coordinator` + `rcloneadapter.Manager` + `credentials.Vault` + `state.Store` syncing local create/modify/rename/delete to WebDAV, then WebDAV remote create/edit/rename/delete back to local via `TriggerScan`, asserting exact bytes, zero pending conflicts, zero `.insync-alt.tmp.*` leftovers, and zero `rclone.conf` created.
2. `TestIntegration_BackupModeWebDAV`: `mode=backup`, `backup_delete_remote=false`; local create uploads to WebDAV; remote edit/delete/new file never touches local files; local delete keeps remote copy on WebDAV.
3. `TestIntegration_LargeFileStreamingAndRangeResume`: syncs a `> 4 MiB` pseudo-random file from local -> WebDAV -> second fresh local dir/mapping, injecting a mid-body drop on the WebDAV `GET` at 1 MiB so `rcloneadapter.Download` resumes via HTTP `Range` `206`; asserts exact SHA-256 match, monotonic `ProgressBus` ticks observed during transfer, and zero temp leftovers.
4. `TestIntegration_RateLimit429Transient503AndAuth401`: injects one-shot HTTP `429` (`Retry-After: 1`) on `PUT` and HTTP `503` on `GET`, verifies `engine.Coordinator` recovers transparently and finishes synced; then injects HTTP `401` and verifies `TriggerScan` fails with `backend.ErrAuthRequired` and sets mapping state to `engine.StateDegraded`.
5. `TestIntegration_OAuthRefreshPersistedToEncryptedVault`: runs `httptest` OAuth2 token endpoint alongside expired token stored in `credentials.Vault`, executes `rclone`'s `oauthutil.TokenSource` via `MemoryConfigMap` callback, reopens `Vault` from disk, verifies new `access_token` and rotated `refresh_token` persisted encrypted, and scans both `credentials.enc` and `state.db` raw bytes to prove zero plaintext tokens/passwords exist anywhere.

- [ ] **Step 2: Run full M2 verification suite**

Run (with `BypassSandbox: true`):
```powershell
$env:CGO_ENABLED='0'
go test -mod=readonly -v ./internal/backend/credentials/... ./internal/backend/rcloneadapter/...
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
Expected: ALL commands exit `0`, pristine test output, `vendor/` untouched, zero stray files.

- [ ] **Step 3: Commit**

```powershell
git add internal/backend/rcloneadapter/integration_test.go
git commit -m "test(m2): add E2E WebDAV, Range resume, 429/503/401, and OAuth vault integration suite"
```

---

## Self-Review

1. **Spec coverage**:
   - §6.5.1 `RemoteStore` isolation -> Task 4 (`adapter.go`) implements all 9 methods without leaking `rclone` types to `planner`/`engine`.
   - §6.5.2 minimal 4 blank imports (`drive` with `skip_gdocs = true`, `onedrive`, `dropbox`, `webdav`) + `(account_id, remote_drive_id)` cache + `ChangeNotify` -> `WatchChanges` + WebDAV poll fallback -> Tasks 2 & 4.
   - §6.5.3 in-memory `configmap`, zero `~/.config/rclone/rclone.conf` touch, real-time refreshed token write-back, embedded public OAuth defaults + BYOCID, `127.0.0.1:53682` loopback + manual `CompleteOAuth` fallback, OS Keyring + headless Linux `AES-256-GCM` auto-unlock fallback (`0600` key file / `systemd LoadCredential` / env var), zero plaintext in SQLite/logs -> Tasks 1, 2, 3, 5.
   - §7 M2 exit criteria (WebDAV/real backend integration, Range resume, OAuth refresh write-back, `ChangeNotify`/polling, rate-limit backoff) -> Tasks 4 & 5.
2. **Step scan**: Every task specifies exact package paths, types, method signatures, exact constraint values (`skip_gdocs="true"`, `127.0.0.1:53682`, `LowLevelRetries=1`, `0600`, `AES-256-GCM`, `INSYNC_ALT_MASTER_KEY`, `CREDENTIALS_DIRECTORY/insync-alt-master-key`), concrete test names/assertions, and verification commands.
3. **Type consistency**: `credentials.CredentialStore` / `credentials.Credentials` match across Tasks 1–5; `NormalizeProvider` / `NewMemoryConfigMap` / `mapError` match across Tasks 2–4; `Manager.StoreFactory()` matches `engine.StoreFactory`; `OAuthService` matches `StartOAuthRequest` / `OAuthSession` / `CompleteOAuthRequest`.
4. **Review Focus**: All 5 uncovered failure modes are explicitly listed and pinned to owning tasks (Task 1 #1/#2, Task 3 #3, Task 4 #4/#5, Task 5 #5).
5. **Proportion**: Concise decision plan with signatures and test assertions, no code transcript bloat.
