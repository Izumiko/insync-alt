package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"golang.org/x/net/webdav"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/backend/rcloneadapter"
	"insync-alt/internal/engine"
	"insync-alt/internal/rpc"
	"insync-alt/internal/state"
	"insync-alt/pkg/ipc"
)

type testDAVServer struct {
	server *httptest.Server
	fs     webdav.FileSystem

	mu   sync.Mutex
	user string
	pass string
}

func newTestDAVServer(t *testing.T, user, pass string) *testDAVServer {
	t.Helper()
	memFS := webdav.NewMemFS()
	dav := &webdav.Handler{
		FileSystem: memFS,
		LockSystem: webdav.NewMemLS(),
	}
	ds := &testDAVServer{
		fs:   memFS,
		user: user,
		pass: pass,
	}
	ds.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ds.mu.Lock()
		wantUser, wantPass := ds.user, ds.pass
		ds.mu.Unlock()

		u, p, ok := r.BasicAuth()
		if !ok || u != wantUser || p != wantPass {
			w.Header().Set("WWW-Authenticate", `Basic realm="syncctl-test"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		dav.ServeHTTP(w, r)
	}))
	t.Cleanup(ds.server.Close)
	return ds
}

func (ds *testDAVServer) setPassword(pass string) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	ds.pass = pass
}

func (ds *testDAVServer) writeFile(t *testing.T, relPath string, data []byte) {
	t.Helper()
	ctx := context.Background()
	p := "/" + strings.TrimPrefix(relPath, "/")
	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	cur := ""
	for i := 0; i < len(parts)-1; i++ {
		cur += "/" + parts[i]
		if err := ds.fs.Mkdir(ctx, cur, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			t.Fatalf("webdav mkdir %q: %v", cur, err)
		}
	}
	f, err := ds.fs.OpenFile(ctx, p, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatalf("webdav open %q: %v", p, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		t.Fatalf("webdav write %q: %v", p, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("webdav close %q: %v", p, err)
	}
}

type cliHarness struct {
	t          *testing.T
	dataDir    string
	endpoint   string
	store      *state.Store
	discoverer *cliStubDiscoverer
	bus        *engine.ProgressBus
	coord      *engine.Coordinator
	srv        *rpc.Server
	shutdownCh chan struct{}
}

type cliStubDiscoverer struct {
	mu     sync.Mutex
	drives []backend.RemoteDrive
	sites  []backend.RemoteSite
}

func (s *cliStubDiscoverer) ListDrives(_ context.Context, _ state.Account, _ string) ([]backend.RemoteDrive, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]backend.RemoteDrive(nil), s.drives...), nil
}

func (s *cliStubDiscoverer) SearchSites(_ context.Context, _ state.Account, _ string) ([]backend.RemoteSite, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]backend.RemoteSite(nil), s.sites...), nil
}

func newCLIHarness(t *testing.T) *cliHarness {
	t.Helper()
	dataDir := t.TempDir()
	t.Setenv("HOME", dataDir)
	t.Setenv("XDG_CONFIG_HOME", dataDir)
	t.Setenv("RCLONE_CONFIG", filepath.Join(dataDir, "rclone.conf"))

	openRes, err := state.Open(context.Background(), filepath.Join(dataDir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	store := openRes.Store

	rawKey := bytes.Repeat([]byte{0x5a}, 32)
	keyEnv := "INSYNC_ALT_CLI_TEST_KEY_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Setenv(keyEnv, base64.StdEncoding.EncodeToString(rawKey))
	vault, err := credentials.OpenVault(filepath.Join(dataDir, "credentials.enc"), credentials.NewEnvKeyProvider(keyEnv, nil))
	if err != nil {
		_ = store.Close()
		t.Fatalf("OpenVault: %v", err)
	}

	mgr, err := rcloneadapter.NewManager(rcloneadapter.ManagerOptions{
		Credentials:     vault,
		LowLevelRetries: 1,
	})
	if err != nil {
		_ = store.Close()
		t.Fatalf("NewManager: %v", err)
	}
	oauthSvc := rcloneadapter.NewOAuthService(vault)
	bus := engine.NewProgressBus()
	coord, err := engine.NewCoordinator(engine.Options{
		Store:                 store,
		StoreFactory:          mgr.StoreFactory(),
		ProgressBus:           bus,
		WorkerCount:           2,
		DebounceWindow:        150 * time.Millisecond,
		ReconcileInterval:     10 * time.Minute,
		TolerateStartupErrors: true,
		Backoff: engine.BackoffPolicy{
			BaseDelay:   10 * time.Millisecond,
			MaxDelay:    50 * time.Millisecond,
			Multiplier:  2,
			JitterRatio: 0,
			MaxRetries:  1,
		},
	})
	if err != nil {
		_ = store.Close()
		t.Fatalf("NewCoordinator: %v", err)
	}
	if err := coord.Start(context.Background()); err != nil {
		_ = store.Close()
		t.Fatalf("coord.Start: %v", err)
	}

	endpoint := filepath.Join(dataDir, "syncd.sock")
	if os.PathSeparator == '\\' {
		endpoint = `\\.\pipe\insync-alt-cli-test-` + uuid.NewString()
	}

	ln, err := ipc.Listen(endpoint)
	if err != nil {
		_ = coord.Stop(context.Background())
		_ = store.Close()
		t.Fatalf("ipc.Listen: %v", err)
	}

	shutdownCh := make(chan struct{})
	var shutdownOnce sync.Once
	discoverer := &cliStubDiscoverer{}
	srv, err := rpc.NewServer(rpc.Options{
		Store:             store,
		Vault:             vault,
		StoreFactory:      mgr.StoreFactory(),
		Discoverer:        discoverer,
		InvalidateAccount: mgr.InvalidateAccount,
		OAuth:             oauthSvc,
		Coordinator:       coord,
		ProgressBus:       bus,
		Version:           "0.3.0-cli-test",
		DataDir:           dataDir,
		Endpoint:          endpoint,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
		OnShutdown: func() {
			shutdownOnce.Do(func() {
				close(shutdownCh)
			})
		},
	})
	if err != nil {
		_ = ln.Close()
		_ = coord.Stop(context.Background())
		_ = store.Close()
		t.Fatalf("rpc.NewServer: %v", err)
	}

	serveCtx, cancelServe := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(serveCtx, ln)
	}()

	t.Cleanup(func() {
		cancelServe()
		_ = srv.Close()
		<-serveDone
		_ = coord.Stop(context.Background())
		_ = store.Close()
	})

	return &cliHarness{
		t:          t,
		dataDir:    dataDir,
		endpoint:   endpoint,
		store:      store,
		discoverer: discoverer,
		bus:        bus,
		coord:      coord,
		srv:        srv,
		shutdownCh: shutdownCh,
	}
}

func (h *cliHarness) run(args ...string) (int, string, string) {
	h.t.Helper()
	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	code := Run(ctx, args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func (h *cliHarness) mustRun(args ...string) (string, string) {
	h.t.Helper()
	code, out, errOut := h.run(args...)
	if code != 0 {
		h.t.Fatalf("syncctl %v exited %d\nstdout: %s\nstderr: %s", args, code, out, errOut)
	}
	return out, errOut
}

func TestSyncctlFullWorkflow(t *testing.T) {
	h := newCLIHarness(t)
	davPass1 := "super-secret-dav-pass-ONE-991"
	davPass2 := "super-secret-dav-pass-TWO-882"
	clientSecret := "super-secret-oauth-client-773"
	oauthCode := "super-secret-oauth-code-664"
	dav := newTestDAVServer(t, "alice", davPass1)
	dav.writeFile(t, "docs/hello.txt", []byte("hello world"))
	dav.writeFile(t, "docs/nested/deep.txt", []byte("deep content"))

	t.Setenv("TEST_DAV_PASS", davPass1)
	t.Setenv("TEST_DAV_PASS_2", davPass2)
	t.Setenv("TEST_CLIENT_SECRET", clientSecret)

	assertNoSecrets := func(stdout, stderr string) {
		t.Helper()
		combined := stdout + "\n" + stderr
		for _, sec := range []string{davPass1, davPass2, clientSecret, oauthCode} {
			if strings.Contains(combined, sec) {
				t.Fatalf("secret leaked in CLI output: %q\nstdout: %s\nstderr: %s", sec, stdout, stderr)
			}
		}
	}

	// 1. daemon.ping and daemon.status with global flags before AND after subcommand.
	out, errOut := h.mustRun("--endpoint", h.endpoint, "--json", "ping")
	var pingRes ipc.PingResult
	if err := json.Unmarshal([]byte(out), &pingRes); err != nil || !pingRes.OK {
		t.Fatalf("ping json = %q (err=%v), stderr=%q", out, err, errOut)
	}

	out, _ = h.mustRun("--endpoint", h.endpoint, "--json", "status")
	var statusBefore ipc.DaemonStatusResult
	if err := json.Unmarshal([]byte(out), &statusBefore); err != nil || statusBefore.Version != "0.3.0-cli-test" {
		t.Fatalf("status (global before) = %q (err=%v)", out, err)
	}

	out, _ = h.mustRun("status", "--endpoint", h.endpoint, "--json", "--timeout", "10s")
	var statusAfter ipc.DaemonStatusResult
	if err := json.Unmarshal([]byte(out), &statusAfter); err != nil || statusAfter.Version != "0.3.0-cli-test" {
		t.Fatalf("status (global after) = %q (err=%v)", out, err)
	}

	// Text mode status.
	textOut, _ := h.mustRun("status", "--endpoint", h.endpoint)
	if !strings.Contains(textOut, "0.3.0-cli-test") || !strings.Contains(textOut, "State:") {
		t.Fatalf("status text output unexpected: %q", textOut)
	}

	// 2. account.add_webdav with --pass-env, account.list, account.reauth, account.start_oauth, account.complete_oauth.
	out, errOut = h.mustRun(
		"account", "add-webdav",
		"--id", "acct-dav",
		"--name", "My DAV",
		"--url", dav.server.URL,
		"--user", "alice",
		"--pass-env", "TEST_DAV_PASS",
		"--endpoint", h.endpoint,
		"--json",
	)
	assertNoSecrets(out, errOut)
	var addRes ipc.AddWebDAVResult
	if err := json.Unmarshal([]byte(out), &addRes); err != nil || addRes.Account.ID != "acct-dav" {
		t.Fatalf("add-webdav = %q (err=%v)", out, err)
	}

	// Duplicate add-webdav fails with exit code 1 and does not leak secret.
	code, out, errOut := h.run(
		"account", "add-webdav",
		"--id", "acct-dav",
		"--url", dav.server.URL,
		"--user", "alice",
		"--pass-env", "TEST_DAV_PASS",
		"--endpoint", h.endpoint,
	)
	if code != 1 {
		t.Fatalf("duplicate add-webdav exit = %d, want 1", code)
	}
	assertNoSecrets(out, errOut)

	out, errOut = h.mustRun("account", "--json", "list", "--endpoint", h.endpoint)
	assertNoSecrets(out, errOut)
	var acctList ipc.AccountListResult
	if err := json.Unmarshal([]byte(out), &acctList); err != nil || len(acctList.Accounts) != 1 {
		t.Fatalf("account list = %q (err=%v)", out, err)
	}

	// account.reauth with new password via env var.
	dav.setPassword(davPass2)
	out, errOut = h.mustRun(
		"account", "reauth",
		"--id", "acct-dav",
		"--name", "My DAV v2",
		"--pass-env", "TEST_DAV_PASS_2",
		"--endpoint", h.endpoint,
		"--json",
	)
	assertNoSecrets(out, errOut)
	var reauthRes ipc.AccountReauthResult
	if err := json.Unmarshal([]byte(out), &reauthRes); err != nil || reauthRes.Account.DisplayName != "My DAV v2" {
		t.Fatalf("account reauth = %q (err=%v)", out, err)
	}

	// account.start_oauth with --client-secret-env (headless) and account.complete_oauth (local token endpoint rejects -> exit 1, no leak).
	oauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "invalid_grant for "+oauthCode+" "+clientSecret, http.StatusBadRequest)
	}))
	t.Cleanup(oauthSrv.Close)

	out, errOut = h.mustRun(
		"account", "start-oauth",
		"--provider", "drive",
		"--name", "GDrive Test",
		"--client-id", "test-client-id",
		"--client-secret-env", "TEST_CLIENT_SECRET",
		"--auth-url", oauthSrv.URL+"/auth",
		"--token-url", oauthSrv.URL+"/token",
		"--headless",
		"--endpoint", h.endpoint,
		"--json",
	)
	assertNoSecrets(out, errOut)
	var startOAuth ipc.StartOAuthResult
	if err := json.Unmarshal([]byte(out), &startOAuth); err != nil || startOAuth.SessionID == "" {
		t.Fatalf("start-oauth = %q (err=%v)", out, err)
	}
	code, out, errOut = h.run(
		"account", "complete-oauth",
		"--session", startOAuth.SessionID,
		"--code", oauthCode,
		"--endpoint", h.endpoint,
	)
	if code != 1 {
		t.Fatalf("complete-oauth bad code exit = %d, want 1 (stdout=%q stderr=%q)", code, out, errOut)
	}
	assertNoSecrets(out, errOut)

	// account.add_webdav with --bearer-env and account.remove.
	bearerSecret := "super-secret-bearer-token-555"
	t.Setenv("TEST_BEARER_TOKEN", bearerSecret)
	out, errOut = h.mustRun(
		"account", "add-webdav",
		"--id", "acct-bearer",
		"--url", dav.server.URL,
		"--bearer-env", "TEST_BEARER_TOKEN",
		"--endpoint", h.endpoint,
		"--json",
	)
	if strings.Contains(out+errOut, bearerSecret) {
		t.Fatalf("bearer secret leaked: stdout=%q stderr=%q", out, errOut)
	}
	textAcct, _ := h.mustRun("account", "list", "--endpoint", h.endpoint)
	if !strings.Contains(textAcct, "acct-dav") || !strings.Contains(textAcct, "acct-bearer") {
		t.Fatalf("account list text output unexpected: %q", textAcct)
	}
	h.mustRun("account", "remove", "acct-bearer", "--endpoint", h.endpoint)

	// 3. remote.list_tree (non-recursive vs recursive).
	out, _ = h.mustRun("remote", "ls", "--account", "acct-dav", "--path", "docs", "--endpoint", h.endpoint, "--json")
	var flatTree ipc.RemoteListTreeResult
	if err := json.Unmarshal([]byte(out), &flatTree); err != nil {
		t.Fatalf("remote ls flat: %v (%q)", err, out)
	}
	for _, e := range flatTree.Entries {
		if strings.Contains(e.RelPath, "nested/deep.txt") {
			t.Fatalf("non-recursive remote ls returned nested file: %+v", flatTree.Entries)
		}
	}

	out, _ = h.mustRun("remote", "ls", "--account", "acct-dav", "--path", "docs", "--recursive", "--endpoint", h.endpoint, "--json")
	var recTree ipc.RemoteListTreeResult
	if err := json.Unmarshal([]byte(out), &recTree); err != nil {
		t.Fatalf("remote ls recursive: %v (%q)", err, out)
	}
	foundDeep := false
	for _, e := range recTree.Entries {
		if e.RelPath == "docs/nested/deep.txt" {
			foundDeep = true
		}
	}
	if !foundDeep {
		t.Fatalf("recursive remote ls missing docs/nested/deep.txt: %+v", recTree.Entries)
	}

	// 4. mapping.create, list, pause, resume, update, delete.
	localDir := filepath.Join(t.TempDir(), "sync")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	out, _ = h.mustRun(
		"mapping", "create",
		"--id", "map-1",
		"--account", "acct-dav",
		"--local", localDir,
		"--remote", "docs",
		"--mode", state.ModeBackup,
		"--poll-interval", "60",
		"--endpoint", h.endpoint,
		"--json",
	)
	var createdMap ipc.MappingInfo
	if err := json.Unmarshal([]byte(out), &createdMap); err != nil || createdMap.ID != "map-1" {
		t.Fatalf("mapping create = %q (err=%v)", out, err)
	}

	out, _ = h.mustRun("mapping", "list", "--endpoint", h.endpoint, "--json")
	var mapList ipc.MappingListResult
	if err := json.Unmarshal([]byte(out), &mapList); err != nil || len(mapList.Mappings) != 1 {
		t.Fatalf("mapping list = %q (err=%v)", out, err)
	}

	out, _ = h.mustRun("mapping", "pause", "map-1", "--endpoint", h.endpoint, "--json")
	var pausedMap ipc.MappingInfo
	if err := json.Unmarshal([]byte(out), &pausedMap); err != nil || !pausedMap.Paused {
		t.Fatalf("mapping pause = %q (err=%v)", out, err)
	}

	out, _ = h.mustRun("mapping", "resume", "--id", "map-1", "--endpoint", h.endpoint, "--json")
	var resumedMap ipc.MappingInfo
	if err := json.Unmarshal([]byte(out), &resumedMap); err != nil || resumedMap.Paused {
		t.Fatalf("mapping resume = %q (err=%v)", out, err)
	}

	out, _ = h.mustRun("mapping", "update", "--id", "map-1", "--poll-interval", "120", "--endpoint", h.endpoint, "--json")
	var updatedMap ipc.MappingInfo
	if err := json.Unmarshal([]byte(out), &updatedMap); err != nil || updatedMap.PollIntervalSec != 120 {
		t.Fatalf("mapping update = %q (err=%v)", out, err)
	}

	// 5. selective_sync.set / get.
	out, _ = h.mustRun(
		"selective", "set",
		"--mapping", "map-1",
		"--exclude", "private",
		"--include-auto", "public",
		"--endpoint", h.endpoint,
		"--json",
	)
	var selSet ipc.SelectiveSyncGetResult
	if err := json.Unmarshal([]byte(out), &selSet); err != nil || len(selSet.Rules) != 2 {
		t.Fatalf("selective set = %q (err=%v)", out, err)
	}

	out, _ = h.mustRun("selective", "get", "--mapping", "map-1", "--endpoint", h.endpoint, "--json")
	var selGet ipc.SelectiveSyncGetResult
	if err := json.Unmarshal([]byte(out), &selGet); err != nil || len(selGet.Rules) != 2 {
		t.Fatalf("selective get = %q (err=%v)", out, err)
	}

	// 6. ignore.set / get (patterns + --gitignore/--syncignore options).
	out, _ = h.mustRun(
		"ignore", "set",
		"--scope", "map-1",
		"--pattern", "*.tmp",
		"--pattern", ".DS_Store",
		"--gitignore", "enabled",
		"--endpoint", h.endpoint,
		"--json",
	)
	var ignSet ipc.IgnoreGetResult
	if err := json.Unmarshal([]byte(out), &ignSet); err != nil || len(ignSet.Patterns) != 2 ||
		ignSet.RespectGitignore != state.IgnoreOptionEnabled || ignSet.RespectSyncignore != state.IgnoreOptionInherit {
		t.Fatalf("ignore set = %q (err=%v)", out, err)
	}

	// Updating only --syncignore without --pattern/--clear must preserve existing patterns.
	out, _ = h.mustRun(
		"ignore", "set",
		"--scope", "map-1",
		"--syncignore", "disabled",
		"--endpoint", h.endpoint,
		"--json",
	)
	var ignOptOnly ipc.IgnoreGetResult
	if err := json.Unmarshal([]byte(out), &ignOptOnly); err != nil || len(ignOptOnly.Patterns) != 2 ||
		ignOptOnly.RespectGitignore != state.IgnoreOptionEnabled || ignOptOnly.RespectSyncignore != state.IgnoreOptionDisabled {
		t.Fatalf("ignore set option-only = %q (err=%v)", out, err)
	}

	out, _ = h.mustRun("ignore", "get", "--scope", "map-1", "--endpoint", h.endpoint, "--json")
	var ignGet ipc.IgnoreGetResult
	if err := json.Unmarshal([]byte(out), &ignGet); err != nil || len(ignGet.Patterns) != 2 ||
		!ignGet.EffectiveRespectGitignore || ignGet.EffectiveRespectSyncignore {
		t.Fatalf("ignore get = %q (err=%v)", out, err)
	}

	h.mustRun("ignore", "set", "--scope", "global", "--pattern", "*.keep", "--gitignore", "enabled", "--syncignore", "enabled", "--endpoint", h.endpoint, "--json")
	code, out, errOut = h.run("ignore", "set", "--scope", "global", "--gitignore", "inherit", "--endpoint", h.endpoint)
	if code != 1 || !strings.Contains(errOut, "inherit") {
		t.Fatalf("ignore set global inherit = (%d, %q, %q), want exit 1", code, out, errOut)
	}
	code, out, errOut = h.run("ignore", "set", "--scope", "", "--clear", "--endpoint", h.endpoint)
	if code != 2 || !strings.Contains(errOut, "--scope cannot be empty") {
		t.Fatalf("ignore set --scope '' --clear = (%d, %q, %q), want exit 2", code, out, errOut)
	}
	out, _ = h.mustRun("ignore", "get", "--scope", "global", "--endpoint", h.endpoint, "--json")
	var globalIgn ipc.IgnoreGetResult
	if err := json.Unmarshal([]byte(out), &globalIgn); err != nil || len(globalIgn.Patterns) != 1 || globalIgn.Patterns[0] != "*.keep" ||
		!globalIgn.EffectiveRespectGitignore || !globalIgn.EffectiveRespectSyncignore {
		t.Fatalf("global ignore rules were wiped or altered: %q (err=%v)", out, err)
	}

	// 7. conflict.set_policy, conflict.list, conflict.resolve.
	out, _ = h.mustRun("conflict", "set-policy", "--mapping", "map-1", "--policy", state.PolicyQueue, "--endpoint", h.endpoint, "--json")
	var polRes ipc.ConflictSetPolicyParams
	if err := json.Unmarshal([]byte(out), &polRes); err != nil || polRes.Policy != state.PolicyQueue {
		t.Fatalf("conflict set-policy = %q (err=%v)", out, err)
	}

	cf, err := h.store.CreateConflict(context.Background(), state.Conflict{
		ID:        "cf-cli-1",
		MappingID: "map-1",
		RelPath:   "report.txt",
		Kind:      "local_edit_remote_edit",
		Status:    state.ConflictPending,
	})
	if err != nil {
		t.Fatalf("CreateConflict: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "report.txt"), []byte("local-v1"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	dav.writeFile(t, "docs/report.txt", []byte("remote-v1"))

	out, _ = h.mustRun("conflict", "list", "--mapping", "map-1", "--status", "pending", "--endpoint", h.endpoint, "--json")
	var cfList ipc.ConflictListResult
	if err := json.Unmarshal([]byte(out), &cfList); err != nil || len(cfList.Conflicts) != 1 || cfList.Conflicts[0].ID != cf.ID {
		t.Fatalf("conflict list = %q (err=%v)", out, err)
	}

	out, _ = h.mustRun("conflict", "resolve", "--id", cf.ID, "--resolution", "keep_local", "--endpoint", h.endpoint, "--json")
	var cfResolved ipc.ConflictInfo
	if err := json.Unmarshal([]byte(out), &cfResolved); err != nil || cfResolved.Status != state.ConflictResolved || cfResolved.Resolution != "keep_local" {
		t.Fatalf("conflict resolve = %q (err=%v)", out, err)
	}

	// 8. activity.list with --mapping, --limit, --offset.
	if _, err := h.store.AppendActivity(context.Background(), state.ActivityEvent{MappingID: "map-1", RelPath: "a.txt", Kind: "info", Message: "event 1"}); err != nil {
		t.Fatalf("AppendActivity 1: %v", err)
	}
	if _, err := h.store.AppendActivity(context.Background(), state.ActivityEvent{MappingID: "map-1", RelPath: "b.txt", Kind: "info", Message: "event 2"}); err != nil {
		t.Fatalf("AppendActivity 2: %v", err)
	}
	out, _ = h.mustRun("activity", "list", "--mapping", "map-1", "--limit", "1", "--offset", "1", "--endpoint", h.endpoint, "--json")
	var actRes ipc.ActivityListResult
	if err := json.Unmarshal([]byte(out), &actRes); err != nil || len(actRes.Activities) != 1 {
		t.Fatalf("activity list = %q (err=%v)", out, err)
	}

	// 9. sync.trigger_scan, sync.pause_all, sync.resume_all, sync.retry_all.
	h.mustRun("sync", "scan", "--mapping", "map-1", "--endpoint", h.endpoint)
	h.mustRun("sync", "pause-all", "--endpoint", h.endpoint)
	h.mustRun("sync", "resume-all", "--endpoint", h.endpoint)
	h.mustRun("sync", "retry-all", "--endpoint", h.endpoint)

	// 10. watch --events state_changed --count 1 --json (NDJSON output).
	watchDone := make(chan struct {
		code   int
		stdout string
		stderr string
	}, 1)
	go func() {
		c, o, e := h.run("watch", "--events", "state_changed", "--count", "1", "--endpoint", h.endpoint, "--json")
		watchDone <- struct {
			code   int
			stdout string
			stderr string
		}{c, o, e}
	}()

	time.Sleep(150 * time.Millisecond)
	h.bus.PublishState("map-1", engine.StateSyncing, "")

	select {
	case res := <-watchDone:
		if res.code != 0 {
			t.Fatalf("watch exited %d, stdout=%q stderr=%q", res.code, res.stdout, res.stderr)
		}
		lines := strings.Split(strings.TrimSpace(res.stdout), "\n")
		if len(lines) != 1 {
			t.Fatalf("watch NDJSON line count = %d, want 1 (%q)", len(lines), res.stdout)
		}
		var notif ipc.Notification
		if err := json.Unmarshal([]byte(lines[0]), &notif); err != nil || notif.Method != ipc.EventStateChanged {
			t.Fatalf("watch notification = %q (err=%v)", lines[0], err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for watch event")
	}

	// Text-mode smoke check for --help and watch.
	code, helpOut, helpErr := h.run("--help")
	if code != 0 || !strings.Contains(helpOut, "Usage: syncctl") || helpErr != "" {
		t.Fatalf("--help = (%d, %q, %q)", code, helpOut, helpErr)
	}

	watchTextDone := make(chan struct {
		code   int
		stdout string
		stderr string
	}, 1)
	go func() {
		c, o, e := h.run("watch", "--events", "state_changed", "--count", "1", "--endpoint", h.endpoint)
		watchTextDone <- struct {
			code   int
			stdout string
			stderr string
		}{c, o, e}
	}()
	time.Sleep(150 * time.Millisecond)
	h.bus.PublishState("map-1", engine.StateIdle, "")
	select {
	case res := <-watchTextDone:
		if res.code != 0 || !strings.Contains(res.stdout, "event.state_changed") || !strings.Contains(res.stdout, "mapping=map-1") {
			t.Fatalf("watch text = (%d, %q, %q)", res.code, res.stdout, res.stderr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for watch text event")
	}

	// 11. mapping.delete and account.remove.
	h.mustRun("mapping", "delete", "map-1", "--endpoint", h.endpoint)
	h.mustRun("account", "remove", "--id", "acct-dav", "--endpoint", h.endpoint)

	// 12. daemon.shutdown.
	out, _ = h.mustRun("shutdown", "--endpoint", h.endpoint, "--json")
	var shutRes ipc.ShutdownResult
	if err := json.Unmarshal([]byte(out), &shutRes); err != nil || !shutRes.Stopping {
		t.Fatalf("shutdown = %q (err=%v)", out, err)
	}
	select {
	case <-h.shutdownCh:
	case <-time.After(3 * time.Second):
		t.Fatal("daemon shutdown callback was not invoked")
	}
}

func TestSyncctlUsageAndSecretSafetyErrors(t *testing.T) {
	t.Setenv("TEST_ECHO_PASS", "ultra-secret-echo-PASS-551")

	cases := []struct {
		name string
		args []string
	}{
		{name: "no args", args: nil},
		{name: "unknown command", args: []string{"bogus"}},
		{name: "unknown flag", args: []string{"status", "--nope"}},
		{name: "invalid timeout", args: []string{"--timeout", "notaduration", "status"}},
		{name: "missing endpoint value", args: []string{"--endpoint"}},
		{name: "empty endpoint flag", args: []string{"--endpoint", "", "status"}},
		{name: "empty endpoint equals", args: []string{"--endpoint=", "status"}},
		{name: "whitespace endpoint flag", args: []string{"--endpoint", "   ", "status"}},
		{name: "conflicting pass flags", args: []string{"account", "add-webdav", "--url", "https://example.com", "--pass", "p", "--pass-env", "TEST_ECHO_PASS"}},
		{name: "conflicting pass with empty pass-env", args: []string{"account", "add-webdav", "--url", "https://example.com", "--pass", "p", "--pass-env", ""}},
		{name: "empty pass-env", args: []string{"account", "add-webdav", "--url", "https://example.com", "--pass-env", ""}},
		{name: "empty bearer-env", args: []string{"account", "add-webdav", "--url", "https://example.com", "--bearer-env", ""}},
		{name: "empty client-secret-env", args: []string{"account", "start-oauth", "--provider", "drive", "--client-secret-env", ""}},
		{name: "whitespace reauth pass-env", args: []string{"account", "reauth", "--id", "a1", "--pass-env", "  "}},
		{name: "unset pass env", args: []string{"account", "add-webdav", "--url", "https://example.com", "--pass-env", "DEFINITELY_UNSET_ENV_XYZ"}},
		{name: "negative watch count", args: []string{"watch", "--count", "-1"}},
		{name: "mapping update no fields", args: []string{"mapping", "update", "--id", "m1"}},
		{name: "selective set empty without clear", args: []string{"selective", "set", "--mapping", "m1"}},
		{name: "ignore set empty without clear", args: []string{"ignore", "set", "--scope", "global"}},
		{name: "ignore set empty scope with clear", args: []string{"ignore", "set", "--scope", "", "--clear"}},
		{name: "ignore set whitespace scope with clear", args: []string{"ignore", "set", "--scope", "   ", "--clear"}},
		{name: "conflict resolve missing resolution", args: []string{"conflict", "resolve", "--id", "cf1"}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			code := Run(context.Background(), tc.args, &stdout, &stderr)
			if code != 2 {
				t.Fatalf("Run(%v) exit = %d, want 2 (stdout=%q stderr=%q)", tc.args, code, stdout.String(), stderr.String())
			}
			if strings.Contains(stdout.String()+stderr.String(), "ultra-secret-echo-PASS-551") {
				t.Fatalf("secret leaked on usage error: %q %q", stdout.String(), stderr.String())
			}
		})
	}

	// Verify RPC server error echoing a secret is scrubbed client-side and returns exit 1.
	endpoint := filepath.Join(t.TempDir(), "echo.sock")
	if os.PathSeparator == '\\' {
		endpoint = `\\.\pipe\insync-alt-cli-echo-` + uuid.NewString()
	}
	ln, err := ipc.Listen(endpoint)
	if err != nil {
		t.Fatalf("ipc.Listen: %v", err)
	}
	defer ln.Close()

	leakedSecret := "leaked-by-bad-server-999"
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		codec := ipc.NewCodec(conn)
		raw, err := codec.ReadRawFrame()
		if err != nil {
			return
		}
		var req ipc.Request
		if err := json.Unmarshal(raw, &req); err != nil {
			return
		}
		_ = codec.WriteJSON(ipc.Response{
			JSONRPC: ipc.JSONRPCVersion,
			ID:      req.ID,
			Error: &ipc.RPCError{
				Code:    ipc.CodeInternalError,
				Message: "failed with password " + leakedSecret,
			},
		})
	}()

	t.Setenv("TEST_LEAKED_SECRET", leakedSecret)
	var stdout, stderr bytes.Buffer
	code := Run(context.Background(), []string{
		"account", "add-webdav",
		"--url", "https://example.com/dav",
		"--pass-env", "TEST_LEAKED_SECRET",
		"--endpoint", endpoint,
	}, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if strings.Contains(stdout.String()+stderr.String(), leakedSecret) {
		t.Fatalf("secret was not scrubbed from stderr/stdout: stdout=%q stderr=%q", stdout.String(), stderr.String())
	}

	// Verify explicit empty flags emit descriptive stderr errors.
	var eOut, eErr bytes.Buffer
	if code := Run(context.Background(), []string{"--endpoint=", "status"}, &eOut, &eErr); code != 2 || !strings.Contains(eErr.String(), "--endpoint cannot be empty") {
		t.Fatalf("empty endpoint = (%d, %q, %q)", code, eOut.String(), eErr.String())
	}
	eOut.Reset()
	eErr.Reset()
	if code := Run(context.Background(), []string{"account", "add-webdav", "--url", "https://example.com", "--pass-env", ""}, &eOut, &eErr); code != 2 || !strings.Contains(eErr.String(), "--pass-env cannot be empty") {
		t.Fatalf("empty pass-env = (%d, %q, %q)", code, eOut.String(), eErr.String())
	}

	// Verify callback URL extraction and URL-encoded secret scrubbing on complete-oauth & add-webdav.
	t.Run("scrub oauth callback and url-encoded secrets", func(t *testing.T) {
		ep := filepath.Join(t.TempDir(), "oauth-echo.sock")
		if os.PathSeparator == '\\' {
			ep = `\\.\pipe\insync-alt-cli-oauth-echo-` + uuid.NewString()
		}
		l, err := ipc.Listen(ep)
		if err != nil {
			t.Fatalf("ipc.Listen: %v", err)
		}
		defer l.Close()

		rawCode := "MY_RAW_CODE+/=987"
		rawState := "MY_STATE&foo=bar"
		specialPass := "p@ss word/+=secret&1"
		callbackURL := "http://127.0.0.1:53682/?code=" + url.QueryEscape(rawCode) + "&state=" + url.QueryEscape(rawState)

		go func() {
			for i := 0; i < 2; i++ {
				conn, err := l.Accept()
				if err != nil {
					return
				}
				codec := ipc.NewCodec(conn)
				raw, err := codec.ReadRawFrame()
				if err == nil {
					var req ipc.Request
					if json.Unmarshal(raw, &req) == nil {
						msg := "echo raw=" + rawCode + " enc=" + url.QueryEscape(rawCode) + " state=" + rawState
						if req.Method == ipc.MethodAccountAddWebDAV {
							msg = "echo query_enc=" + url.QueryEscape(specialPass) + " path_enc=" + url.PathEscape(specialPass)
						}
						_ = codec.WriteJSON(ipc.Response{
							JSONRPC: ipc.JSONRPCVersion,
							ID:      req.ID,
							Error:   &ipc.RPCError{Code: ipc.CodeInternalError, Message: msg},
						})
					}
				}
				_ = conn.Close()
			}
		}()

		var outBuf, errBuf bytes.Buffer
		code := Run(context.Background(), []string{
			"account", "complete-oauth",
			"--session", "sess-1",
			"--code", callbackURL,
			"--endpoint", ep,
		}, &outBuf, &errBuf)
		if code != 1 {
			t.Fatalf("complete-oauth exit = %d, want 1", code)
		}
		errStr := errBuf.String()
		if !strings.Contains(errStr, "[REDACTED]") {
			t.Fatalf("expected [REDACTED] in stderr, got %q", errStr)
		}
		for _, forbidden := range []string{rawCode, url.QueryEscape(rawCode), rawState, url.QueryEscape(rawState), callbackURL} {
			if strings.Contains(outBuf.String()+errStr, forbidden) {
				t.Fatalf("OAuth secret %q leaked: stdout=%q stderr=%q", forbidden, outBuf.String(), errStr)
			}
		}

		t.Setenv("TEST_SPECIAL_PASS", specialPass)
		outBuf.Reset()
		errBuf.Reset()
		code = Run(context.Background(), []string{
			"account", "add-webdav",
			"--url", "https://example.com/dav",
			"--pass-env", "TEST_SPECIAL_PASS",
			"--endpoint", ep,
		}, &outBuf, &errBuf)
		if code != 1 {
			t.Fatalf("add-webdav exit = %d, want 1", code)
		}
		if !strings.Contains(errBuf.String(), "[REDACTED]") ||
			strings.Contains(outBuf.String()+errBuf.String(), url.QueryEscape(specialPass)) ||
			strings.Contains(outBuf.String()+errBuf.String(), url.PathEscape(specialPass)) ||
			strings.Contains(outBuf.String()+errBuf.String(), specialPass) {
			t.Fatalf("URL-encoded password leaked or not redacted: stdout=%q stderr=%q", outBuf.String(), errBuf.String())
		}
	})

	// Verify watch --count 0 exits 1 with stderr error when server disconnects unexpectedly.
	t.Run("watch unexpected disconnect exits 1", func(t *testing.T) {
		ep := filepath.Join(t.TempDir(), "watch-drop.sock")
		if os.PathSeparator == '\\' {
			ep = `\\.\pipe\insync-alt-cli-watch-drop-` + uuid.NewString()
		}
		l, err := ipc.Listen(ep)
		if err != nil {
			t.Fatalf("ipc.Listen: %v", err)
		}
		defer l.Close()

		go func() {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			codec := ipc.NewCodec(conn)
			raw, err := codec.ReadRawFrame()
			if err == nil {
				var req ipc.Request
				if json.Unmarshal(raw, &req) == nil {
					resBytes, _ := json.Marshal(ipc.SubscribeResult{Subscribed: true, Events: []string{ipc.EventStateChanged}})
					_ = codec.WriteJSON(ipc.Response{
						JSONRPC: ipc.JSONRPCVersion,
						ID:      req.ID,
						Result:  resBytes,
					})
				}
			}
			_ = conn.Close()
		}()

		var outBuf, errBuf bytes.Buffer
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		code := Run(ctx, []string{"watch", "--count", "0", "--endpoint", ep}, &outBuf, &errBuf)
		if code != 1 {
			t.Fatalf("watch disconnect exit = %d, want 1 (stdout=%q stderr=%q)", code, outBuf.String(), errBuf.String())
		}
		if !strings.Contains(errBuf.String(), "closed unexpectedly") {
			t.Fatalf("watch disconnect stderr missing message: %q", errBuf.String())
		}
	})
}

type recordedRPCRequest struct {
	Method string
	Params json.RawMessage
}

func startSpyRPCServer(t *testing.T, handler func(req ipc.Request) (any, *ipc.RPCError)) (string, *[]recordedRPCRequest, *sync.Mutex) {
	t.Helper()
	ep := filepath.Join(t.TempDir(), "spy.sock")
	if os.PathSeparator == '\\' {
		ep = `\\.\pipe\insync-alt-cli-spy-` + uuid.NewString()
	}
	ln, err := ipc.Listen(ep)
	if err != nil {
		t.Fatalf("ipc.Listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	var mu sync.Mutex
	var calls []recordedRPCRequest

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				codec := ipc.NewCodec(conn)
				for {
					raw, err := codec.ReadRawFrame()
					if err != nil {
						return
					}
					var req ipc.Request
					if err := json.Unmarshal(raw, &req); err != nil {
						return
					}
					mu.Lock()
					calls = append(calls, recordedRPCRequest{
						Method: req.Method,
						Params: append(json.RawMessage(nil), req.Params...),
					})
					mu.Unlock()

					res, rpcErr := handler(req)
					if rpcErr != nil {
						_ = codec.WriteJSON(ipc.Response{
							JSONRPC: ipc.JSONRPCVersion,
							ID:      req.ID,
							Error:   rpcErr,
						})
						continue
					}
					rawRes, err := json.Marshal(res)
					if err != nil {
						_ = codec.WriteJSON(ipc.Response{
							JSONRPC: ipc.JSONRPCVersion,
							ID:      req.ID,
							Error:   &ipc.RPCError{Code: ipc.CodeInternalError, Message: err.Error()},
						})
						continue
					}
					_ = codec.WriteJSON(ipc.Response{
						JSONRPC: ipc.JSONRPCVersion,
						ID:      req.ID,
						Result:  rawRes,
					})
				}
			}()
		}
	}()

	return ep, &calls, &mu
}

func runCLI(args ...string) (int, string, string) {
	var stdout, stderr bytes.Buffer
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	code := Run(ctx, args, &stdout, &stderr)
	return code, stdout.String(), stderr.String()
}

func TestSyncctlRemoteDrivesAndSites(t *testing.T) {
	ep, calls, mu := startSpyRPCServer(t, func(req ipc.Request) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodRemoteListDrives:
			return ipc.RemoteListDrivesResult{
				Drives: []ipc.RemoteDriveInfo{
					{
						ID:        "",
						DriveType: "",
						Name:      "Personal",
						IsDefault: true,
					},
					{
						ID:        "drv-shared-1",
						DriveType: "documentLibrary",
						RootID:    "root-node-7",
						Name:      "Project Docs",
						WebURL:    "https://contoso.sharepoint.com/sites/eng/Docs",
						Owner:     "Alice",
						ReadOnly:  true,
						IsShared:  true,
					},
				},
			}, nil
		case ipc.MethodRemoteSearchSites:
			return ipc.RemoteSearchSitesResult{
				Sites: []ipc.RemoteSiteInfo{
					{
						ID:     "site-eng",
						Name:   "Engineering Hub",
						WebURL: "https://contoso.sharepoint.com/sites/eng",
					},
				},
			}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: "unexpected method " + req.Method}
		}
	})

	// Missing required flags must return exit code 2 without issuing RPCs.
	for _, args := range [][]string{
		{"remote"},
		{"remote", "unknown"},
		{"remote", "drives"},
		{"remote", "drives", "--account", "   "},
		{"remote", "drives", "--account", "a1", "extra"},
		{"remote", "sites"},
		{"remote", "sites", "--account", "a1"},
		{"remote", "sites", "--query", "eng"},
		{"remote", "sites", "--account", "a1", "--query", "   "},
		{"remote", "sites", "--account", "a1", "--query", "eng", "extra"},
	} {
		code, out, errOut := runCLI(args...)
		if code != 2 {
			t.Fatalf("Run(%v) exit = %d, want 2 (stdout=%q stderr=%q)", args, code, out, errOut)
		}
	}
	mu.Lock()
	if len(*calls) != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 RPC calls on usage errors, got %+v", *calls)
	}
	mu.Unlock()

	// remote drives table mode + --site-id
	code, out, errOut := runCLI("remote", "drives", "--account", "acct-1", "--site-id", "site-eng", "--endpoint", ep)
	if code != 0 {
		t.Fatalf("remote drives table failed (%d): stdout=%q stderr=%q", code, out, errOut)
	}
	for _, want := range []string{"ID", "TYPE", "ROOT_ID", "NAME", "OWNER", "READ_ONLY", "Personal", "drv-shared-1", "documentLibrary", "root-node-7", "Project Docs", "Alice", "true"} {
		if !strings.Contains(out, want) {
			t.Fatalf("remote drives table missing %q:\n%s", want, out)
		}
	}

	// remote drives --json
	code, out, errOut = runCLI("remote", "drives", "--account", "acct-1", "--endpoint", ep, "--json")
	if code != 0 {
		t.Fatalf("remote drives json failed (%d): stdout=%q stderr=%q", code, out, errOut)
	}
	var drivesRes ipc.RemoteListDrivesResult
	if err := json.Unmarshal([]byte(out), &drivesRes); err != nil || len(drivesRes.Drives) != 2 || drivesRes.Drives[1].RootID != "root-node-7" {
		t.Fatalf("remote drives json unexpected: %q (err=%v)", out, err)
	}

	// remote sites table mode
	code, out, errOut = runCLI("remote", "sites", "--account", "acct-1", "--query", "eng", "--endpoint", ep)
	if code != 0 {
		t.Fatalf("remote sites table failed (%d): stdout=%q stderr=%q", code, out, errOut)
	}
	for _, want := range []string{"ID", "NAME", "WEB_URL", "site-eng", "Engineering Hub", "https://contoso.sharepoint.com/sites/eng"} {
		if !strings.Contains(out, want) {
			t.Fatalf("remote sites table missing %q:\n%s", want, out)
		}
	}

	// remote sites --json
	code, out, errOut = runCLI("remote", "sites", "--account", "acct-1", "--query", "eng", "--endpoint", ep, "--json")
	if code != 0 {
		t.Fatalf("remote sites json failed (%d): stdout=%q stderr=%q", code, out, errOut)
	}
	var sitesRes ipc.RemoteSearchSitesResult
	if err := json.Unmarshal([]byte(out), &sitesRes); err != nil || len(sitesRes.Sites) != 1 || sitesRes.Sites[0].ID != "site-eng" {
		t.Fatalf("remote sites json unexpected: %q (err=%v)", out, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(*calls) != 4 {
		t.Fatalf("expected 4 RPC calls, got %d: %+v", len(*calls), *calls)
	}
	var p0 ipc.RemoteListDrivesParams
	if err := json.Unmarshal((*calls)[0].Params, &p0); err != nil || p0.AccountID != "acct-1" || p0.SiteID != "site-eng" {
		t.Fatalf("call 0 params = %s (err=%v)", string((*calls)[0].Params), err)
	}
	var p1 ipc.RemoteListDrivesParams
	if err := json.Unmarshal((*calls)[1].Params, &p1); err != nil || p1.AccountID != "acct-1" || p1.SiteID != "" {
		t.Fatalf("call 1 params = %s (err=%v)", string((*calls)[1].Params), err)
	}
	var p2 ipc.RemoteSearchSitesParams
	if err := json.Unmarshal((*calls)[2].Params, &p2); err != nil || p2.AccountID != "acct-1" || p2.Query != "eng" {
		t.Fatalf("call 2 params = %s (err=%v)", string((*calls)[2].Params), err)
	}

	// End-to-end verification against real rpc.Server + DriveDiscoverer via cliHarness.
	h := newCLIHarness(t)
	dav := newTestDAVServer(t, "alice", "disc-pass")
	t.Setenv("TEST_DISC_PASS", "disc-pass")
	h.mustRun("account", "add-webdav", "--id", "acct-disc", "--url", dav.server.URL, "--user", "alice", "--pass-env", "TEST_DISC_PASS", "--endpoint", h.endpoint)

	h.discoverer.mu.Lock()
	h.discoverer.drives = []backend.RemoteDrive{
		{ID: "", DriveType: "", Name: "My DAV", IsDefault: true},
		{ID: "", DriveType: "shared_with_me", Name: "Shared with me", IsShared: true},
	}
	h.discoverer.sites = []backend.RemoteSite{
		{ID: "site-e2e", Name: "E2E Site", WebURL: "https://example.com/sites/e2e"},
	}
	h.discoverer.mu.Unlock()

	e2eDrives, _ := h.mustRun("remote", "drives", "--account", "acct-disc", "--endpoint", h.endpoint, "--json")
	var e2eDrivesRes ipc.RemoteListDrivesResult
	if err := json.Unmarshal([]byte(e2eDrives), &e2eDrivesRes); err != nil || len(e2eDrivesRes.Drives) != 2 || e2eDrivesRes.Drives[1].DriveType != "shared_with_me" {
		t.Fatalf("e2e remote drives = %q (err=%v)", e2eDrives, err)
	}

	e2eSites, _ := h.mustRun("remote", "sites", "--account", "acct-disc", "--query", "e2e", "--endpoint", h.endpoint, "--json")
	var e2eSitesRes ipc.RemoteSearchSitesResult
	if err := json.Unmarshal([]byte(e2eSites), &e2eSitesRes); err != nil || len(e2eSitesRes.Sites) != 1 || e2eSitesRes.Sites[0].ID != "site-e2e" {
		t.Fatalf("e2e remote sites = %q (err=%v)", e2eSites, err)
	}
}

func TestSyncctlRemoteListTreeExtended(t *testing.T) {
	modTS := time.Date(2026, 12, 20, 8, 30, 0, 0, time.UTC)
	ep, calls, mu := startSpyRPCServer(t, func(req ipc.Request) (any, *ipc.RPCError) {
		if req.Method != ipc.MethodRemoteListTree {
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: "unexpected method " + req.Method}
		}
		return ipc.RemoteListTreeResult{
			Entries: []ipc.RemoteTreeEntry{
				{
					RelPath:   "SharedFolder",
					RemoteID:  "rid-folder",
					IsDir:     true,
					Size:      0,
					ModTime:   &modTS,
					ReadOnly:  true,
					Owner:     "Alice",
					DriveID:   "drv-sharer-1",
					DriveType: "shared_folder",
					RootID:    "root-folder-42",
				},
				{
					RelPath:  "note.pdf",
					RemoteID: "rid-file",
					IsDir:    false,
					Size:     2048,
					ModTime:  &modTS,
					ReadOnly: false,
					Owner:    "Bob",
				},
			},
		}, nil
	})

	// Text mode renders ReadOnly and Owner cleanly alongside Type, Size, Path.
	code, out, errOut := runCLI(
		"remote", "ls",
		"--account", "acct-1",
		"--remote-drive-id", "drv-1",
		"--remote-drive-type", "shared_with_me",
		"--remote-root-id", "root-99",
		"--path", "sub",
		"--recursive",
		"--endpoint", ep,
	)
	if code != 0 {
		t.Fatalf("remote ls text failed (%d): stdout=%q stderr=%q", code, out, errOut)
	}
	for _, want := range []string{"TYPE", "SIZE", "READ_ONLY", "OWNER", "PATH", "dir", "true", "Alice", "SharedFolder", "file", "2048", "false", "Bob", "note.pdf"} {
		if !strings.Contains(out, want) {
			t.Fatalf("remote ls text missing %q:\n%s", want, out)
		}
	}

	// JSON mode preserves full RemoteTreeEntry metadata.
	code, out, errOut = runCLI(
		"remote", "ls",
		"--account", "acct-1",
		"--remote-drive-type", "shared_with_me",
		"--remote-root-id", "root-99",
		"--endpoint", ep,
		"--json",
	)
	if code != 0 {
		t.Fatalf("remote ls json failed (%d): stdout=%q stderr=%q", code, out, errOut)
	}
	var treeRes ipc.RemoteListTreeResult
	if err := json.Unmarshal([]byte(out), &treeRes); err != nil || len(treeRes.Entries) != 2 {
		t.Fatalf("remote ls json unexpected: %q (err=%v)", out, err)
	}
	if !treeRes.Entries[0].ReadOnly ||
		treeRes.Entries[0].Owner != "Alice" ||
		treeRes.Entries[0].DriveID != "drv-sharer-1" ||
		treeRes.Entries[0].DriveType != "shared_folder" ||
		treeRes.Entries[0].RootID != "root-folder-42" {
		t.Fatalf("remote ls json lost extended entry fields: %+v", treeRes.Entries[0])
	}

	mu.Lock()
	defer mu.Unlock()
	if len(*calls) != 2 {
		t.Fatalf("expected 2 RPC calls, got %d", len(*calls))
	}
	var params ipc.RemoteListTreeParams
	if err := json.Unmarshal((*calls)[0].Params, &params); err != nil {
		t.Fatalf("unmarshal RemoteListTreeParams: %v", err)
	}
	if params.AccountID != "acct-1" ||
		params.RemoteDriveID != "drv-1" ||
		params.RemoteDriveType != "shared_with_me" ||
		params.RemoteRootID != "root-99" ||
		params.Path != "sub" ||
		!params.Recursive {
		t.Fatalf("unexpected RemoteListTreeParams sent: %+v", params)
	}
}

func TestSyncctlMappingCreateDownloadAndSelectiveRules(t *testing.T) {
	// Part 1: Verify exact wire payload for mapping create with download + selective rules.
	ep, calls, mu := startSpyRPCServer(t, func(req ipc.Request) (any, *ipc.RPCError) {
		if req.Method != ipc.MethodMappingCreate {
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: "unexpected method " + req.Method}
		}
		var p ipc.MappingCreateParams
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: err.Error()}
		}
		return ipc.MappingInfo{
			ID:                  "map-dl-1",
			AccountID:           p.AccountID,
			RemoteDriveID:       p.RemoteDriveID,
			RemoteDriveType:     p.RemoteDriveType,
			RemoteRootID:        p.RemoteRootID,
			LocalRoot:           p.LocalRoot,
			RemoteRoot:          p.RemoteRoot,
			Mode:                p.Mode,
			DownloadDeleteLocal: p.DownloadDeleteLocal,
			SelectiveDefault:    p.SelectiveDefault,
			Status:              state.StatusIdle,
		}, nil
	})

	localDir := filepath.Join(t.TempDir(), "dl-sync")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	code, out, errOut := runCLI(
		"mapping", "create",
		"--account", "acct-1",
		"--local", localDir,
		"--remote", "SharedSpace",
		"--remote-drive-type", "shared_folder",
		"--remote-root-id", "r1",
		"--mode", "download",
		"--download-delete-local",
		"--selective-default", "exclude",
		"--include", "a.pdf",
		"--include-auto", "TeamA",
		"--exclude", "TeamA/tmp",
		"--endpoint", ep,
	)
	if code != 0 {
		t.Fatalf("mapping create failed (%d): stdout=%q stderr=%q", code, out, errOut)
	}
	for _, want := range []string{"DL_DEL_LOCAL", "map-dl-1", "download", "exclude", "true", "shared_folder", "root=r1", "SharedSpace"} {
		if !strings.Contains(out, want) {
			t.Fatalf("mapping create text output missing %q:\n%s", want, out)
		}
	}

	mu.Lock()
	if len(*calls) != 1 {
		mu.Unlock()
		t.Fatalf("expected 1 RPC call, got %d", len(*calls))
	}
	var gotParams ipc.MappingCreateParams
	if err := json.Unmarshal((*calls)[0].Params, &gotParams); err != nil {
		mu.Unlock()
		t.Fatalf("unmarshal MappingCreateParams: %v", err)
	}
	mu.Unlock()

	if gotParams.Mode != state.ModeDownload ||
		!gotParams.DownloadDeleteLocal ||
		gotParams.SelectiveDefault != state.SelectiveDefaultExclude ||
		gotParams.RemoteDriveType != "shared_folder" ||
		gotParams.RemoteRootID != "r1" {
		t.Fatalf("unexpected MappingCreateParams: %+v", gotParams)
	}
	wantRules := []ipc.SelectiveRuleDTO{
		{RelPath: "a.pdf", Rule: "include", AutoSyncNewChildren: false},
		{RelPath: "TeamA", Rule: "include", AutoSyncNewChildren: true},
		{RelPath: "TeamA/tmp", Rule: "exclude", AutoSyncNewChildren: false},
	}
	if !reflect.DeepEqual(gotParams.InitialSelectiveRules, wantRules) {
		t.Fatalf("InitialSelectiveRules = %+v, want %+v", gotParams.InitialSelectiveRules, wantRules)
	}

	// Part 2: End-to-end via cliHarness + WebDAV verifying rules persisted & selective get works.
	h := newCLIHarness(t)
	dav := newTestDAVServer(t, "alice", "dl-pass")
	dav.writeFile(t, "space/a.pdf", []byte("doc-a"))
	dav.writeFile(t, "space/TeamA/keep.txt", []byte("team-a"))
	dav.writeFile(t, "space/TeamA/tmp/skip.txt", []byte("tmp-skip"))
	dav.writeFile(t, "space/ignored.bin", []byte("must-not-sync"))

	t.Setenv("TEST_DL_PASS", "dl-pass")
	h.mustRun("account", "add-webdav", "--id", "acct-dl", "--url", dav.server.URL, "--user", "alice", "--pass-env", "TEST_DL_PASS", "--endpoint", h.endpoint)

	e2eDir := filepath.Join(t.TempDir(), "e2e-dl")
	if err := os.MkdirAll(e2eDir, 0o755); err != nil {
		t.Fatalf("MkdirAll e2eDir: %v", err)
	}
	createJSON, _ := h.mustRun(
		"mapping", "create",
		"--id", "map-e2e-dl",
		"--account", "acct-dl",
		"--local", e2eDir,
		"--remote", "space",
		"--mode", "download",
		"--download-delete-local",
		"--selective-default", "exclude",
		"--remote-root-id", "r1",
		"--include", "a.pdf",
		"--include-auto", "TeamA",
		"--exclude", "TeamA/tmp",
		"--endpoint", h.endpoint,
		"--json",
	)
	var createdInfo ipc.MappingInfo
	if err := json.Unmarshal([]byte(createJSON), &createdInfo); err != nil {
		t.Fatalf("unmarshal e2e created mapping: %v (%q)", err, createJSON)
	}
	if createdInfo.Mode != state.ModeDownload || !createdInfo.DownloadDeleteLocal || createdInfo.SelectiveDefault != state.SelectiveDefaultExclude || createdInfo.RemoteRootID != "r1" {
		t.Fatalf("unexpected createdInfo: %+v", createdInfo)
	}

	selJSON, _ := h.mustRun("selective", "get", "--mapping", "map-e2e-dl", "--endpoint", h.endpoint, "--json")
	var selRes ipc.SelectiveSyncGetResult
	if err := json.Unmarshal([]byte(selJSON), &selRes); err != nil || len(selRes.Rules) != 3 {
		t.Fatalf("selective get = %q (err=%v)", selJSON, err)
	}

	h.mustRun("sync", "scan", "--mapping", "map-e2e-dl", "--endpoint", h.endpoint)
	if data, err := os.ReadFile(filepath.Join(e2eDir, "a.pdf")); err != nil || string(data) != "doc-a" {
		t.Fatalf("expected a.pdf downloaded, got (%q, %v)", string(data), err)
	}
	if data, err := os.ReadFile(filepath.Join(e2eDir, "TeamA", "keep.txt")); err != nil || string(data) != "team-a" {
		t.Fatalf("expected TeamA/keep.txt downloaded, got (%q, %v)", string(data), err)
	}
	for _, skipped := range []string{filepath.Join(e2eDir, "TeamA", "tmp", "skip.txt"), filepath.Join(e2eDir, "ignored.bin")} {
		if _, err := os.Stat(skipped); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s must not be downloaded, stat err=%v", skipped, err)
		}
	}

	// End-to-end atomic mapping update: replace rules and clear rules.
	updJSON, _ := h.mustRun(
		"mapping", "update",
		"--id", "map-e2e-dl",
		"--selective-default", "exclude",
		"--include", "a.pdf",
		"--endpoint", h.endpoint,
		"--json",
	)
	var updInfo ipc.MappingInfo
	if err := json.Unmarshal([]byte(updJSON), &updInfo); err != nil || updInfo.SelectiveDefault != state.SelectiveDefaultExclude {
		t.Fatalf("e2e mapping update = %q (err=%v)", updJSON, err)
	}
	selAfterUpd, _ := h.mustRun("selective", "get", "--mapping", "map-e2e-dl", "--endpoint", h.endpoint, "--json")
	var selUpdRes ipc.SelectiveSyncGetResult
	if err := json.Unmarshal([]byte(selAfterUpd), &selUpdRes); err != nil || len(selUpdRes.Rules) != 1 || selUpdRes.Rules[0].RelPath != "a.pdf" {
		t.Fatalf("selective get after update = %q (err=%v)", selAfterUpd, err)
	}
	h.mustRun("mapping", "update", "--id", "map-e2e-dl", "--clear-rules", "--endpoint", h.endpoint)
	selAfterClear, _ := h.mustRun("selective", "get", "--mapping", "map-e2e-dl", "--endpoint", h.endpoint, "--json")
	var selClearRes ipc.SelectiveSyncGetResult
	if err := json.Unmarshal([]byte(selAfterClear), &selClearRes); err != nil || len(selClearRes.Rules) != 0 {
		t.Fatalf("selective get after --clear-rules = %q (err=%v)", selAfterClear, err)
	}
}

func TestSyncctlMappingUpdateSelectiveAndDownloadFlags(t *testing.T) {
	ep, calls, mu := startSpyRPCServer(t, func(req ipc.Request) (any, *ipc.RPCError) {
		if req.Method != ipc.MethodMappingUpdate {
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: "unexpected method " + req.Method}
		}
		var p ipc.MappingUpdateParams
		if err := json.Unmarshal(req.Params, &p); err != nil {
			return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: err.Error()}
		}
		return ipc.MappingInfo{
			ID:               p.MappingID,
			AccountID:        "acct-1",
			LocalRoot:        "/tmp/sync",
			Mode:             state.ModeDownload,
			SelectiveDefault: state.SelectiveDefaultExclude,
			Status:           state.StatusIdle,
		}, nil
	})

	// 1. Combining --clear-rules with any rule flag must return exit code 2 without RPC calls.
	for _, args := range [][]string{
		{"mapping", "update", "--id", "m1", "--clear-rules", "--include", "a.pdf", "--endpoint", ep},
		{"mapping", "update", "--id", "m1", "--clear-rules", "--include-auto", "TeamA", "--endpoint", ep},
		{"mapping", "update", "--id", "m1", "--clear-rules", "--exclude", "tmp", "--endpoint", ep},
		{"mapping", "update", "--id", "m1", "--selective-default", "", "--endpoint", ep},
	} {
		code, out, errOut := runCLI(args...)
		if code != 2 {
			t.Fatalf("Run(%v) exit = %d, want 2 (stdout=%q stderr=%q)", args, code, out, errOut)
		}
	}
	mu.Lock()
	if len(*calls) != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 RPC calls on invalid mapping update flags, got %+v", *calls)
	}
	mu.Unlock()

	// 2. Updating without rule flags keeps SelectiveRules == nil (key omitted on wire).
	code, out, errOut := runCLI("mapping", "update", "--id", "m1", "--poll-interval", "90", "--download-delete-local=false", "--endpoint", ep)
	if code != 0 {
		t.Fatalf("mapping update no-rules failed (%d): stdout=%q stderr=%q", code, out, errOut)
	}

	// 3. Updating with --selective-default exclude --include a.pdf --include-auto b sets SelectiveRules accurately.
	code, out, errOut = runCLI(
		"mapping", "update",
		"--id", "m1",
		"--remote-root-id", "r2",
		"--download-delete-local",
		"--selective-default", "exclude",
		"--include", "a.pdf",
		"--include-auto", "b",
		"--endpoint", ep,
	)
	if code != 0 {
		t.Fatalf("mapping update with rules failed (%d): stdout=%q stderr=%q", code, out, errOut)
	}

	// 4. Updating with --clear-rules sets SelectiveRules to non-nil empty slice (&[]ipc.SelectiveRuleDTO{}).
	code, out, errOut = runCLI("mapping", "update", "--id", "m1", "--clear-rules", "--endpoint", ep)
	if code != 0 {
		t.Fatalf("mapping update --clear-rules failed (%d): stdout=%q stderr=%q", code, out, errOut)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(*calls) != 3 {
		t.Fatalf("expected 3 RPC calls, got %d", len(*calls))
	}

	// Check call 0 (no rule flags).
	var raw0 map[string]json.RawMessage
	if err := json.Unmarshal((*calls)[0].Params, &raw0); err != nil {
		t.Fatalf("unmarshal raw0: %v", err)
	}
	if _, exists := raw0["selective_rules"]; exists {
		t.Fatalf("call 0 unexpectedly sent selective_rules: %s", string((*calls)[0].Params))
	}
	var p0 ipc.MappingUpdateParams
	if err := json.Unmarshal((*calls)[0].Params, &p0); err != nil {
		t.Fatalf("unmarshal p0: %v", err)
	}
	if p0.SelectiveRules != nil || p0.PollIntervalSec == nil || *p0.PollIntervalSec != 90 || p0.DownloadDeleteLocal == nil || *p0.DownloadDeleteLocal {
		t.Fatalf("unexpected call 0 params: %+v", p0)
	}

	// Check call 1 (rules + selective-default + remote-root-id + download-delete-local).
	var p1 ipc.MappingUpdateParams
	if err := json.Unmarshal((*calls)[1].Params, &p1); err != nil {
		t.Fatalf("unmarshal p1: %v", err)
	}
	wantRules1 := []ipc.SelectiveRuleDTO{
		{RelPath: "a.pdf", Rule: "include", AutoSyncNewChildren: false},
		{RelPath: "b", Rule: "include", AutoSyncNewChildren: true},
	}
	if p1.RemoteRootID == nil || *p1.RemoteRootID != "r2" ||
		p1.DownloadDeleteLocal == nil || !*p1.DownloadDeleteLocal ||
		p1.SelectiveDefault == nil || *p1.SelectiveDefault != "exclude" ||
		p1.SelectiveRules == nil || !reflect.DeepEqual(*p1.SelectiveRules, wantRules1) {
		t.Fatalf("unexpected call 1 params: %+v", p1)
	}

	// Check call 2 (--clear-rules).
	var raw2 map[string]json.RawMessage
	if err := json.Unmarshal((*calls)[2].Params, &raw2); err != nil {
		t.Fatalf("unmarshal raw2: %v", err)
	}
	val, exists := raw2["selective_rules"]
	if !exists || string(val) != "[]" {
		t.Fatalf("call 2 expected selective_rules=[], got exists=%v val=%s (full=%s)", exists, string(val), string((*calls)[2].Params))
	}
	var p2 ipc.MappingUpdateParams
	if err := json.Unmarshal((*calls)[2].Params, &p2); err != nil {
		t.Fatalf("unmarshal p2: %v", err)
	}
	if p2.SelectiveRules == nil || len(*p2.SelectiveRules) != 0 {
		t.Fatalf("call 2 expected non-nil empty SelectiveRules, got %+v", p2.SelectiveRules)
	}

	// Verify --help includes new commands and flags.
	code, helpOut, helpErr := runCLI("--help")
	if code != 0 || helpErr != "" {
		t.Fatalf("--help failed (%d): %q", code, helpErr)
	}
	for _, want := range []string{"remote drives", "remote sites", "--remote-drive-type", "--remote-root-id", "download", "--download-delete-local", "--selective-default", "--clear-rules"} {
		if !strings.Contains(helpOut, want) {
			t.Fatalf("--help missing %q:\n%s", want, helpOut)
		}
	}
}
