package rpc_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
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
	"insync-alt/tests/mockdrive"
)

type stubDriveDiscoverer struct {
	mu            sync.Mutex
	drives        []backend.RemoteDrive
	sites         []backend.RemoteSite
	listErr       error
	searchErr     error
	listDrivesFn  func(ctx context.Context, account state.Account, siteID string) ([]backend.RemoteDrive, error)
	searchSitesFn func(ctx context.Context, account state.Account, query string) ([]backend.RemoteSite, error)
	listCalls     []struct {
		accountID string
		siteID    string
	}
	searchCalls []struct {
		accountID string
		query     string
	}
}

func (s *stubDriveDiscoverer) ListDrives(ctx context.Context, account state.Account, siteID string) ([]backend.RemoteDrive, error) {
	s.mu.Lock()
	s.listCalls = append(s.listCalls, struct {
		accountID string
		siteID    string
	}{accountID: account.ID, siteID: siteID})
	fn := s.listDrivesFn
	err := s.listErr
	drives := append([]backend.RemoteDrive(nil), s.drives...)
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, account, siteID)
	}
	if err != nil {
		return nil, err
	}
	return drives, nil
}

func (s *stubDriveDiscoverer) SearchSites(ctx context.Context, account state.Account, query string) ([]backend.RemoteSite, error) {
	s.mu.Lock()
	s.searchCalls = append(s.searchCalls, struct {
		accountID string
		query     string
	}{accountID: account.ID, query: query})
	fn := s.searchSitesFn
	err := s.searchErr
	sites := append([]backend.RemoteSite(nil), s.sites...)
	s.mu.Unlock()
	if fn != nil {
		return fn(ctx, account, query)
	}
	if err != nil {
		return nil, err
	}
	return sites, nil
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type testDAVServer struct {
	server *httptest.Server
	fs     webdav.FileSystem

	mu       sync.Mutex
	user     string
	pass     string
	force401 bool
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
		wantUser, wantPass, force401 := ds.user, ds.pass, ds.force401
		ds.mu.Unlock()

		u, p, ok := r.BasicAuth()
		if force401 || !ok || u != wantUser || p != wantPass {
			w.Header().Set("WWW-Authenticate", `Basic realm="rpc-test"`)
			http.Error(w, "unauthorized for "+wantPass, http.StatusUnauthorized)
			return
		}
		dav.ServeHTTP(w, r)
	}))
	t.Cleanup(ds.server.Close)
	return ds
}

func (ds *testDAVServer) setForce401(v bool) {
	ds.mu.Lock()
	defer ds.mu.Unlock()
	ds.force401 = v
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

func (ds *testDAVServer) readFile(relPath string) ([]byte, bool) {
	ctx := context.Background()
	p := "/" + strings.TrimPrefix(relPath, "/")
	f, err := ds.fs.OpenFile(ctx, p, os.O_RDONLY, 0)
	if err != nil {
		return nil, false
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		return nil, false
	}
	return data, true
}

type rpcHarness struct {
	t            *testing.T
	dataDir      string
	endpoint     string
	store        *state.Store
	vault        *credentials.Vault
	mgr          *rcloneadapter.Manager
	discoverer   *stubDriveDiscoverer
	oauthSvc     *rcloneadapter.OAuthService
	bus          *engine.ProgressBus
	coord        *engine.Coordinator
	srv          *rpc.Server
	logBuf       *lockedBuffer
	invalidated  sync.Map
	invalidCount atomic.Int64
	shutdownCh   chan struct{}
	serveDone    chan error
	cancelServe  context.CancelFunc
	client       *ipc.Client
}

func newRPCHarness(t *testing.T) *rpcHarness {
	t.Helper()
	dataDir := t.TempDir()
	rcloneConf := filepath.Join(dataDir, "rclone.conf")
	t.Setenv("HOME", dataDir)
	t.Setenv("XDG_CONFIG_HOME", dataDir)
	t.Setenv("RCLONE_CONFIG", rcloneConf)

	dbPath := filepath.Join(dataDir, "state.db")
	openRes, err := state.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	store := openRes.Store

	rawKey := bytes.Repeat([]byte{0x42}, 32)
	keyEnv := "INSYNC_ALT_RPC_TEST_KEY_" + strings.ReplaceAll(uuid.NewString(), "-", "")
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
		Store:             store,
		StoreFactory:      mgr.StoreFactory(),
		ProgressBus:       bus,
		WorkerCount:       2,
		DebounceWindow:    150 * time.Millisecond,
		ReconcileInterval: 10 * time.Minute,
		Backoff: engine.BackoffPolicy{
			BaseDelay:   10 * time.Millisecond,
			MaxDelay:    50 * time.Millisecond,
			Multiplier:  2,
			JitterRatio: 0,
			MaxRetries:  1,
		},
		TolerateStartupErrors: true,
	})
	if err != nil {
		_ = store.Close()
		t.Fatalf("NewCoordinator: %v", err)
	}
	if err := coord.Start(context.Background()); err != nil {
		_ = store.Close()
		t.Fatalf("coord.Start: %v", err)
	}

	logBuf := &lockedBuffer{}
	logger := slog.New(slog.NewJSONHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	endpoint := filepath.Join(dataDir, "syncd.sock")
	if os.PathSeparator == '\\' {
		endpoint = `\\.\pipe\insync-alt-rpc-test-` + uuid.NewString()
	}

	discoverer := &stubDriveDiscoverer{
		drives: []backend.RemoteDrive{
			{ID: "", DriveType: "", Name: "Default", IsDefault: true},
			{ID: "sd-1", DriveType: "team_drive", Name: "Team Drive", WebURL: "https://example.invalid/sd-1", Owner: "Ops", ReadOnly: true, IsShared: true},
		},
		sites: []backend.RemoteSite{
			{ID: "site-1", Name: "Engineering", WebURL: "https://example.invalid/sites/eng"},
		},
	}

	h := &rpcHarness{
		t:          t,
		dataDir:    dataDir,
		endpoint:   endpoint,
		store:      store,
		vault:      vault,
		mgr:        mgr,
		discoverer: discoverer,
		oauthSvc:   oauthSvc,
		bus:        bus,
		coord:      coord,
		logBuf:     logBuf,
		shutdownCh: make(chan struct{}),
		serveDone:  make(chan error, 1),
	}
	var shutdownOnce sync.Once
	srv, err := rpc.NewServer(rpc.Options{
		Store:        store,
		Vault:        vault,
		StoreFactory: mgr.StoreFactory(),
		Discoverer:   discoverer,
		InvalidateAccount: func(accountID string) {
			h.invalidated.Store(accountID, true)
			h.invalidCount.Add(1)
			mgr.InvalidateAccount(accountID)
		},
		OAuth:       oauthSvc,
		Coordinator: coord,
		ProgressBus: bus,
		Version:     "0.3.0-test",
		DataDir:     dataDir,
		Endpoint:    endpoint,
		Logger:      logger,
		OnShutdown: func() {
			shutdownOnce.Do(func() {
				close(h.shutdownCh)
			})
		},
	})
	if err != nil {
		_ = coord.Stop(context.Background())
		_ = store.Close()
		t.Fatalf("rpc.NewServer: %v", err)
	}
	h.srv = srv

	ln, err := ipc.Listen(endpoint)
	if err != nil {
		_ = srv.Close()
		_ = coord.Stop(context.Background())
		_ = store.Close()
		t.Fatalf("ipc.Listen(%q): %v", endpoint, err)
	}

	serveCtx, cancelServe := context.WithCancel(context.Background())
	h.cancelServe = cancelServe
	go func() {
		h.serveDone <- srv.Serve(serveCtx, ln)
	}()

	dialCtx, dialCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer dialCancel()
	client, err := ipc.DialClient(dialCtx, endpoint)
	if err != nil {
		cancelServe()
		_ = srv.Close()
		_ = coord.Stop(context.Background())
		_ = store.Close()
		t.Fatalf("ipc.DialClient(%q): %v", endpoint, err)
	}
	h.client = client

	t.Cleanup(func() {
		_ = h.client.Close()
		h.cancelServe()
		_ = h.srv.Close()
		<-h.serveDone
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = h.coord.Stop(stopCtx)
		_ = h.store.Close()
		if _, statErr := os.Stat(rcloneConf); !errors.Is(statErr, os.ErrNotExist) {
			t.Errorf("rclone.conf must never be created, stat err=%v", statErr)
		}
	})
	return h
}

func (h *rpcHarness) call(method string, params any, out any) error {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return h.client.Call(ctx, method, params, out)
}

func (h *rpcHarness) mustCall(method string, params any, out any) {
	h.t.Helper()
	if err := h.call(method, params, out); err != nil {
		h.t.Fatalf("RPC %s failed: %v", method, err)
	}
}

func (h *rpcHarness) expectRPCCode(method string, params any, wantCode int) *ipc.RPCError {
	h.t.Helper()
	err := h.call(method, params, nil)
	if err == nil {
		h.t.Fatalf("RPC %s succeeded, want error code %d", method, wantCode)
	}
	var rpcErr *ipc.RPCError
	if !errors.As(err, &rpcErr) {
		h.t.Fatalf("RPC %s returned non-RPCError %T: %v", method, err, err)
	}
	if rpcErr.Code != wantCode {
		h.t.Fatalf("RPC %s error code = %d (%s), want %d", method, rpcErr.Code, rpcErr.Message, wantCode)
	}
	return rpcErr
}

func (h *rpcHarness) addWebDAVAccount(displayName, rawURL, user, pass string) ipc.AccountInfo {
	h.t.Helper()
	var res ipc.AddWebDAVResult
	h.mustCall(ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		DisplayName: displayName,
		URL:         rawURL,
		Vendor:      "other",
		User:        user,
		Password:    pass,
	}, &res)
	return res.Account
}

func newOAuthTokenServer(t *testing.T, accessToken, refreshToken string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  accessToken,
			"refresh_token": refreshToken,
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func waitForEvent(t *testing.T, ch <-chan ipc.Notification, wantMethod string, timeout time.Duration) ipc.Notification {
	t.Helper()
	deadline := time.After(timeout)
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("event channel closed waiting for %s", wantMethod)
			}
			if ev.Method == wantMethod {
				return ev
			}
		case <-deadline:
			t.Fatalf("timed out waiting for notification %s", wantMethod)
		}
	}
}

func TestRPC_DaemonPingStatusSubscribeAndShutdown(t *testing.T) {
	h := newRPCHarness(t)

	// Immediate EOF probe must succeed quietly without logging errors.
	probeConn, err := ipc.Dial(context.Background(), h.endpoint)
	if err != nil {
		t.Fatalf("probe Dial: %v", err)
	}
	_ = probeConn.Close()
	time.Sleep(50 * time.Millisecond)
	if logs := h.logBuf.String(); strings.Contains(logs, `"level":"ERROR"`) {
		t.Fatalf("immediate EOF probe logged an ERROR: %s", logs)
	}

	// daemon.ping
	var ping ipc.PingResult
	h.mustCall(ipc.MethodDaemonPing, nil, &ping)
	if !ping.OK {
		t.Fatalf("ping.OK = false, want true")
	}
	if ping.Version != "0.3.0-test" {
		t.Fatalf("ping.Version = %q, want 0.3.0-test", ping.Version)
	}
	if ping.PID != os.Getpid() {
		t.Fatalf("ping.PID = %d, want %d", ping.PID, os.Getpid())
	}
	if ping.ServerTime.IsZero() {
		t.Fatalf("ping.ServerTime is zero")
	}

	// daemon.subscribe (all 5 events)
	var subRes ipc.SubscribeResult
	h.mustCall(ipc.MethodDaemonSubscribe, ipc.SubscribeParams{}, &subRes)
	if !subRes.Subscribed || len(subRes.Events) != 5 {
		t.Fatalf("unexpected subscribe result: %+v", subRes)
	}

	// Trigger all 5 ProgressBus events and confirm each arrives over IPC.
	h.bus.PublishState("map-evt", engine.StateSyncing, "")
	stNotif := waitForEvent(t, h.client.Events(), ipc.EventStateChanged, 3*time.Second)
	var stEv ipc.StateChangedEvent
	if err := json.Unmarshal(stNotif.Params, &stEv); err != nil {
		t.Fatalf("unmarshal state event: %v", err)
	}
	if stEv.MappingID != "map-evt" || stEv.State != engine.StateSyncing {
		t.Fatalf("unexpected state event: %+v", stEv)
	}

	h.bus.PublishProgress(engine.TransferItemProgress{
		MappingID:        "map-evt",
		RelPath:          "video.bin",
		Direction:        "upload",
		BytesTransferred: 512,
		TotalBytes:       1024,
	})
	trNotif := waitForEvent(t, h.client.Events(), ipc.EventTransferProgress, 3*time.Second)
	var trEv ipc.TransferProgressEvent
	if err := json.Unmarshal(trNotif.Params, &trEv); err != nil {
		t.Fatalf("unmarshal transfer event: %v", err)
	}
	if len(trEv.Transfers) != 1 || trEv.Transfers[0].RelPath != "video.bin" {
		t.Fatalf("unexpected transfer event: %+v", trEv)
	}

	conflict := state.Conflict{
		ID:        "cf-evt-1",
		MappingID: "map-evt",
		RelPath:   "doc.txt",
		Kind:      "local_edit_remote_edit",
		Status:    state.ConflictPending,
		CreatedAt: time.Now().UTC(),
	}
	h.bus.PublishConflict(engine.EventConflictDetected, conflict)
	cdNotif := waitForEvent(t, h.client.Events(), ipc.EventConflictDetected, 3*time.Second)
	var cdEv ipc.ConflictEvent
	if err := json.Unmarshal(cdNotif.Params, &cdEv); err != nil {
		t.Fatalf("unmarshal conflict detected event: %v", err)
	}
	if cdEv.Conflict.ID != "cf-evt-1" || cdEv.Conflict.Status != state.ConflictPending {
		t.Fatalf("unexpected conflict detected event: %+v", cdEv)
	}

	conflict.Status = state.ConflictResolved
	conflict.Resolution = "keep_local"
	conflict.ResolvedAt = time.Now().UTC()
	h.bus.PublishConflict(engine.EventConflictResolved, conflict)
	crNotif := waitForEvent(t, h.client.Events(), ipc.EventConflictResolved, 3*time.Second)
	var crEv ipc.ConflictEvent
	if err := json.Unmarshal(crNotif.Params, &crEv); err != nil {
		t.Fatalf("unmarshal conflict resolved event: %v", err)
	}
	if crEv.Conflict.Resolution != "keep_local" || crEv.Conflict.ResolvedAt == nil {
		t.Fatalf("unexpected conflict resolved event: %+v", crEv)
	}

	h.bus.PublishActivity(state.ActivityEvent{
		ID:        99,
		MappingID: "map-evt",
		RelPath:   "doc.txt",
		Kind:      "upload",
		Message:   "uploaded doc.txt",
		CreatedAt: time.Now().UTC(),
	})
	actNotif := waitForEvent(t, h.client.Events(), ipc.EventActivityAdded, 3*time.Second)
	var actEv ipc.ActivityAddedEvent
	if err := json.Unmarshal(actNotif.Params, &actEv); err != nil {
		t.Fatalf("unmarshal activity event: %v", err)
	}
	if actEv.Activity.Kind != "upload" || actEv.Activity.Message != "uploaded doc.txt" {
		t.Fatalf("unexpected activity event: %+v", actEv)
	}

	// Second subscriber with event filter only receives requested events.
	filteredClient, err := ipc.DialClient(context.Background(), h.endpoint)
	if err != nil {
		t.Fatalf("DialClient filtered: %v", err)
	}
	defer filteredClient.Close()
	var fsub ipc.SubscribeResult
	if err := filteredClient.Call(context.Background(), ipc.MethodDaemonSubscribe, ipc.SubscribeParams{
		Events: []string{ipc.EventActivityAdded},
	}, &fsub); err != nil {
		t.Fatalf("filtered subscribe: %v", err)
	}
	h.bus.PublishState("map-evt", engine.StateIdle, "")
	h.bus.PublishActivity(state.ActivityEvent{
		ID:        100,
		MappingID: "map-evt",
		Kind:      "info",
		Message:   "filter-check",
		CreatedAt: time.Now().UTC(),
	})
	firstFiltered := <-filteredClient.Events()
	if firstFiltered.Method != ipc.EventActivityAdded {
		t.Fatalf("filtered subscriber received unexpected event %s", firstFiltered.Method)
	}

	// daemon.status
	var status ipc.DaemonStatusResult
	h.mustCall(ipc.MethodDaemonStatus, nil, &status)
	if status.Version != "0.3.0-test" || status.PID != os.Getpid() {
		t.Fatalf("status version/pid mismatch: %+v", status)
	}
	if status.DataDir != h.dataDir || status.Endpoint != h.endpoint {
		t.Fatalf("status data_dir/endpoint mismatch: %+v", status)
	}
	if status.State != engine.StateIdle {
		t.Fatalf("status.State = %q, want idle", status.State)
	}
	if status.DefaultConflictPolicy != state.PolicyQueue {
		t.Fatalf("status.DefaultConflictPolicy = %q, want queue", status.DefaultConflictPolicy)
	}
	if len(status.ActiveTransfers) != 1 || status.ActiveTransfers[0].RelPath != "video.bin" {
		t.Fatalf("status.ActiveTransfers = %+v", status.ActiveTransfers)
	}

	// daemon.shutdown returns {"stopping": true} BEFORE invoking OnShutdown.
	select {
	case <-h.shutdownCh:
		t.Fatalf("OnShutdown fired before daemon.shutdown")
	default:
	}
	var shut ipc.ShutdownResult
	h.mustCall(ipc.MethodDaemonShutdown, nil, &shut)
	if !shut.Stopping {
		t.Fatalf("shutdown.Stopping = false, want true")
	}
	select {
	case <-h.shutdownCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for OnShutdown callback")
	}
}

func TestRPC_AccountsOAuthWebDAVAndReauth(t *testing.T) {
	h := newRPCHarness(t)
	dav := newTestDAVServer(t, "alice", "dav-pass-initial-999")
	const newPass = "dav-pass-rotated-888"

	// 1. Add WebDAV account and verify zero secret/credential_key leakage in account.list.
	acct := h.addWebDAVAccount("My WebDAV", dav.server.URL, "alice", "dav-pass-initial-999")
	if acct.ID == "" || acct.Provider != "webdav" || acct.DisplayName != "My WebDAV" {
		t.Fatalf("unexpected WebDAV account: %+v", acct)
	}

	var rawList json.RawMessage
	h.mustCall(ipc.MethodAccountList, nil, &rawList)
	rawListStr := string(rawList)
	for _, forbidden := range []string{"credential_key", "CredentialKey", "dav-pass-initial-999", "acct-" + acct.ID} {
		if strings.Contains(rawListStr, forbidden) {
			t.Fatalf("account.list leaked forbidden field/secret %q: %s", forbidden, rawListStr)
		}
	}

	// Create a mapping backed by this WebDAV account to verify reauth invalidates & reloads it.
	localDir := filepath.Join(t.TempDir(), "dav-sync")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	var mp ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:  acct.ID,
		LocalRoot:  localDir,
		RemoteRoot: "",
		Mode:       state.ModeTwoWay,
	}, &mp)

	// Rotate server password -> trigger scan fails with auth error -> reauth -> scan succeeds.
	dav.setPassword(newPass)
	h.expectRPCCode(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, ipc.CodeAuthRequired)

	var reauthRes ipc.AccountReauthResult
	h.mustCall(ipc.MethodAccountReauth, ipc.AccountReauthParams{
		AccountID: acct.ID,
		Password:  newPass,
	}, &reauthRes)
	if reauthRes.Account.ID != acct.ID || reauthRes.OAuth != nil {
		t.Fatalf("unexpected WebDAV reauth result: %+v", reauthRes)
	}
	if _, ok := h.invalidated.Load(acct.ID); !ok {
		t.Fatalf("expected InvalidateAccount to be called for %q", acct.ID)
	}

	if err := os.WriteFile(filepath.Join(localDir, "after-reauth.txt"), []byte("synced-after-reauth"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)
	if data, ok := dav.readFile("after-reauth.txt"); !ok || string(data) != "synced-after-reauth" {
		t.Fatalf("remote after-reauth.txt = (%q, %v), want synced-after-reauth", string(data), ok)
	}

	// 2. Manual OAuth2 flow (Headless: true) + state mismatch leaves session alive.
	tokenSrv := newOAuthTokenServer(t, "manual-tok-secret-111", "manual-ref-secret-222")
	var startManual ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		Provider:     "gdrive",
		DisplayName:  "Manual Drive",
		ClientID:     "manual-cid",
		ClientSecret: "manual-csec-secret-333",
		AuthURL:      tokenSrv.URL + "/auth",
		TokenURL:     tokenSrv.URL + "/token",
		Headless:     true,
	}, &startManual)
	if startManual.Mode != "manual" || startManual.SessionID == "" || startManual.AccountID == "" {
		t.Fatalf("unexpected manual StartOAuthResult: %+v", startManual)
	}

	// Wrong state must return CodeInvalidParams without killing the session.
	h.expectRPCCode(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         startManual.SessionID,
		CodeOrCallbackURL: "http://127.0.0.1:53682/?code=bad&state=wrong-state",
	}, ipc.CodeInvalidParams)

	var doneManual ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         startManual.SessionID,
		CodeOrCallbackURL: "http://127.0.0.1:53682/?code=good-code&state=" + url.QueryEscape(startManual.State),
	}, &doneManual)
	if doneManual.Account.ID != startManual.AccountID || doneManual.Account.Provider != "drive" {
		t.Fatalf("unexpected manual CompleteOAuthResult: %+v", doneManual)
	}
	savedManual, err := h.vault.Get("acct-" + doneManual.Account.ID)
	if err != nil {
		t.Fatalf("vault.Get manual oauth account: %v", err)
	}
	if !strings.Contains(savedManual.TokenJSON, "manual-tok-secret-111") {
		t.Fatalf("vault missing manual access token")
	}

	// 3. Loopback OAuth2 flow: listener stays alive after StartOAuth RPC returns; auto-creates exactly once.
	loopSrv := newOAuthTokenServer(t, "loop-tok-secret-444", "loop-ref-secret-555")
	var startLoop ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		Provider:     "onedrive",
		DisplayName:  "Loop OneDrive",
		ClientID:     "loop-cid",
		ClientSecret: "loop-csec-secret-666",
		AuthURL:      loopSrv.URL + "/auth",
		TokenURL:     loopSrv.URL + "/token",
		ListenAddr:   "127.0.0.1:0",
	}, &startLoop)
	if startLoop.Mode != "loopback" || !strings.HasPrefix(startLoop.RedirectURL, "http://127.0.0.1:") {
		t.Fatalf("unexpected loopback StartOAuthResult: %+v", startLoop)
	}

	// Hit callback URL directly -> daemon background watcher finalizes account creation via sync.Once.
	cbResp, err := http.Get(startLoop.RedirectURL + "?code=loop-code&state=" + url.QueryEscape(startLoop.State))
	if err != nil {
		t.Fatalf("GET loopback callback: %v", err)
	}
	_ = cbResp.Body.Close()
	if cbResp.StatusCode != http.StatusOK {
		t.Fatalf("loopback callback status = %d, want 200", cbResp.StatusCode)
	}

	// Calling complete_oauth after loopback completion must NOT double-create and returns the finalized account cleanly.
	deadline := time.Now().Add(3 * time.Second)
	for {
		var list ipc.AccountListResult
		h.mustCall(ipc.MethodAccountList, nil, &list)
		found := false
		for _, a := range list.Accounts {
			if a.ID == startLoop.AccountID {
				found = true
				break
			}
		}
		if found {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for loopback OAuth account %q to be created", startLoop.AccountID)
		}
		time.Sleep(15 * time.Millisecond)
	}

	var dupComplete ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         startLoop.SessionID,
		CodeOrCallbackURL: "loop-code",
	}, &dupComplete)
	if dupComplete.Account.ID != startLoop.AccountID {
		t.Fatalf("idempotent CompleteOAuth returned %q, want %q", dupComplete.Account.ID, startLoop.AccountID)
	}

	accounts, err := h.store.ListAccounts(context.Background())
	if err != nil {
		t.Fatalf("ListAccounts: %v", err)
	}
	loopCount := 0
	for _, a := range accounts {
		if a.ID == startLoop.AccountID {
			loopCount++
		}
	}
	if loopCount != 1 {
		t.Fatalf("loopback account count = %d, want 1", loopCount)
	}

	// 4. OAuth account reauth via manual flow updates existing account credentials & invalidates cache.
	reauthTokenSrv := newOAuthTokenServer(t, "reauth-tok-secret-777", "reauth-ref-secret-888")
	var oauthReauth ipc.AccountReauthResult
	h.mustCall(ipc.MethodAccountReauth, ipc.AccountReauthParams{
		AccountID: doneManual.Account.ID,
		AuthURL:   reauthTokenSrv.URL + "/auth",
		TokenURL:  reauthTokenSrv.URL + "/token",
		Headless:  true,
	}, &oauthReauth)
	if oauthReauth.OAuth == nil || oauthReauth.OAuth.SessionID == "" {
		t.Fatalf("expected OAuth session in AccountReauthResult: %+v", oauthReauth)
	}
	var oauthReauthDone ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         oauthReauth.OAuth.SessionID,
		CodeOrCallbackURL: "reauth-code",
	}, &oauthReauthDone)
	if oauthReauthDone.Account.ID != doneManual.Account.ID {
		t.Fatalf("reauth account ID = %q, want %q", oauthReauthDone.Account.ID, doneManual.Account.ID)
	}
	updatedCreds, err := h.vault.Get("acct-" + doneManual.Account.ID)
	if err != nil {
		t.Fatalf("vault.Get reauthed account: %v", err)
	}
	if !strings.Contains(updatedCreds.TokenJSON, "reauth-tok-secret-777") {
		t.Fatalf("reauth did not update vault token")
	}

	// 5. account.remove stops dependent mapping and deletes vault entry.
	h.mustCall(ipc.MethodAccountRemove, ipc.AccountRemoveParams{AccountID: acct.ID}, nil)
	if _, err := h.store.GetAccount(context.Background(), acct.ID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("expected account %q deleted, err=%v", acct.ID, err)
	}
	if _, err := h.store.GetMapping(context.Background(), mp.ID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("expected dependent mapping %q deleted, err=%v", mp.ID, err)
	}
	if _, err := h.vault.Get("acct-" + acct.ID); !errors.Is(err, credentials.ErrNotFound) {
		t.Fatalf("expected vault entry deleted, err=%v", err)
	}
	if got := h.coord.MappingState(mp.ID); got != "" {
		t.Fatalf("expected removed mapping state empty, got %q", got)
	}
	// 6. Server.Close cancels pending loopback OAuth session, releases port, and leaves no orphan DB/vault entry.
	hClose := newRPCHarness(t)
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	oauthAddr := probe.Addr().String()
	_ = probe.Close()

	var pending ipc.StartOAuthResult
	hClose.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		Provider:   "dropbox",
		ListenAddr: oauthAddr,
	}, &pending)
	if pending.Mode != "loopback" {
		t.Fatalf("expected loopback mode, got %q", pending.Mode)
	}
	_ = hClose.srv.Close()
	rebind, err := net.Listen("tcp", oauthAddr)
	if err != nil {
		t.Fatalf("expected loopback port %q released after Server.Close: %v", oauthAddr, err)
	}
	_ = rebind.Close()
	if _, err := hClose.store.GetAccount(context.Background(), pending.AccountID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("expected no orphan account after cancelled OAuth, err=%v", err)
	}
	if _, err := hClose.vault.Get("acct-" + pending.AccountID); !errors.Is(err, credentials.ErrNotFound) {
		t.Fatalf("expected no orphan vault entry after cancelled OAuth, err=%v", err)
	}
}

func TestRPC_MappingsSelectiveIgnoreAndRemoteTree(t *testing.T) {
	h := newRPCHarness(t)
	dav := newTestDAVServer(t, "bob", "bob-secret")
	dav.writeFile(t, "root.txt", []byte("r"))
	dav.writeFile(t, "docs/a.txt", []byte("a"))
	dav.writeFile(t, "docs/sub/b.txt", []byte("b"))

	acct := h.addWebDAVAccount("Bob DAV", dav.server.URL, "bob", "bob-secret")

	// remote.list_tree non-recursive vs recursive
	var topTree ipc.RemoteListTreeResult
	h.mustCall(ipc.MethodRemoteListTree, ipc.RemoteListTreeParams{
		AccountID: acct.ID,
		Path:      "",
		Recursive: false,
	}, &topTree)
	if len(topTree.Entries) != 2 {
		t.Fatalf("non-recursive root entries = %+v, want 2 (docs, root.txt)", topTree.Entries)
	}

	var subDirect ipc.RemoteListTreeResult
	h.mustCall(ipc.MethodRemoteListTree, ipc.RemoteListTreeParams{
		AccountID: acct.ID,
		Path:      "docs",
		Recursive: false,
	}, &subDirect)
	if len(subDirect.Entries) != 2 {
		t.Fatalf("non-recursive docs entries = %+v, want 2 (docs/a.txt, docs/sub)", subDirect.Entries)
	}

	var fullTree ipc.RemoteListTreeResult
	h.mustCall(ipc.MethodRemoteListTree, ipc.RemoteListTreeParams{
		AccountID: acct.ID,
		Path:      "docs",
		Recursive: true,
	}, &fullTree)
	if len(fullTree.Entries) != 3 {
		t.Fatalf("recursive docs entries = %+v, want 3 (docs/a.txt, docs/sub, docs/sub/b.txt)", fullTree.Entries)
	}

	// mapping.create + overlap rejection
	rootDir := filepath.Join(t.TempDir(), "sync-root")
	nestedDir := filepath.Join(rootDir, "nested")
	if err := os.MkdirAll(nestedDir, 0o755); err != nil {
		t.Fatalf("MkdirAll nested: %v", err)
	}

	var mp ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:       acct.ID,
		LocalRoot:       rootDir,
		RemoteRoot:      "docs",
		Mode:            state.ModeTwoWay,
		PollIntervalSec: 300,
	}, &mp)

	h.expectRPCCode(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID: acct.ID,
		LocalRoot: nestedDir,
		Mode:      state.ModeTwoWay,
	}, ipc.CodePathOverlap)

	// mapping.list (all & filtered by account_id)
	var listAll ipc.MappingListResult
	h.mustCall(ipc.MethodMappingList, nil, &listAll)
	if len(listAll.Mappings) != 1 || listAll.Mappings[0].ID != mp.ID {
		t.Fatalf("mapping.list all = %+v", listAll.Mappings)
	}
	var listFiltered ipc.MappingListResult
	h.mustCall(ipc.MethodMappingList, map[string]string{"account_id": "other-account"}, &listFiltered)
	if len(listFiltered.Mappings) != 0 {
		t.Fatalf("mapping.list filtered = %+v, want empty", listFiltered.Mappings)
	}

	// selective_sync.set / get
	var selRes ipc.SelectiveSyncGetResult
	h.mustCall(ipc.MethodSelectiveSyncSet, ipc.SelectiveSyncSetParams{
		MappingID: mp.ID,
		Rules: []ipc.SelectiveRuleDTO{
			{RelPath: "sub", Rule: state.SelectiveExclude, AutoSyncNewChildren: false},
		},
	}, &selRes)
	var selGet ipc.SelectiveSyncGetResult
	h.mustCall(ipc.MethodSelectiveSyncGet, ipc.SelectiveSyncGetParams{MappingID: mp.ID}, &selGet)
	if len(selGet.Rules) != 1 || selGet.Rules[0].RelPath != "sub" || selGet.Rules[0].Rule != state.SelectiveExclude {
		t.Fatalf("selective_sync.get = %+v", selGet)
	}

	// ignore.set / get (global & mapping scope hot-reload + ignore options)
	inheritVal := state.IgnoreOptionInherit
	h.expectRPCCode(ipc.MethodIgnoreSet, ipc.IgnoreSetParams{
		Scope:            state.ScopeGlobal,
		RespectGitignore: &inheritVal,
	}, ipc.CodeInvalidParams)

	enabledVal := state.IgnoreOptionEnabled
	disabledVal := state.IgnoreOptionDisabled
	var igGlobal ipc.IgnoreGetResult
	h.mustCall(ipc.MethodIgnoreSet, ipc.IgnoreSetParams{
		Scope:            state.ScopeGlobal,
		Patterns:         []string{"*.globignore"},
		RespectGitignore: &enabledVal,
	}, &igGlobal)
	var igGlobalGet ipc.IgnoreGetResult
	h.mustCall(ipc.MethodIgnoreGet, ipc.IgnoreGetParams{Scope: state.ScopeGlobal}, &igGlobalGet)
	if len(igGlobalGet.Patterns) != 1 || igGlobalGet.Patterns[0] != "*.globignore" ||
		igGlobalGet.RespectGitignore != state.IgnoreOptionEnabled ||
		igGlobalGet.RespectSyncignore != state.IgnoreOptionDisabled ||
		!igGlobalGet.GlobalRespectGitignore || igGlobalGet.GlobalRespectSyncignore ||
		!igGlobalGet.EffectiveRespectGitignore || igGlobalGet.EffectiveRespectSyncignore {
		t.Fatalf("ignore.get global = %+v", igGlobalGet)
	}

	h.mustCall(ipc.MethodIgnoreSet, ipc.IgnoreSetParams{
		Scope:             mp.ID,
		Patterns:          []string{"*.mapignore"},
		RespectSyncignore: &enabledVal,
	}, nil)
	// Updating only options (Patterns: nil) must preserve existing patterns.
	h.mustCall(ipc.MethodIgnoreSet, ipc.IgnoreSetParams{
		Scope:            mp.ID,
		RespectGitignore: &disabledVal,
	}, nil)
	var igMapGet ipc.IgnoreGetResult
	h.mustCall(ipc.MethodIgnoreGet, ipc.IgnoreGetParams{Scope: mp.ID}, &igMapGet)
	if len(igMapGet.Patterns) != 1 || igMapGet.Patterns[0] != "*.mapignore" ||
		igMapGet.RespectGitignore != state.IgnoreOptionDisabled ||
		igMapGet.RespectSyncignore != state.IgnoreOptionEnabled ||
		!igMapGet.GlobalRespectGitignore || igMapGet.GlobalRespectSyncignore ||
		igMapGet.EffectiveRespectGitignore || !igMapGet.EffectiveRespectSyncignore {
		t.Fatalf("ignore.get mapping = %+v", igMapGet)
	}

	// Re-enable mapping gitignore inheritance so hot-reload uses .gitignore and .syncignore.
	h.mustCall(ipc.MethodIgnoreSet, ipc.IgnoreSetParams{
		Scope:            mp.ID,
		RespectGitignore: &inheritVal,
	}, nil)
	// Drain the ReloadMapping startup pass before writing local control/test files.
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)

	// Verify ignored files (.globignore, .mapignore, .gitignore rules, and .syncignore folders) are not uploaded.
	if err := os.WriteFile(filepath.Join(rootDir, ".gitignore"), []byte("*.giignore\n"), 0o644); err != nil {
		t.Fatalf("WriteFile .gitignore: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootDir, "skip.giignore"), []byte("gi"), 0o644); err != nil {
		t.Fatalf("WriteFile skip.giignore: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(rootDir, "si_folder"), 0o755); err != nil {
		t.Fatalf("MkdirAll si_folder: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootDir, "si_folder", ".syncignore"), nil, 0o644); err != nil {
		t.Fatalf("WriteFile .syncignore: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootDir, "si_folder", "hidden.txt"), []byte("si"), 0o644); err != nil {
		t.Fatalf("WriteFile hidden.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootDir, "skip.globignore"), []byte("g"), 0o644); err != nil {
		t.Fatalf("WriteFile globignore: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootDir, "skip.mapignore"), []byte("m"), 0o644); err != nil {
		t.Fatalf("WriteFile mapignore: %v", err)
	}
	if err := os.WriteFile(filepath.Join(rootDir, "keep.txt"), []byte("kept"), 0o644); err != nil {
		t.Fatalf("WriteFile keep.txt: %v", err)
	}
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)
	if data, ok := dav.readFile("docs/keep.txt"); !ok || string(data) != "kept" {
		t.Fatalf("docs/keep.txt = (%q, %v), want kept", string(data), ok)
	}
	for _, abs := range []string{"docs/skip.globignore", "docs/skip.mapignore", "docs/skip.giignore", "docs/si_folder/hidden.txt", "docs/si_folder/.syncignore"} {
		if _, ok := dav.readFile(abs); ok {
			t.Fatalf("%s should have been ignored", abs)
		}
	}
	// Selective exclude prevented docs/sub/b.txt from downloading.
	if _, err := os.Stat(filepath.Join(rootDir, "sub", "b.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("excluded sub/b.txt should not exist locally, stat err=%v", err)
	}

	// mapping.update (live reload)
	newPoll := 120
	newPolicy := state.PolicyAutoRename
	var updated ipc.MappingInfo
	h.mustCall(ipc.MethodMappingUpdate, ipc.MappingUpdateParams{
		MappingID:       mp.ID,
		PollIntervalSec: &newPoll,
		ConflictPolicy:  &newPolicy,
	}, &updated)
	if updated.PollIntervalSec != 120 || updated.ConflictPolicy != state.PolicyAutoRename {
		t.Fatalf("mapping.update returned %+v", updated)
	}

	// mapping.pause & mapping.resume
	var paused ipc.MappingInfo
	h.mustCall(ipc.MethodMappingPause, ipc.MappingIDParams{MappingID: mp.ID}, &paused)
	if !paused.Paused || paused.Status != engine.StatePaused {
		t.Fatalf("mapping.pause returned %+v", paused)
	}
	h.expectRPCCode(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, ipc.CodePaused)

	var resumed ipc.MappingInfo
	h.mustCall(ipc.MethodMappingResume, ipc.MappingIDParams{MappingID: mp.ID}, &resumed)
	if resumed.Paused {
		t.Fatalf("mapping.resume returned paused=true: %+v", resumed)
	}

	// mapping.delete
	h.mustCall(ipc.MethodMappingDelete, ipc.MappingIDParams{MappingID: mp.ID}, nil)
	if _, err := h.store.GetMapping(context.Background(), mp.ID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("expected mapping deleted, err=%v", err)
	}
	if got := h.coord.MappingState(mp.ID); got != "" {
		t.Fatalf("expected deleted mapping state empty, got %q", got)
	}
}

func TestRPC_ConflictsActivityAndSyncControls(t *testing.T) {
	h := newRPCHarness(t)
	dav := newTestDAVServer(t, "carol", "carol-secret")
	acct := h.addWebDAVAccount("Carol DAV", dav.server.URL, "carol", "carol-secret")

	bakDir := filepath.Join(t.TempDir(), "bak")
	if err := os.MkdirAll(bakDir, 0o755); err != nil {
		t.Fatalf("MkdirAll bak: %v", err)
	}
	var mp ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID: acct.ID,
		LocalRoot: bakDir,
		Mode:      state.ModeBackup,
	}, &mp)

	// conflict.set_policy rejects "inherit" globally.
	h.expectRPCCode(ipc.MethodConflictSetPolicy, ipc.ConflictSetPolicyParams{
		MappingID: "",
		Policy:    state.PolicyInherit,
	}, ipc.CodeInvalidParams)

	h.mustCall(ipc.MethodConflictSetPolicy, ipc.ConflictSetPolicyParams{
		MappingID: "",
		Policy:    state.PolicyAutoRename,
	}, nil)
	var status ipc.DaemonStatusResult
	h.mustCall(ipc.MethodDaemonStatus, nil, &status)
	if status.DefaultConflictPolicy != state.PolicyAutoRename {
		t.Fatalf("DefaultConflictPolicy = %q, want auto_rename", status.DefaultConflictPolicy)
	}

	h.mustCall(ipc.MethodConflictSetPolicy, ipc.ConflictSetPolicyParams{
		MappingID: mp.ID,
		Policy:    state.PolicyQueue,
	}, nil)

	// Seed a pending conflict on the backup mapping.
	cf, err := h.store.CreateConflict(context.Background(), state.Conflict{
		ID:        "cf-bak-1",
		MappingID: mp.ID,
		RelPath:   "report.txt",
		Kind:      "local_edit_remote_edit",
		Status:    state.ConflictPending,
	})
	if err != nil {
		t.Fatalf("CreateConflict: %v", err)
	}
	if err := os.WriteFile(filepath.Join(bakDir, "report.txt"), []byte("local-version"), 0o644); err != nil {
		t.Fatalf("WriteFile report.txt: %v", err)
	}
	dav.writeFile(t, "report.txt", []byte("remote-version-longer"))

	var cfList ipc.ConflictListResult
	h.mustCall(ipc.MethodConflictList, ipc.ConflictListParams{MappingID: mp.ID, Status: state.ConflictPending}, &cfList)
	if len(cfList.Conflicts) != 1 || cfList.Conflicts[0].ID != cf.ID {
		t.Fatalf("conflict.list = %+v", cfList.Conflicts)
	}

	// Backup mapping must forbid keep_remote with CodeConflict.
	h.expectRPCCode(ipc.MethodConflictResolve, ipc.ConflictResolveParams{
		ConflictID: cf.ID,
		Resolution: "keep_remote",
	}, ipc.CodeConflict)

	var resolved ipc.ConflictInfo
	h.mustCall(ipc.MethodConflictResolve, ipc.ConflictResolveParams{
		ConflictID: cf.ID,
		Resolution: "keep_local",
	}, &resolved)
	if resolved.Status != state.ConflictResolved || resolved.Resolution != "keep_local" {
		t.Fatalf("conflict.resolve returned %+v", resolved)
	}
	if data, ok := dav.readFile("report.txt"); !ok || string(data) != "local-version" {
		t.Fatalf("remote report.txt = (%q, %v), want local-version", string(data), ok)
	}

	// Resolving already-resolved conflict returns CodeConflict.
	h.expectRPCCode(ipc.MethodConflictResolve, ipc.ConflictResolveParams{
		ConflictID: cf.ID,
		Resolution: "keep_local",
	}, ipc.CodeConflict)

	// activity.list with limit & offset pagination.
	baseTime := time.Now().UTC().Add(-10 * time.Minute)
	for i := 0; i < 5; i++ {
		if _, err := h.store.AppendActivity(context.Background(), state.ActivityEvent{
			MappingID: mp.ID,
			RelPath:   fmt.Sprintf("f%d.txt", i),
			Kind:      "upload",
			Message:   fmt.Sprintf("msg-%d", i),
			CreatedAt: baseTime.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatalf("AppendActivity %d: %v", i, err)
		}
	}
	var page ipc.ActivityListResult
	h.mustCall(ipc.MethodActivityList, ipc.ActivityListParams{
		MappingID: mp.ID,
		Limit:     2,
		Offset:    1,
	}, &page)
	if len(page.Activities) != 2 {
		t.Fatalf("activity.list page len = %d, want 2: %+v", len(page.Activities), page.Activities)
	}

	var allActs ipc.ActivityListResult
	h.mustCall(ipc.MethodActivityList, ipc.ActivityListParams{MappingID: mp.ID}, &allActs)
	if len(allActs.Activities) < 5 {
		t.Fatalf("activity.list all len = %d, want >= 5", len(allActs.Activities))
	}
	if page.Activities[0].ID != allActs.Activities[1].ID || page.Activities[1].ID != allActs.Activities[2].ID {
		t.Fatalf("activity.list pagination mismatch: page=%+v all[1:3]=%+v", page.Activities, allActs.Activities[1:3])
	}

	// sync.pause_all, sync.resume_all, sync.retry_all, sync.trigger_scan (all).
	h.mustCall(ipc.MethodSyncPauseAll, nil, nil)
	h.mustCall(ipc.MethodDaemonStatus, nil, &status)
	if !status.GlobalPaused {
		t.Fatalf("expected status.GlobalPaused = true after sync.pause_all")
	}
	h.mustCall(ipc.MethodSyncResumeAll, nil, nil)
	h.mustCall(ipc.MethodDaemonStatus, nil, &status)
	if status.GlobalPaused {
		t.Fatalf("expected status.GlobalPaused = false after sync.resume_all")
	}
	h.mustCall(ipc.MethodSyncRetryAll, nil, nil)
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{}, nil)
}

func TestRPC_ErrorCodesAndSecretRedaction(t *testing.T) {
	h := newRPCHarness(t)

	// Raw transport check for -32700 (Parse error) and -32600 (Invalid Request).
	conn, err := ipc.Dial(context.Background(), h.endpoint)
	if err != nil {
		t.Fatalf("Dial raw: %v", err)
	}
	defer conn.Close()
	codec := ipc.NewCodec(conn)

	sendRaw := func(line string) ipc.Response {
		t.Helper()
		if _, err := conn.Write([]byte(line + "\n")); err != nil {
			t.Fatalf("write raw %q: %v", line, err)
		}
		rawResp, err := codec.ReadRawFrame()
		if err != nil {
			t.Fatalf("read raw resp for %q: %v", line, err)
		}
		var resp ipc.Response
		if err := json.Unmarshal(rawResp, &resp); err != nil {
			t.Fatalf("unmarshal resp %q: %v", string(rawResp), err)
		}
		return resp
	}

	parseResp := sendRaw("{not valid json")
	if parseResp.Error == nil || parseResp.Error.Code != ipc.CodeParseError {
		t.Fatalf("expected CodeParseError (-32700), got %+v", parseResp)
	}

	badVerResp := sendRaw(`{"jsonrpc":"1.0","id":1,"method":"daemon.ping"}`)
	if badVerResp.Error == nil || badVerResp.Error.Code != ipc.CodeInvalidRequest {
		t.Fatalf("expected CodeInvalidRequest (-32600) for version, got %+v", badVerResp)
	}

	noMethodResp := sendRaw(`{"jsonrpc":"2.0","id":2}`)
	if noMethodResp.Error == nil || noMethodResp.Error.Code != ipc.CodeInvalidRequest {
		t.Fatalf("expected CodeInvalidRequest (-32600) for missing method, got %+v", noMethodResp)
	}

	arrResp := sendRaw(`[1,2,3]`)
	if arrResp.Error == nil || arrResp.Error.Code != ipc.CodeInvalidRequest {
		t.Fatalf("expected CodeInvalidRequest (-32600) for non-object frame, got %+v", arrResp)
	}

	// Standard & app error codes via Client.
	h.expectRPCCode("no.such.method", nil, ipc.CodeMethodNotFound)
	h.expectRPCCode(ipc.MethodDaemonSubscribe, map[string]any{"events": []string{"event.bogus"}}, ipc.CodeInvalidParams)
	h.expectRPCCode(ipc.MethodAccountRemove, ipc.AccountRemoveParams{AccountID: "missing-acct"}, ipc.CodeNotFound)
	h.expectRPCCode(ipc.MethodMappingDelete, ipc.MappingIDParams{MappingID: "missing-map"}, ipc.CodeNotFound)
	h.expectRPCCode(ipc.MethodConflictResolve, ipc.ConflictResolveParams{ConflictID: "missing-cf", Resolution: "keep_local"}, ipc.CodeNotFound)

	// Path overlap (-32002) and Conflict (-32003).
	davSecret := "super-secret-webdav-pass-XYZ987"
	bearerSecret := "super-secret-bearer-TOK654"
	clientSecret := "super-secret-oauth-client-SEC321"
	tokenJSONSecret := "super-secret-oauth-access-ACC111"

	dav := newTestDAVServer(t, "dave", davSecret)
	acct := h.addWebDAVAccount("Dave DAV", dav.server.URL, "dave", davSecret)

	// Trigger a WebDAV 401 whose HTTP body intentionally echoes the secret password.
	dav.setPassword("different-" + davSecret)
	badDir := filepath.Join(t.TempDir(), "dave-sync")
	if err := os.MkdirAll(badDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	var mp ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID: acct.ID,
		LocalRoot: badDir,
		Mode:      state.ModeBackup,
	}, &mp)
	h.expectRPCCode(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID: acct.ID,
		LocalRoot: badDir,
		Mode:      state.ModeTwoWay,
	}, ipc.CodePathOverlap)

	treeErr := h.expectRPCCode(ipc.MethodRemoteListTree, ipc.RemoteListTreeParams{
		AccountID: acct.ID,
	}, ipc.CodeAuthRequired)
	if strings.Contains(treeErr.Message, davSecret) {
		t.Fatalf("RPC error message leaked WebDAVPass: %q", treeErr.Message)
	}

	// Verify bearer token & OAuth ClientSecret/TokenJSON never appear in logs or errors.
	h.expectRPCCode(ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		URL:         "not-a-valid-url",
		BearerToken: bearerSecret,
		Password:    davSecret,
	}, ipc.CodeInvalidParams)

	tokenSrv := newOAuthTokenServer(t, tokenJSONSecret, "super-secret-refresh-REF222")
	var startOAuth ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		Provider:     "gdrive",
		ClientID:     "test-cid",
		ClientSecret: clientSecret,
		AuthURL:      tokenSrv.URL + "/auth",
		TokenURL:     tokenSrv.URL + "/token",
		Headless:     true,
	}, &startOAuth)
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         startOAuth.SessionID,
		CodeOrCallbackURL: "oauth-code-secret-check",
	}, nil)

	logs := h.logBuf.String()
	for _, secret := range []string{davSecret, bearerSecret, clientSecret, tokenJSONSecret, "super-secret-refresh-REF222"} {
		if strings.Contains(logs, secret) {
			t.Fatalf("slog logs leaked secret %q: %s", secret, logs)
		}
	}
}

func TestRPC_LiteralSecretRedactionAcrossStatusEventsAndSyncRPCs(t *testing.T) {
	h := newRPCHarness(t)
	const secret = "lit-dav-pass-REDACT-98765"

	var subRes ipc.SubscribeResult
	h.mustCall(ipc.MethodDaemonSubscribe, ipc.SubscribeParams{
		Events: []string{ipc.EventStateChanged, ipc.EventActivityAdded},
	}, &subRes)

	dav := newTestDAVServer(t, "eve", secret)
	acct := h.addWebDAVAccount("Eve DAV", dav.server.URL, "eve", secret)

	syncDir := filepath.Join(t.TempDir(), "eve-sync")
	if err := os.MkdirAll(syncDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	var mp ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID: acct.ID,
		LocalRoot: syncDir,
		Mode:      state.ModeTwoWay,
	}, &mp)

	// Force HTTP 401 whose body echoes the account's exact literal password.
	dav.setForce401(true)
	trigErr := h.expectRPCCode(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, ipc.CodeAuthRequired)
	if strings.Contains(trigErr.Message, secret) {
		t.Fatalf("sync.trigger_scan error leaked literal password: %q", trigErr.Message)
	}

	// Verify event.state_changed and event.activity_added payloads redact literal password.
	sawStateErr := false
	sawActivityErr := false
	deadline := time.After(3 * time.Second)
	for !sawStateErr || !sawActivityErr {
		select {
		case notif := <-h.client.Events():
			if strings.Contains(string(notif.Params), secret) {
				t.Fatalf("push event %s leaked literal password: %s", notif.Method, string(notif.Params))
			}
			switch notif.Method {
			case ipc.EventStateChanged:
				var ev ipc.StateChangedEvent
				if err := json.Unmarshal(notif.Params, &ev); err != nil {
					t.Fatalf("unmarshal state_changed: %v", err)
				}
				if ev.MappingID == mp.ID && ev.Error != "" {
					sawStateErr = true
				}
			case ipc.EventActivityAdded:
				var ev ipc.ActivityAddedEvent
				if err := json.Unmarshal(notif.Params, &ev); err != nil {
					t.Fatalf("unmarshal activity_added: %v", err)
				}
				if ev.MappingID == mp.ID && ev.Activity.Kind == "error" && ev.Activity.Message != "" {
					sawActivityErr = true
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for redacted error events (state=%v activity=%v)", sawStateErr, sawActivityErr)
		}
	}

	// Verify daemon.status redacts MappingInfo.LastError.
	var status ipc.DaemonStatusResult
	h.mustCall(ipc.MethodDaemonStatus, nil, &status)
	foundStatusErr := false
	for _, m := range status.Mappings {
		if m.ID == mp.ID && m.LastError != "" {
			foundStatusErr = true
			if strings.Contains(m.LastError, secret) {
				t.Fatalf("daemon.status LastError leaked literal password: %q", m.LastError)
			}
		}
	}
	if !foundStatusErr {
		t.Fatalf("expected non-empty LastError in daemon.status: %+v", status.Mappings)
	}

	// Verify mapping.list redacts MappingInfo.LastError.
	var mList ipc.MappingListResult
	h.mustCall(ipc.MethodMappingList, nil, &mList)
	foundListErr := false
	for _, m := range mList.Mappings {
		if m.ID == mp.ID && m.LastError != "" {
			foundListErr = true
			if strings.Contains(m.LastError, secret) {
				t.Fatalf("mapping.list LastError leaked literal password: %q", m.LastError)
			}
		}
	}
	if !foundListErr {
		t.Fatalf("expected non-empty LastError in mapping.list: %+v", mList.Mappings)
	}

	// Verify activity.list redacts ActivityInfo.Message.
	var acts ipc.ActivityListResult
	h.mustCall(ipc.MethodActivityList, ipc.ActivityListParams{MappingID: mp.ID}, &acts)
	foundActErr := false
	for _, a := range acts.Activities {
		if a.Kind == "error" && a.Message != "" {
			foundActErr = true
			if strings.Contains(a.Message, secret) {
				t.Fatalf("activity.list Message leaked literal password: %q", a.Message)
			}
		}
	}
	if !foundActErr {
		t.Fatalf("expected non-empty error activity in activity.list: %+v", acts.Activities)
	}

	// Verify sync.retry_all and sync.resume_all redact literal password in RPC errors.
	retryErr := h.expectRPCCode(ipc.MethodSyncRetryAll, nil, ipc.CodeAuthRequired)
	if strings.Contains(retryErr.Message, secret) {
		t.Fatalf("sync.retry_all error leaked literal password: %q", retryErr.Message)
	}
	h.mustCall(ipc.MethodSyncPauseAll, nil, nil)
	resumeErr := h.expectRPCCode(ipc.MethodSyncResumeAll, nil, ipc.CodeAuthRequired)
	if strings.Contains(resumeErr.Message, secret) {
		t.Fatalf("sync.resume_all error leaked literal password: %q", resumeErr.Message)
	}

	if logs := h.logBuf.String(); strings.Contains(logs, secret) {
		t.Fatalf("slog logs leaked literal password: %s", logs)
	}
}

func TestRPC_AccountRemoveCancelsActiveOAuthReauthAndPreventsOrphans(t *testing.T) {
	h := newRPCHarness(t)
	tokenSrv := newOAuthTokenServer(t, "initial-oauth-tok-111", "initial-oauth-ref-222")

	// Part A: removing an account with a pending loopback reauth session cancels the session,
	// releases the bound port, purges session records, and leaves zero vault keys.
	var start ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		Provider:     "gdrive",
		DisplayName:  "OAuth To Remove",
		ClientID:     "rm-cid",
		ClientSecret: "rm-csec-secret-333",
		AuthURL:      tokenSrv.URL + "/auth",
		TokenURL:     tokenSrv.URL + "/token",
		Headless:     true,
	}, &start)
	var created ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         start.SessionID,
		CodeOrCallbackURL: "init-code",
	}, &created)

	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	reauthAddr := probe.Addr().String()
	_ = probe.Close()

	var reauthRes ipc.AccountReauthResult
	h.mustCall(ipc.MethodAccountReauth, ipc.AccountReauthParams{
		AccountID:  created.Account.ID,
		ListenAddr: reauthAddr,
	}, &reauthRes)
	if reauthRes.OAuth == nil || reauthRes.OAuth.Mode != "loopback" {
		t.Fatalf("expected loopback reauth session, got %+v", reauthRes)
	}

	h.mustCall(ipc.MethodAccountRemove, ipc.AccountRemoveParams{AccountID: created.Account.ID}, nil)

	rebind, err := net.Listen("tcp", reauthAddr)
	if err != nil {
		t.Fatalf("expected loopback port %q released after account.remove: %v", reauthAddr, err)
	}
	_ = rebind.Close()

	h.expectRPCCode(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         reauthRes.OAuth.SessionID,
		CodeOrCallbackURL: "late-code",
	}, ipc.CodeNotFound)

	keys, err := h.vault.ListKeys()
	if err != nil {
		t.Fatalf("vault.ListKeys: %v", err)
	}
	if len(keys) != 0 {
		t.Fatalf("expected zero vault keys after account.remove, got %v", keys)
	}

	// Part B: exchangeAndSave racing with account.remove must leave zero orphaned credentials.
	entered := make(chan struct{})
	release := make(chan struct{})
	var blockOnce atomic.Bool
	blockOnce.Store(true)
	blockingTokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if blockOnce.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "racing-tok-secret-444",
			"refresh_token": "racing-ref-secret-555",
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	t.Cleanup(blockingTokenSrv.Close)

	var start2 ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		Provider:     "dropbox",
		DisplayName:  "OAuth Race Remove",
		ClientID:     "race-cid",
		ClientSecret: "race-csec-secret-666",
		AuthURL:      tokenSrv.URL + "/auth",
		TokenURL:     tokenSrv.URL + "/token",
		Headless:     true,
	}, &start2)
	var created2 ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         start2.SessionID,
		CodeOrCallbackURL: "init-code-2",
	}, &created2)

	var raceReauth ipc.AccountReauthResult
	h.mustCall(ipc.MethodAccountReauth, ipc.AccountReauthParams{
		AccountID:  created2.Account.ID,
		AuthURL:    blockingTokenSrv.URL + "/auth",
		TokenURL:   blockingTokenSrv.URL + "/token",
		ListenAddr: "127.0.0.1:0",
	}, &raceReauth)
	if raceReauth.OAuth == nil || raceReauth.OAuth.Mode != "loopback" {
		t.Fatalf("expected loopback reauth session for race test, got %+v", raceReauth)
	}

	cbDone := make(chan error, 1)
	go func() {
		resp, err := http.Get(raceReauth.OAuth.RedirectURL + "?code=race-code&state=" + url.QueryEscape(raceReauth.OAuth.State))
		if err != nil {
			cbDone <- err
			return
		}
		_ = resp.Body.Close()
		cbDone <- nil
	}()

	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for token exchange to start")
	}

	removeDone := make(chan error, 1)
	go func() {
		removeDone <- h.call(ipc.MethodAccountRemove, ipc.AccountRemoveParams{AccountID: created2.Account.ID}, nil)
	}()
	// Give account.remove a moment to detach the session and block waiting for p.done.
	time.Sleep(50 * time.Millisecond)
	close(release)

	if err := <-removeDone; err != nil {
		t.Fatalf("account.remove during racing exchange failed: %v", err)
	}
	if err := <-cbDone; err != nil {
		t.Fatalf("loopback callback failed: %v", err)
	}

	if _, err := h.store.GetAccount(context.Background(), created2.Account.ID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("expected account removed, err=%v", err)
	}
	keys, err = h.vault.ListKeys()
	if err != nil {
		t.Fatalf("vault.ListKeys after racing remove: %v", err)
	}
	if len(keys) != 0 {
		t.Fatalf("expected zero orphaned vault keys after racing account.remove, got %v", keys)
	}
	h.expectRPCCode(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         raceReauth.OAuth.SessionID,
		CodeOrCallbackURL: "race-code",
	}, ipc.CodeNotFound)

	u, err := url.Parse(raceReauth.OAuth.RedirectURL)
	if err != nil {
		t.Fatalf("parse RedirectURL: %v", err)
	}
	rebind2, err := net.Listen("tcp", u.Host)
	if err != nil {
		t.Fatalf("expected racing loopback port %q released: %v", u.Host, err)
	}
	_ = rebind2.Close()
}

func TestRPC_DuplicateExplicitAccountIDConflict(t *testing.T) {
	h := newRPCHarness(t)
	tokenSrv := newOAuthTokenServer(t, "dup-tok-111", "dup-ref-222")
	dav := newTestDAVServer(t, "alice", "dup-dav-pass-333")

	// Sequential duplicate checks against an active non-reauth OAuth session.
	var first ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		AccountID:    "dup-seq-id",
		Provider:     "gdrive",
		DisplayName:  "First OAuth",
		ClientID:     "cid-1",
		ClientSecret: "csec-1",
		AuthURL:      tokenSrv.URL + "/auth",
		TokenURL:     tokenSrv.URL + "/token",
		Headless:     true,
	}, &first)

	h.expectRPCCode(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		AccountID:    "dup-seq-id",
		Provider:     "gdrive",
		DisplayName:  "Second OAuth",
		ClientID:     "cid-2",
		ClientSecret: "csec-2",
		AuthURL:      tokenSrv.URL + "/auth",
		TokenURL:     tokenSrv.URL + "/token",
		Headless:     true,
	}, ipc.CodeConflict)

	h.expectRPCCode(ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		AccountID: "dup-seq-id",
		URL:       dav.server.URL,
		User:      "alice",
		Password:  "should-not-overwrite",
	}, ipc.CodeConflict)

	var completed ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         first.SessionID,
		CodeOrCallbackURL: "ok-code",
	}, &completed)
	if completed.Account.ID != "dup-seq-id" || completed.Account.DisplayName != "First OAuth" {
		t.Fatalf("unexpected completed account: %+v", completed.Account)
	}
	creds, err := h.vault.Get("acct-dup-seq-id")
	if err != nil {
		t.Fatalf("vault.Get(acct-dup-seq-id): %v", err)
	}
	if !strings.Contains(creds.TokenJSON, "dup-tok-111") || creds.WebDAVPass != "" {
		t.Fatalf("unexpected credentials after duplicate rejection: %+v", creds)
	}

	// Concurrent race across start_oauth and add_webdav sharing an explicit account_id.
	const sharedID = "dup-race-id"
	const workers = 8
	startCh := make(chan struct{})
	type raceOutcome struct {
		kind      string
		err       error
		sessionID string
	}
	results := make([]raceOutcome, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			if idx%2 == 0 {
				var res ipc.StartOAuthResult
				err := h.call(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
					AccountID:    sharedID,
					Provider:     "gdrive",
					DisplayName:  fmt.Sprintf("OAuth-%d", idx),
					ClientID:     "race-cid",
					ClientSecret: "race-csec",
					AuthURL:      tokenSrv.URL + "/auth",
					TokenURL:     tokenSrv.URL + "/token",
					Headless:     true,
				}, &res)
				results[idx] = raceOutcome{kind: "oauth", err: err, sessionID: res.SessionID}
			} else {
				err := h.call(ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
					AccountID: sharedID,
					URL:       dav.server.URL,
					User:      "alice",
					Password:  "race-dav-pass",
				}, nil)
				results[idx] = raceOutcome{kind: "webdav", err: err}
			}
		}(i)
	}
	close(startCh)
	wg.Wait()

	var winner *raceOutcome
	for i := range results {
		r := &results[i]
		if r.err == nil {
			if winner != nil {
				t.Fatalf("multiple concurrent calls succeeded for %q: %+v and %+v", sharedID, *winner, *r)
			}
			winner = r
			continue
		}
		var rpcErr *ipc.RPCError
		if !errors.As(r.err, &rpcErr) || rpcErr.Code != ipc.CodeConflict {
			t.Fatalf("loser %d (%s) got err=%v, want CodeConflict", i, r.kind, r.err)
		}
	}
	if winner == nil {
		t.Fatalf("expected exactly one winner for %q, got none", sharedID)
	}
	if winner.kind == "oauth" {
		h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
			SessionID:         winner.sessionID,
			CodeOrCallbackURL: "race-win-code",
		}, nil)
		c, err := h.vault.Get("acct-" + sharedID)
		if err != nil || !strings.Contains(c.TokenJSON, "dup-tok-111") {
			t.Fatalf("oauth winner credentials corrupted: err=%v creds=%+v", err, c)
		}
	} else {
		c, err := h.vault.Get("acct-" + sharedID)
		if err != nil || c.WebDAVPass != "race-dav-pass" {
			t.Fatalf("webdav winner credentials corrupted: err=%v creds=%+v", err, c)
		}
	}

	// finalizeOAuth must not delete an existing account's vault entry if CreateAccount fails.
	const preexistID = "dup-preexist-id"
	var preStart ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		AccountID:    preexistID,
		Provider:     "gdrive",
		DisplayName:  "Preexist OAuth",
		ClientID:     "pre-cid",
		ClientSecret: "pre-csec",
		AuthURL:      tokenSrv.URL + "/auth",
		TokenURL:     tokenSrv.URL + "/token",
		Headless:     true,
	}, &preStart)

	if err := h.vault.Set("acct-"+preexistID, credentials.Credentials{
		WebDAVURL:  dav.server.URL,
		WebDAVPass: "keep-existing-pass",
	}); err != nil {
		t.Fatalf("vault.Set preexist: %v", err)
	}
	if _, err := h.store.CreateAccount(context.Background(), state.Account{
		ID:            preexistID,
		Provider:      "webdav",
		DisplayName:   "Existing Account",
		CredentialKey: "acct-" + preexistID,
		Status:        "active",
	}); err != nil {
		t.Fatalf("store.CreateAccount preexist: %v", err)
	}

	if err := h.call(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         preStart.SessionID,
		CodeOrCallbackURL: "preexist-code",
	}, nil); err == nil {
		t.Fatalf("expected complete_oauth to fail when account already exists")
	}
	if _, err := h.vault.Get("acct-" + preexistID); err != nil {
		t.Fatalf("finalizeOAuth deleted existing account vault entry: %v", err)
	}
}

func TestRPC_RedactionRegexesAndSecretVariants(t *testing.T) {
	dataDir := t.TempDir()
	openRes, err := state.Open(context.Background(), filepath.Join(dataDir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	store := openRes.Store
	t.Cleanup(func() { _ = store.Close() })

	rawKey := bytes.Repeat([]byte{0x33}, 32)
	keyEnv := "INSYNC_ALT_REDACT_TEST_KEY_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Setenv(keyEnv, base64.StdEncoding.EncodeToString(rawKey))
	vault, err := credentials.OpenVault(filepath.Join(dataDir, "credentials.enc"), credentials.NewEnvKeyProvider(keyEnv, nil))
	if err != nil {
		t.Fatalf("OpenVault: %v", err)
	}

	var factoryErr error
	coord, err := engine.NewCoordinator(engine.Options{
		Store:                 store,
		StoreFactory:          func(context.Context, state.Account, state.Mapping) (backend.RemoteStore, error) { return nil, factoryErr },
		ProgressBus:           engine.NewProgressBus(),
		TolerateStartupErrors: true,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	if err := coord.Start(context.Background()); err != nil {
		t.Fatalf("coord.Start: %v", err)
	}
	t.Cleanup(func() { _ = coord.Stop(context.Background()) })

	endpoint := filepath.Join(dataDir, "redact.sock")
	if os.PathSeparator == '\\' {
		endpoint = `\\.\pipe\insync-alt-rpc-redact-` + uuid.NewString()
	}
	srv, err := rpc.NewServer(rpc.Options{
		Store:        store,
		Vault:        vault,
		StoreFactory: func(context.Context, state.Account, state.Mapping) (backend.RemoteStore, error) { return nil, factoryErr },
		Coordinator:  coord,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := ipc.Listen(endpoint)
	if err != nil {
		t.Fatalf("ipc.Listen: %v", err)
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(serveCtx, ln) }()
	client, err := ipc.DialClient(context.Background(), endpoint)
	if err != nil {
		cancelServe()
		_ = srv.Close()
		<-serveDone
		t.Fatalf("DialClient: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		cancelServe()
		_ = srv.Close()
		<-serveDone
	})

	shortSecret := "sec-short"
	longSecret := "sec-short-extended-999"
	specialSecret := "p@ss word/+=secret&1"

	var acct1 ipc.AddWebDAVResult
	if err := client.Call(context.Background(), ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		URL:         "https://example.com/dav",
		User:        "u",
		Password:    shortSecret,
		BearerToken: longSecret,
	}, &acct1); err != nil {
		t.Fatalf("add acct1: %v", err)
	}

	var acct2 ipc.AddWebDAVResult
	if err := client.Call(context.Background(), ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		URL:      "https://example.com/dav2",
		User:     "u",
		Password: specialSecret,
	}, &acct2); err != nil {
		t.Fatalf("add acct2: %v", err)
	}

	callExpectErr := func(accountID string) string {
		t.Helper()
		err := client.Call(context.Background(), ipc.MethodRemoteListTree, ipc.RemoteListTreeParams{AccountID: accountID}, nil)
		var rpcErr *ipc.RPCError
		if !errors.As(err, &rpcErr) {
			t.Fatalf("expected *RPCError, got %T: %v", err, err)
		}
		return rpcErr.Message
	}

	// JSON escaped quotes, token_json, bare token=, and overlapping substring secrets.
	factoryErr = errors.New(`{"access_token":"abc\"def-secret-tail","token_json":"{\"access_token\":\"nested-tok-123\"}"} https://example.com/cb?token=bare-tok-987&ok=1 a=` + longSecret + ` b=` + shortSecret)
	msg := callExpectErr(acct1.Account.ID)
	want := `{"access_token":"[REDACTED]","token_json":"[REDACTED]"} https://example.com/cb?token=[REDACTED]&ok=1 a=[REDACTED] b=[REDACTED]`
	if msg != want {
		t.Fatalf("redacted msg =\n%s\nwant:\n%s", msg, want)
	}
	for _, leaked := range []string{"def-secret-tail", "nested-tok-123", "bare-tok-987", "extended-999", shortSecret} {
		if strings.Contains(msg, leaked) {
			t.Fatalf("message leaked %q: %s", leaked, msg)
		}
	}

	// QueryEscape and PathEscape variants alongside raw secret.
	factoryErr = errors.New("q=" + url.QueryEscape(specialSecret) + " p=" + url.PathEscape(specialSecret) + " raw=" + specialSecret)
	msg2 := callExpectErr(acct2.Account.ID)
	want2 := "q=[REDACTED] p=[REDACTED] raw=[REDACTED]"
	if msg2 != want2 {
		t.Fatalf("encoded redacted msg = %q, want %q", msg2, want2)
	}
}

func TestRPC_WebDAVReauthRollsBackVaultOnUpdateFailure(t *testing.T) {
	h := newRPCHarness(t)
	dav := newTestDAVServer(t, "alice", "orig-dav-pass-111")

	t.Run("restores previous credentials on UpdateAccount failure", func(t *testing.T) {
		acct := h.addWebDAVAccount("Orig Name", dav.server.URL, "alice", "orig-dav-pass-111")
		credKey := "acct-" + acct.ID

		if _, err := h.store.WriterDB().Exec(`CREATE TRIGGER fail_acct_update BEFORE UPDATE ON accounts BEGIN SELECT RAISE(ABORT, 'forced update failure'); END;`); err != nil {
			t.Fatalf("create trigger: %v", err)
		}
		defer func() {
			_, _ = h.store.WriterDB().Exec(`DROP TRIGGER IF EXISTS fail_acct_update;`)
		}()

		h.expectRPCCode(ipc.MethodAccountReauth, ipc.AccountReauthParams{
			AccountID:   acct.ID,
			DisplayName: "Should Roll Back",
			Password:    "new-dav-pass-222",
		}, ipc.CodeInternalError)

		creds, err := h.vault.Get(credKey)
		if err != nil {
			t.Fatalf("vault.Get after rollback: %v", err)
		}
		if creds.WebDAVPass != "orig-dav-pass-111" {
			t.Fatalf("WebDAVPass = %q, want orig-dav-pass-111", creds.WebDAVPass)
		}
		stored, err := h.store.GetAccount(context.Background(), acct.ID)
		if err != nil {
			t.Fatalf("GetAccount: %v", err)
		}
		if stored.DisplayName != "Orig Name" {
			t.Fatalf("DisplayName = %q, want Orig Name", stored.DisplayName)
		}
	})

	t.Run("deletes newly written credentials when none existed before", func(t *testing.T) {
		acct := h.addWebDAVAccount("Missing Creds", dav.server.URL, "alice", "seed-pass")
		credKey := "acct-" + acct.ID
		if err := h.vault.Delete(credKey); err != nil {
			t.Fatalf("vault.Delete seed: %v", err)
		}

		if _, err := h.store.WriterDB().Exec(`CREATE TRIGGER fail_acct_update_2 BEFORE UPDATE ON accounts BEGIN SELECT RAISE(ABORT, 'forced update failure 2'); END;`); err != nil {
			t.Fatalf("create trigger: %v", err)
		}
		defer func() {
			_, _ = h.store.WriterDB().Exec(`DROP TRIGGER IF EXISTS fail_acct_update_2;`)
		}()

		h.expectRPCCode(ipc.MethodAccountReauth, ipc.AccountReauthParams{
			AccountID: acct.ID,
			URL:       dav.server.URL,
			User:      "alice",
			Password:  "orphan-pass-333",
		}, ipc.CodeInternalError)

		if _, err := h.vault.Get(credKey); !errors.Is(err, credentials.ErrNotFound) {
			t.Fatalf("expected ErrNotFound after rollback of missing prior creds, got %v", err)
		}
	})
}

func TestRPC_MappingUpdateRollbackOnReloadFailure(t *testing.T) {
	dataDir := t.TempDir()
	openRes, err := state.Open(context.Background(), filepath.Join(dataDir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	store := openRes.Store
	t.Cleanup(func() { _ = store.Close() })

	rawKey := bytes.Repeat([]byte{0x77}, 32)
	keyEnv := "INSYNC_ALT_MAP_RB_KEY_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Setenv(keyEnv, base64.StdEncoding.EncodeToString(rawKey))
	vault, err := credentials.OpenVault(filepath.Join(dataDir, "credentials.enc"), credentials.NewEnvKeyProvider(keyEnv, nil))
	if err != nil {
		t.Fatalf("OpenVault: %v", err)
	}
	mgr, err := rcloneadapter.NewManager(rcloneadapter.ManagerOptions{Credentials: vault, LowLevelRetries: 1})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	origDir := filepath.Join(t.TempDir(), "orig")
	badDir := filepath.Join(t.TempDir(), "bad")
	for _, d := range []string{origDir, badDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", d, err)
		}
	}

	baseFactory := mgr.StoreFactory()
	guardedFactory := func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
		if filepath.Clean(mapping.LocalRoot) == filepath.Clean(badDir) {
			return nil, errors.New("reload rejected for badDir")
		}
		return baseFactory(ctx, account, mapping)
	}

	coord, err := engine.NewCoordinator(engine.Options{
		Store:                 store,
		StoreFactory:          guardedFactory,
		ProgressBus:           engine.NewProgressBus(),
		WorkerCount:           2,
		DebounceWindow:        100 * time.Millisecond,
		ReconcileInterval:     10 * time.Minute,
		TolerateStartupErrors: false,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	if err := coord.Start(context.Background()); err != nil {
		t.Fatalf("coord.Start: %v", err)
	}
	t.Cleanup(func() { _ = coord.Stop(context.Background()) })

	endpoint := filepath.Join(dataDir, "map-rb.sock")
	if os.PathSeparator == '\\' {
		endpoint = `\\.\pipe\insync-alt-rpc-map-rb-` + uuid.NewString()
	}
	srv, err := rpc.NewServer(rpc.Options{
		Store:        store,
		Vault:        vault,
		StoreFactory: guardedFactory,
		Coordinator:  coord,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := ipc.Listen(endpoint)
	if err != nil {
		t.Fatalf("ipc.Listen: %v", err)
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(serveCtx, ln) }()
	client, err := ipc.DialClient(context.Background(), endpoint)
	if err != nil {
		cancelServe()
		_ = srv.Close()
		<-serveDone
		t.Fatalf("DialClient: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		cancelServe()
		_ = srv.Close()
		<-serveDone
	})

	dav := newTestDAVServer(t, "alice", "rb-dav-pass")
	var acctRes ipc.AddWebDAVResult
	if err := client.Call(context.Background(), ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		URL:      dav.server.URL,
		User:     "alice",
		Password: "rb-dav-pass",
	}, &acctRes); err != nil {
		t.Fatalf("add webdav: %v", err)
	}

	var mp ipc.MappingInfo
	if err := client.Call(context.Background(), ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:       acctRes.Account.ID,
		LocalRoot:       origDir,
		RemoteRoot:      "good-remote",
		Mode:            state.ModeTwoWay,
		PollIntervalSec: 45,
	}, &mp); err != nil {
		t.Fatalf("mapping.create: %v", err)
	}

	newPoll := 120
	err = client.Call(context.Background(), ipc.MethodMappingUpdate, ipc.MappingUpdateParams{
		MappingID:       mp.ID,
		LocalRoot:       &badDir,
		PollIntervalSec: &newPoll,
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "reload rejected for badDir") {
		t.Fatalf("expected reload rejection error, got %v", err)
	}

	stored, err := store.GetMapping(context.Background(), mp.ID)
	if err != nil {
		t.Fatalf("GetMapping after rollback: %v", err)
	}
	if filepath.Clean(stored.LocalRoot) != filepath.Clean(origDir) || stored.PollIntervalSec != 45 || stored.RemoteRoot != "good-remote" {
		t.Fatalf("mapping was not rolled back in SQLite: %+v", stored)
	}
	if st := coord.MappingState(mp.ID); st == "" {
		t.Fatalf("expected mapping actor to be restored after rollback, got empty state")
	}

	if err := os.WriteFile(filepath.Join(origDir, "still-active.txt"), []byte("rolled-back-ok"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := client.Call(context.Background(), ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil); err != nil {
		t.Fatalf("sync.trigger_scan after rollback: %v", err)
	}
	if data, ok := dav.readFile("good-remote/still-active.txt"); !ok || string(data) != "rolled-back-ok" {
		t.Fatalf("expected file uploaded via restored actor, got (%q, %v)", string(data), ok)
	}
}

type gatingRemoteStore struct {
	backend.RemoteStore
	gate        *atomic.Bool
	enteredOnce *atomic.Bool
	entered     chan struct{}
	release     chan struct{}
}

func (g *gatingRemoteStore) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	if g.gate.Load() && g.enteredOnce.CompareAndSwap(false, true) {
		close(g.entered)
		select {
		case <-g.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return g.RemoteStore.List(ctx, remoteRelRoot)
}

func TestRPC_ConcurrentRequestsOnSingleConnection(t *testing.T) {
	dataDir := t.TempDir()
	openRes, err := state.Open(context.Background(), filepath.Join(dataDir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	store := openRes.Store
	t.Cleanup(func() { _ = store.Close() })

	rawKey := bytes.Repeat([]byte{0x61}, 32)
	keyEnv := "INSYNC_ALT_RPC_CONC_KEY_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Setenv(keyEnv, base64.StdEncoding.EncodeToString(rawKey))
	vault, err := credentials.OpenVault(filepath.Join(dataDir, "credentials.enc"), credentials.NewEnvKeyProvider(keyEnv, nil))
	if err != nil {
		t.Fatalf("OpenVault: %v", err)
	}
	mgr, err := rcloneadapter.NewManager(rcloneadapter.ManagerOptions{Credentials: vault, LowLevelRetries: 1})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}

	var gate, enteredOnce atomic.Bool
	entered := make(chan struct{})
	release := make(chan struct{})
	baseFactory := mgr.StoreFactory()
	factory := func(ctx context.Context, acct state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
		inner, err := baseFactory(ctx, acct, mapping)
		if err != nil {
			return nil, err
		}
		return &gatingRemoteStore{
			RemoteStore: inner,
			gate:        &gate,
			enteredOnce: &enteredOnce,
			entered:     entered,
			release:     release,
		}, nil
	}

	coord, err := engine.NewCoordinator(engine.Options{
		Store:                 store,
		StoreFactory:          factory,
		ProgressBus:           engine.NewProgressBus(),
		WorkerCount:           2,
		DebounceWindow:        100 * time.Millisecond,
		ReconcileInterval:     10 * time.Minute,
		TolerateStartupErrors: true,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	if err := coord.Start(context.Background()); err != nil {
		t.Fatalf("coord.Start: %v", err)
	}
	t.Cleanup(func() { _ = coord.Stop(context.Background()) })

	endpoint := filepath.Join(dataDir, "conc.sock")
	if os.PathSeparator == '\\' {
		endpoint = `\\.\pipe\insync-alt-rpc-conc-` + uuid.NewString()
	}
	srv, err := rpc.NewServer(rpc.Options{
		Store:        store,
		Vault:        vault,
		StoreFactory: factory,
		Coordinator:  coord,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := ipc.Listen(endpoint)
	if err != nil {
		t.Fatalf("ipc.Listen: %v", err)
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(serveCtx, ln) }()
	client, err := ipc.DialClient(context.Background(), endpoint)
	if err != nil {
		cancelServe()
		_ = srv.Close()
		<-serveDone
		t.Fatalf("DialClient: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		cancelServe()
		_ = srv.Close()
		<-serveDone
	})

	dav := newTestDAVServer(t, "alice", "conc-pass")
	var acctRes ipc.AddWebDAVResult
	if err := client.Call(context.Background(), ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		URL:      dav.server.URL,
		User:     "alice",
		Password: "conc-pass",
	}, &acctRes); err != nil {
		t.Fatalf("add webdav: %v", err)
	}

	localDir := filepath.Join(t.TempDir(), "local")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	var mp ipc.MappingInfo
	if err := client.Call(context.Background(), ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:  acctRes.Account.ID,
		LocalRoot:  localDir,
		RemoteRoot: "conc-remote",
		Mode:       state.ModeTwoWay,
	}, &mp); err != nil {
		t.Fatalf("mapping.create: %v", err)
	}
	if err := client.Call(context.Background(), ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil); err != nil {
		t.Fatalf("warm sync.trigger_scan: %v", err)
	}

	gate.Store(true)
	scanDone := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		scanDone <- client.Call(ctx, ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for sync.trigger_scan to block in List")
	}

	// While sync.trigger_scan is blocked on this same IPC connection, daemon.ping must complete immediately.
	pingCtx, pingCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer pingCancel()
	var pingRes ipc.PingResult
	if err := client.Call(pingCtx, ipc.MethodDaemonPing, nil, &pingRes); err != nil {
		close(release)
		t.Fatalf("concurrent daemon.ping blocked/failed while trigger_scan active: %v", err)
	}
	if !pingRes.OK {
		close(release)
		t.Fatalf("ping OK = false")
	}

	// mapping.pause on the same connection must also complete promptly without head-of-line blocking.
	pauseCtx, pauseCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer pauseCancel()
	var pausedInfo ipc.MappingInfo
	if err := client.Call(pauseCtx, ipc.MethodMappingPause, ipc.MappingIDParams{MappingID: mp.ID}, &pausedInfo); err != nil {
		close(release)
		t.Fatalf("concurrent mapping.pause failed while trigger_scan active: %v", err)
	}
	if !pausedInfo.Paused {
		close(release)
		t.Fatalf("expected Paused=true, got %+v", pausedInfo)
	}

	close(release)
	select {
	case <-scanDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for blocked sync.trigger_scan to unwind")
	}
}

func TestRPC_MappingUpdateRootChangeResetsStateWithoutDeletingFiles(t *testing.T) {
	h := newRPCHarness(t)
	dav := newTestDAVServer(t, "alice", "root-pass")
	acct := h.addWebDAVAccount("Root Reset", dav.server.URL, "alice", "root-pass")

	localA := filepath.Join(t.TempDir(), "localA")
	localB := filepath.Join(t.TempDir(), "localB")
	for _, d := range []string{localA, localB} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatalf("MkdirAll(%q): %v", d, err)
		}
	}
	if err := os.WriteFile(filepath.Join(localA, "a.txt"), []byte("from-localA"), 0o644); err != nil {
		t.Fatalf("WriteFile a.txt: %v", err)
	}
	dav.writeFile(t, "rem/r.txt", []byte("from-remote"))

	var mp ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:  acct.ID,
		LocalRoot:  localA,
		RemoteRoot: "rem",
		Mode:       state.ModeTwoWay,
	}, &mp)
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)

	if _, ok := dav.readFile("rem/a.txt"); !ok {
		t.Fatal("expected rem/a.txt uploaded before root update")
	}
	if _, err := h.store.CreateConflict(context.Background(), state.Conflict{
		ID:        uuid.NewString(),
		MappingID: mp.ID,
		RelPath:   "stale.txt",
		NormKey:   "stale.txt",
		Kind:      "both_modified",
		Status:    state.ConflictPending,
		CreatedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("CreateConflict: %v", err)
	}

	// Switch LocalRoot from localA to empty localB while keeping RemoteRoot unchanged.
	h.mustCall(ipc.MethodMappingUpdate, ipc.MappingUpdateParams{
		MappingID: mp.ID,
		LocalRoot: &localB,
	}, &mp)

	conflicts, err := h.store.ListConflicts(context.Background(), mp.ID, "")
	if err != nil {
		t.Fatalf("ListConflicts: %v", err)
	}
	if len(conflicts) != 0 {
		t.Fatalf("expected stale conflicts cleared on root change, got %+v", conflicts)
	}

	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)

	for _, rel := range []string{"a.txt", "r.txt"} {
		if _, ok := dav.readFile("rem/" + rel); !ok {
			t.Fatalf("unchanged remote file rem/%s was deleted during root change", rel)
		}
		if _, err := os.Stat(filepath.Join(localB, rel)); err != nil {
			t.Fatalf("expected rem/%s downloaded into new local root %s: %v", rel, localB, err)
		}
	}
}

func TestRPC_MappingResumeAndEmptyGlobalPauseEvents(t *testing.T) {
	h := newRPCHarness(t)
	sub, err := ipc.DialClient(context.Background(), h.endpoint)
	if err != nil {
		t.Fatalf("DialClient sub: %v", err)
	}
	t.Cleanup(func() { _ = sub.Close() })

	var subRes ipc.SubscribeResult
	if err := sub.Call(context.Background(), ipc.MethodDaemonSubscribe, ipc.SubscribeParams{
		Events: []string{ipc.EventStateChanged},
	}, &subRes); err != nil {
		t.Fatalf("daemon.subscribe: %v", err)
	}

	waitGlobalState := func(want string) {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case ev, ok := <-sub.Events():
				if !ok {
					t.Fatalf("subscription closed waiting for global state %q", want)
				}
				if ev.Method != ipc.EventStateChanged {
					continue
				}
				var sc ipc.StateChangedEvent
				if err := json.Unmarshal(ev.Params, &sc); err != nil {
					t.Fatalf("unmarshal StateChangedEvent: %v", err)
				}
				if sc.MappingID == "" && sc.State == want {
					return
				}
			case <-deadline:
				t.Fatalf("timed out waiting for global event.state_changed %q", want)
			}
		}
	}

	// Zero-mapping sync.pause_all / sync.resume_all still emits global state events.
	h.mustCall(ipc.MethodSyncPauseAll, nil, nil)
	waitGlobalState("paused")

	var st ipc.DaemonStatusResult
	h.mustCall(ipc.MethodDaemonStatus, nil, &st)
	if !st.GlobalPaused || st.State != "paused" {
		t.Fatalf("after pause_all got GlobalPaused=%v State=%q", st.GlobalPaused, st.State)
	}

	h.mustCall(ipc.MethodSyncResumeAll, nil, nil)
	waitGlobalState("idle")

	h.mustCall(ipc.MethodDaemonStatus, nil, &st)
	if st.GlobalPaused || st.State != "idle" {
		t.Fatalf("after resume_all got GlobalPaused=%v State=%q", st.GlobalPaused, st.State)
	}

	// Per-mapping resume after pause_all must clear GlobalPaused.
	dav := newTestDAVServer(t, "alice", "gp-pass")
	acct := h.addWebDAVAccount("GP", dav.server.URL, "alice", "gp-pass")
	localDir := filepath.Join(t.TempDir(), "local")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	var mp ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:  acct.ID,
		LocalRoot:  localDir,
		RemoteRoot: "gp-rem",
		Mode:       state.ModeTwoWay,
	}, &mp)

	h.mustCall(ipc.MethodSyncPauseAll, nil, nil)
	h.mustCall(ipc.MethodMappingResume, ipc.MappingIDParams{MappingID: mp.ID}, &mp)
	if mp.Paused {
		t.Fatalf("expected resumed mapping Paused=false, got %+v", mp)
	}

	h.mustCall(ipc.MethodDaemonStatus, nil, &st)
	if st.GlobalPaused || st.State == "paused" {
		t.Fatalf("expected GlobalPaused cleared after mapping.resume, got GlobalPaused=%v State=%q", st.GlobalPaused, st.State)
	}
}

type dirListerMockRemote struct {
	listCalls    atomic.Int32
	listDirCalls atomic.Int32
}

func (m *dirListerMockRemote) Capabilities() backend.Capabilities {
	return backend.Capabilities{}
}

func (m *dirListerMockRemote) List(_ context.Context, _ string) ([]backend.RemoteEntry, error) {
	m.listCalls.Add(1)
	return []backend.RemoteEntry{
		{RelPath: "docs/sub", NormKey: "docs/sub", IsDir: true},
		{RelPath: "docs/sub/deep.txt", NormKey: "docs/sub/deep.txt", Size: 4},
		{RelPath: "docs/top.txt", NormKey: "docs/top.txt", Size: 3},
	}, nil
}

func (m *dirListerMockRemote) ListDir(_ context.Context, _ string) ([]backend.RemoteEntry, error) {
	m.listDirCalls.Add(1)
	return []backend.RemoteEntry{
		{RelPath: "docs/sub", NormKey: "docs/sub", IsDir: true},
		{RelPath: "docs/top.txt", NormKey: "docs/top.txt", Size: 3},
	}, nil
}

func (m *dirListerMockRemote) Stat(_ context.Context, _ string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrNotFound
}

func (m *dirListerMockRemote) Upload(_ context.Context, _ string, _ io.Reader, _ int64, _ time.Time, _ backend.ProgressFunc) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, errors.New("unused")
}

func (m *dirListerMockRemote) Download(_ context.Context, _ string, _ io.Writer, _ backend.ProgressFunc) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, errors.New("unused")
}

func (m *dirListerMockRemote) Move(_ context.Context, _, _ string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, errors.New("unused")
}

func (m *dirListerMockRemote) Mkdir(_ context.Context, _ string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, errors.New("unused")
}

func (m *dirListerMockRemote) Delete(_ context.Context, _ string) error {
	return errors.New("unused")
}

func (m *dirListerMockRemote) WatchChanges(_ context.Context) (<-chan backend.ChangeEvent, error) {
	return nil, errors.New("unsupported")
}

func TestRPC_RemoteListTreeUsesDirListerWhenNonRecursive(t *testing.T) {
	dataDir := t.TempDir()
	openRes, err := state.Open(context.Background(), filepath.Join(dataDir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	store := openRes.Store
	t.Cleanup(func() { _ = store.Close() })

	rawKey := bytes.Repeat([]byte{0x65}, 32)
	keyEnv := "INSYNC_ALT_DL_KEY_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Setenv(keyEnv, base64.StdEncoding.EncodeToString(rawKey))
	vault, err := credentials.OpenVault(filepath.Join(dataDir, "credentials.enc"), credentials.NewEnvKeyProvider(keyEnv, nil))
	if err != nil {
		t.Fatalf("OpenVault: %v", err)
	}

	mockRemote := &dirListerMockRemote{}
	factory := func(_ context.Context, _ state.Account, _ state.Mapping) (backend.RemoteStore, error) {
		return mockRemote, nil
	}
	coord, err := engine.NewCoordinator(engine.Options{
		Store:        store,
		StoreFactory: factory,
		ProgressBus:  engine.NewProgressBus(),
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	if err := coord.Start(context.Background()); err != nil {
		t.Fatalf("coord.Start: %v", err)
	}
	t.Cleanup(func() { _ = coord.Stop(context.Background()) })

	endpoint := filepath.Join(dataDir, "dl.sock")
	if os.PathSeparator == '\\' {
		endpoint = `\\.\pipe\insync-alt-rpc-dl-` + uuid.NewString()
	}
	srv, err := rpc.NewServer(rpc.Options{
		Store:        store,
		Vault:        vault,
		StoreFactory: factory,
		Coordinator:  coord,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := ipc.Listen(endpoint)
	if err != nil {
		t.Fatalf("ipc.Listen: %v", err)
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(serveCtx, ln) }()
	client, err := ipc.DialClient(context.Background(), endpoint)
	if err != nil {
		cancelServe()
		_ = srv.Close()
		<-serveDone
		t.Fatalf("DialClient: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		cancelServe()
		_ = srv.Close()
		<-serveDone
	})

	acctID := uuid.NewString()
	if err := vault.Set("acct-"+acctID, credentials.Credentials{TokenJSON: `{}`}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}
	if _, err := store.CreateAccount(context.Background(), state.Account{
		ID:            acctID,
		Provider:      "onedrive",
		DisplayName:   "Mock DirLister",
		CredentialKey: "acct-" + acctID,
		Status:        "active",
	}); err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}

	var nonRec ipc.RemoteListTreeResult
	if err := client.Call(context.Background(), ipc.MethodRemoteListTree, ipc.RemoteListTreeParams{
		AccountID: acctID,
		Path:      "docs",
		Recursive: false,
	}, &nonRec); err != nil {
		t.Fatalf("remote.list_tree non-recursive: %v", err)
	}
	if mockRemote.listDirCalls.Load() != 1 || mockRemote.listCalls.Load() != 0 {
		t.Fatalf("expected ListDir=1 List=0, got ListDir=%d List=%d", mockRemote.listDirCalls.Load(), mockRemote.listCalls.Load())
	}
	if len(nonRec.Entries) != 2 {
		t.Fatalf("non-recursive entries len = %d, want 2: %+v", len(nonRec.Entries), nonRec.Entries)
	}

	var rec ipc.RemoteListTreeResult
	if err := client.Call(context.Background(), ipc.MethodRemoteListTree, ipc.RemoteListTreeParams{
		AccountID: acctID,
		Path:      "docs",
		Recursive: true,
	}, &rec); err != nil {
		t.Fatalf("remote.list_tree recursive: %v", err)
	}
	if mockRemote.listCalls.Load() != 1 {
		t.Fatalf("expected List=1 on recursive call, got %d", mockRemote.listCalls.Load())
	}
	if len(rec.Entries) != 3 {
		t.Fatalf("recursive entries len = %d, want 3: %+v", len(rec.Entries), rec.Entries)
	}
}

func TestRPC_ActivityAddedEventsCarryPositiveID(t *testing.T) {
	h := newRPCHarness(t)
	sub, err := ipc.DialClient(context.Background(), h.endpoint)
	if err != nil {
		t.Fatalf("DialClient sub: %v", err)
	}
	t.Cleanup(func() { _ = sub.Close() })

	var subRes ipc.SubscribeResult
	if err := sub.Call(context.Background(), ipc.MethodDaemonSubscribe, ipc.SubscribeParams{
		Events: []string{ipc.EventActivityAdded},
	}, &subRes); err != nil {
		t.Fatalf("daemon.subscribe: %v", err)
	}

	tokSrv := newOAuthTokenServer(t, "act-tok-1", "act-ref-1")
	var startRes ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		Provider:    "dropbox",
		DisplayName: "Activity Test",
		AuthURL:     tokSrv.URL + "/auth",
		TokenURL:    tokSrv.URL + "/token",
		Headless:    true,
	}, &startRes)

	var doneRes ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         startRes.SessionID,
		CodeOrCallbackURL: "auth-code-1",
	}, &doneRes)

	waitActivity := func(wantKind string) ipc.ActivityAddedEvent {
		t.Helper()
		deadline := time.After(3 * time.Second)
		for {
			select {
			case ev, ok := <-sub.Events():
				if !ok {
					t.Fatalf("subscription closed waiting for %q", wantKind)
				}
				if ev.Method != ipc.EventActivityAdded {
					continue
				}
				var actEv ipc.ActivityAddedEvent
				if err := json.Unmarshal(ev.Params, &actEv); err != nil {
					t.Fatalf("unmarshal ActivityAddedEvent: %v", err)
				}
				if actEv.Activity.Kind == wantKind {
					return actEv
				}
			case <-deadline:
				t.Fatalf("timed out waiting for activity %q", wantKind)
			}
		}
	}

	connEv := waitActivity("account_connected")
	if connEv.Activity.ID <= 0 {
		t.Fatalf("expected connected Activity.ID > 0, got %+v", connEv.Activity)
	}

	reauthSrv := newOAuthTokenServer(t, "act-tok-2", "act-ref-2")
	var reauthRes ipc.AccountReauthResult
	h.mustCall(ipc.MethodAccountReauth, ipc.AccountReauthParams{
		AccountID: doneRes.Account.ID,
		AuthURL:   reauthSrv.URL + "/auth",
		TokenURL:  reauthSrv.URL + "/token",
		Headless:  true,
	}, &reauthRes)

	var reauthDone ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         reauthRes.OAuth.SessionID,
		CodeOrCallbackURL: "auth-code-2",
	}, &reauthDone)

	reauthEv := waitActivity("account_reauthed")
	if reauthEv.Activity.ID <= connEv.Activity.ID {
		t.Fatalf("expected reauth Activity.ID (%d) > connected ID (%d)", reauthEv.Activity.ID, connEv.Activity.ID)
	}

	var listRes ipc.ActivityListResult
	h.mustCall(ipc.MethodActivityList, ipc.ActivityListParams{Limit: 10}, &listRes)
	found := map[int64]bool{}
	for _, it := range listRes.Activities {
		found[it.ID] = true
	}
	if !found[connEv.Activity.ID] || !found[reauthEv.Activity.ID] {
		t.Fatalf("activity.list missing event IDs %d / %d: %+v", connEv.Activity.ID, reauthEv.Activity.ID, listRes.Activities)
	}
}

func TestRPC_RemoteListDrivesAndSearchSites(t *testing.T) {
	h := newRPCHarness(t)

	// Missing account_id and missing query validation errors.
	h.expectRPCCode(ipc.MethodRemoteListDrives, ipc.RemoteListDrivesParams{}, ipc.CodeInvalidParams)
	h.expectRPCCode(ipc.MethodRemoteSearchSites, ipc.RemoteSearchSitesParams{}, ipc.CodeInvalidParams)

	const secretPass = "dav-secret-discover-999"
	const secretProxyPass = "proxy-secret-discover-888"
	dav := newTestDAVServer(t, "alice", secretPass)
	var addRes ipc.AddWebDAVResult
	h.mustCall(ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		DisplayName: "Discover DAV",
		URL:         dav.server.URL,
		User:        "alice",
		Password:    secretPass,
		Proxy: &ipc.ProxyInput{
			Mode:     "socks5",
			Address:  "127.0.0.1:1080",
			Username: "puser",
			Password: secretProxyPass,
		},
	}, &addRes)
	acct := addRes.Account

	h.expectRPCCode(ipc.MethodRemoteSearchSites, ipc.RemoteSearchSitesParams{
		AccountID: acct.ID,
		Query:     "   ",
	}, ipc.CodeInvalidParams)
	h.expectRPCCode(ipc.MethodRemoteListDrives, ipc.RemoteListDrivesParams{
		AccountID: "missing-acct",
	}, ipc.CodeNotFound)
	h.expectRPCCode(ipc.MethodRemoteSearchSites, ipc.RemoteSearchSitesParams{
		AccountID: "missing-acct",
		Query:     "eng",
	}, ipc.CodeNotFound)

	// Successful remote.list_drives & remote.search_sites with trimmed arguments and full metadata.
	h.discoverer.mu.Lock()
	h.discoverer.drives = []backend.RemoteDrive{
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
	}
	h.discoverer.sites = []backend.RemoteSite{
		{
			ID:     "site-eng",
			Name:   "Engineering Hub",
			WebURL: "https://contoso.sharepoint.com/sites/eng",
		},
	}
	h.discoverer.mu.Unlock()

	var drivesRes ipc.RemoteListDrivesResult
	h.mustCall(ipc.MethodRemoteListDrives, ipc.RemoteListDrivesParams{
		AccountID: acct.ID,
		SiteID:    "  site-eng  ",
	}, &drivesRes)
	if len(drivesRes.Drives) != 2 {
		t.Fatalf("drives len = %d, want 2: %+v", len(drivesRes.Drives), drivesRes.Drives)
	}
	if drivesRes.Drives[0].Name != "Personal" || !drivesRes.Drives[0].IsDefault {
		t.Fatalf("unexpected default drive: %+v", drivesRes.Drives[0])
	}
	gotShared := drivesRes.Drives[1]
	if gotShared.ID != "drv-shared-1" ||
		gotShared.DriveType != "documentLibrary" ||
		gotShared.RootID != "root-node-7" ||
		gotShared.Name != "Project Docs" ||
		gotShared.WebURL != "https://contoso.sharepoint.com/sites/eng/Docs" ||
		gotShared.Owner != "Alice" ||
		!gotShared.ReadOnly ||
		!gotShared.IsShared ||
		gotShared.IsDefault {
		t.Fatalf("unexpected shared drive DTO: %+v", gotShared)
	}

	var sitesRes ipc.RemoteSearchSitesResult
	h.mustCall(ipc.MethodRemoteSearchSites, ipc.RemoteSearchSitesParams{
		AccountID: acct.ID,
		Query:     "  eng  ",
	}, &sitesRes)
	if len(sitesRes.Sites) != 1 ||
		sitesRes.Sites[0].ID != "site-eng" ||
		sitesRes.Sites[0].Name != "Engineering Hub" ||
		sitesRes.Sites[0].WebURL != "https://contoso.sharepoint.com/sites/eng" {
		t.Fatalf("unexpected search sites result: %+v", sitesRes.Sites)
	}

	h.discoverer.mu.Lock()
	if len(h.discoverer.listCalls) != 1 || h.discoverer.listCalls[0].siteID != "site-eng" {
		t.Fatalf("unexpected listDrives calls: %+v", h.discoverer.listCalls)
	}
	if len(h.discoverer.searchCalls) != 1 || h.discoverer.searchCalls[0].query != "eng" {
		t.Fatalf("unexpected searchSites calls: %+v", h.discoverer.searchCalls)
	}

	// Errors containing account secrets must be redacted.
	h.discoverer.listErr = fmt.Errorf("%w: rejected pass=%s proxy=%s", backend.ErrAuthRequired, secretPass, secretProxyPass)
	h.discoverer.searchErr = fmt.Errorf("%w: site error pass=%s proxy=%s", backend.ErrPermissionDenied, secretPass, secretProxyPass)
	h.discoverer.mu.Unlock()

	listErr := h.expectRPCCode(ipc.MethodRemoteListDrives, ipc.RemoteListDrivesParams{AccountID: acct.ID}, ipc.CodeAuthRequired)
	for _, sec := range []string{secretPass, secretProxyPass} {
		if strings.Contains(listErr.Message, sec) {
			t.Fatalf("remote.list_drives error leaked secret %q: %q", sec, listErr.Message)
		}
	}

	searchErr := h.expectRPCCode(ipc.MethodRemoteSearchSites, ipc.RemoteSearchSitesParams{AccountID: acct.ID, Query: "eng"}, ipc.CodePermissionDenied)
	for _, sec := range []string{secretPass, secretProxyPass} {
		if strings.Contains(searchErr.Message, sec) {
			t.Fatalf("remote.search_sites error leaked secret %q: %q", sec, searchErr.Message)
		}
	}
}

type metadataMockRemote struct {
	entries []backend.RemoteEntry
}

func (m *metadataMockRemote) Capabilities() backend.Capabilities { return backend.Capabilities{} }
func (m *metadataMockRemote) List(_ context.Context, _ string) ([]backend.RemoteEntry, error) {
	return append([]backend.RemoteEntry(nil), m.entries...), nil
}
func (m *metadataMockRemote) ListDir(ctx context.Context, relRoot string) ([]backend.RemoteEntry, error) {
	return m.List(ctx, relRoot)
}
func (m *metadataMockRemote) Stat(_ context.Context, _ string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrNotFound
}
func (m *metadataMockRemote) Upload(_ context.Context, _ string, _ io.Reader, _ int64, _ time.Time, _ backend.ProgressFunc) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, errors.New("unused")
}
func (m *metadataMockRemote) Download(_ context.Context, _ string, _ io.Writer, _ backend.ProgressFunc) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, errors.New("unused")
}
func (m *metadataMockRemote) Move(_ context.Context, _, _ string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, errors.New("unused")
}
func (m *metadataMockRemote) Mkdir(_ context.Context, _ string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, errors.New("unused")
}
func (m *metadataMockRemote) Delete(_ context.Context, _ string) error {
	return errors.New("unused")
}
func (m *metadataMockRemote) WatchChanges(_ context.Context) (<-chan backend.ChangeEvent, error) {
	return nil, errors.New("unsupported")
}

func TestRPC_RemoteListTreeMetadataAndDriveFields(t *testing.T) {
	dataDir := t.TempDir()
	openRes, err := state.Open(context.Background(), filepath.Join(dataDir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	store := openRes.Store
	t.Cleanup(func() { _ = store.Close() })

	rawKey := bytes.Repeat([]byte{0x66}, 32)
	keyEnv := "INSYNC_ALT_TREE_META_KEY_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Setenv(keyEnv, base64.StdEncoding.EncodeToString(rawKey))
	vault, err := credentials.OpenVault(filepath.Join(dataDir, "credentials.enc"), credentials.NewEnvKeyProvider(keyEnv, nil))
	if err != nil {
		t.Fatalf("OpenVault: %v", err)
	}

	modTS := time.Date(2026, 12, 20, 8, 30, 0, 0, time.UTC)
	mockRemote := &metadataMockRemote{
		entries: []backend.RemoteEntry{
			{
				RelPath:   "SharedFolder",
				NormKey:   "sharedfolder",
				RemoteID:  "rid-folder",
				IsDir:     true,
				ModTime:   modTS,
				ReadOnly:  true,
				Owner:     "Alice",
				DriveID:   "drv-sharer-1",
				DriveType: "shared_folder",
				RootID:    "root-folder-42",
			},
			{
				RelPath:  "note.pdf",
				NormKey:  "note.pdf",
				RemoteID: "rid-file",
				IsDir:    false,
				Size:     2048,
				ModTime:  modTS,
				Owner:    "Bob",
			},
		},
	}

	var (
		mu          sync.Mutex
		seenMapping state.Mapping
	)
	factory := func(_ context.Context, _ state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
		mu.Lock()
		seenMapping = mapping
		mu.Unlock()
		return mockRemote, nil
	}

	coord, err := engine.NewCoordinator(engine.Options{
		Store:        store,
		StoreFactory: factory,
		ProgressBus:  engine.NewProgressBus(),
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	if err := coord.Start(context.Background()); err != nil {
		t.Fatalf("coord.Start: %v", err)
	}
	t.Cleanup(func() { _ = coord.Stop(context.Background()) })

	endpoint := filepath.Join(dataDir, "tree-meta.sock")
	if os.PathSeparator == '\\' {
		endpoint = `\\.\pipe\insync-alt-rpc-tree-meta-` + uuid.NewString()
	}
	srv, err := rpc.NewServer(rpc.Options{
		Store:        store,
		Vault:        vault,
		StoreFactory: factory,
		Coordinator:  coord,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := ipc.Listen(endpoint)
	if err != nil {
		t.Fatalf("ipc.Listen: %v", err)
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(serveCtx, ln) }()
	client, err := ipc.DialClient(context.Background(), endpoint)
	if err != nil {
		cancelServe()
		_ = srv.Close()
		<-serveDone
		t.Fatalf("DialClient: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		cancelServe()
		_ = srv.Close()
		<-serveDone
	})

	acctID := uuid.NewString()
	if err := vault.Set("acct-"+acctID, credentials.Credentials{TokenJSON: `{}`}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}
	if _, err := store.CreateAccount(context.Background(), state.Account{
		ID:            acctID,
		Provider:      "gdrive",
		DisplayName:   "Meta Drive",
		CredentialKey: "acct-" + acctID,
		Status:        "active",
	}); err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}

	var res ipc.RemoteListTreeResult
	if err := client.Call(context.Background(), ipc.MethodRemoteListTree, ipc.RemoteListTreeParams{
		AccountID:       acctID,
		RemoteDriveID:   "  drv-123  ",
		RemoteDriveType: "  shared_with_me  ",
		RemoteRootID:    "  root-999  ",
		Recursive:       false,
	}, &res); err != nil {
		t.Fatalf("remote.list_tree: %v", err)
	}

	mu.Lock()
	gotMap := seenMapping
	mu.Unlock()
	if gotMap.RemoteDriveID != "drv-123" || gotMap.RemoteDriveType != "shared_with_me" || gotMap.RemoteRootID != "root-999" {
		t.Fatalf("storeFactory received mapping = %+v, want RemoteDriveID=drv-123 RemoteDriveType=shared_with_me RemoteRootID=root-999", gotMap)
	}

	if len(res.Entries) != 2 {
		t.Fatalf("entries len = %d, want 2: %+v", len(res.Entries), res.Entries)
	}
	dirEntry := res.Entries[0]
	if dirEntry.RelPath != "SharedFolder" ||
		!dirEntry.ReadOnly ||
		dirEntry.Owner != "Alice" ||
		dirEntry.DriveID != "drv-sharer-1" ||
		dirEntry.DriveType != "shared_folder" ||
		dirEntry.RootID != "root-folder-42" {
		t.Fatalf("unexpected folder RemoteTreeEntry: %+v", dirEntry)
	}
	fileEntry := res.Entries[1]
	if fileEntry.RelPath != "note.pdf" || fileEntry.ReadOnly || fileEntry.Owner != "Bob" || fileEntry.Size != 2048 {
		t.Fatalf("unexpected file RemoteTreeEntry: %+v", fileEntry)
	}

	// Server with nil Discoverer must reject remote.list_drives and remote.search_sites with CodeInvalidState.
	for _, tc := range []struct {
		method string
		params any
	}{
		{ipc.MethodRemoteListDrives, ipc.RemoteListDrivesParams{AccountID: acctID}},
		{ipc.MethodRemoteSearchSites, ipc.RemoteSearchSitesParams{AccountID: acctID, Query: "eng"}},
	} {
		err := client.Call(context.Background(), tc.method, tc.params, nil)
		var rpcErr *ipc.RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Code != ipc.CodeInvalidState {
			t.Fatalf("%s with nil Discoverer = %v, want CodeInvalidState", tc.method, err)
		}
	}
}

func TestRPC_MappingCreateDownloadAndAtomicRules(t *testing.T) {
	h := newRPCHarness(t)
	dav := newTestDAVServer(t, "alice", "dl-create-pass")
	dav.writeFile(t, "space/sub/report.pdf", []byte("selected-report"))
	dav.writeFile(t, "space/shared-dir/a.txt", []byte("selected-dir-file"))
	dav.writeFile(t, "space/unselected/big.bin", []byte("must-not-download"))

	acct := h.addWebDAVAccount("Download Create DAV", dav.server.URL, "alice", "dl-create-pass")
	localRoot := filepath.Join(t.TempDir(), "dl-root")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	// Invalid InitialSelectiveRules must return CodeInvalidParams and leave zero mapping rows.
	h.expectRPCCode(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:        acct.ID,
		LocalRoot:        localRoot,
		RemoteRoot:       "space",
		Mode:             state.ModeDownload,
		SelectiveDefault: state.SelectiveDefaultExclude,
		InitialSelectiveRules: []ipc.SelectiveRuleDTO{
			{RelPath: "../escape", Rule: state.SelectiveInclude},
		},
	}, ipc.CodeInvalidParams)

	existingMappings, err := h.store.ListMappings(context.Background())
	if err != nil {
		t.Fatalf("ListMappings: %v", err)
	}
	if len(existingMappings) != 0 {
		t.Fatalf("expected zero mappings after invalid InitialSelectiveRules, got %+v", existingMappings)
	}

	// Valid atomic creation with ModeDownload, DownloadDeleteLocal, SelectiveDefaultExclude, RemoteRootID, and InitialSelectiveRules.
	var created ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:           acct.ID,
		RemoteDriveID:       "drv-1",
		RemoteDriveType:     "shared_folder",
		RemoteRootID:        "root-id-1",
		LocalRoot:           localRoot,
		RemoteRoot:          "space",
		Mode:                state.ModeDownload,
		DownloadDeleteLocal: true,
		SelectiveDefault:    state.SelectiveDefaultExclude,
		InitialSelectiveRules: []ipc.SelectiveRuleDTO{
			{RelPath: "sub/report.pdf", Rule: state.SelectiveInclude, AutoSyncNewChildren: false},
			{RelPath: "shared-dir", Rule: state.SelectiveInclude, AutoSyncNewChildren: true},
		},
	}, &created)

	if created.Mode != state.ModeDownload ||
		!created.DownloadDeleteLocal ||
		created.SelectiveDefault != state.SelectiveDefaultExclude ||
		created.RemoteRootID != "root-id-1" ||
		created.RemoteDriveID != "drv-1" ||
		created.RemoteDriveType != "shared_folder" {
		t.Fatalf("unexpected MappingInfo after create: %+v", created)
	}

	var selGet ipc.SelectiveSyncGetResult
	h.mustCall(ipc.MethodSelectiveSyncGet, ipc.SelectiveSyncGetParams{MappingID: created.ID}, &selGet)
	if len(selGet.Rules) != 2 {
		t.Fatalf("expected 2 persisted selective rules, got %+v", selGet.Rules)
	}

	// Wait for the initial actor scan to settle and verify ONLY opted-in items were downloaded.
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: created.ID}, nil)

	if data, err := os.ReadFile(filepath.Join(localRoot, "sub", "report.pdf")); err != nil || string(data) != "selected-report" {
		t.Fatalf("expected selected sub/report.pdf downloaded, got (%q, %v)", string(data), err)
	}
	if data, err := os.ReadFile(filepath.Join(localRoot, "shared-dir", "a.txt")); err != nil || string(data) != "selected-dir-file" {
		t.Fatalf("expected selected shared-dir/a.txt downloaded, got (%q, %v)", string(data), err)
	}
	if _, err := os.Stat(filepath.Join(localRoot, "unselected", "big.bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unselected/big.bin must NOT be downloaded on opt-in mapping, stat err=%v", err)
	}
}

func TestRPC_MappingUpdateSelectiveAtomicAndRemoteRootReset(t *testing.T) {
	dataDir := t.TempDir()
	openRes, err := state.Open(context.Background(), filepath.Join(dataDir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	store := openRes.Store
	t.Cleanup(func() { _ = store.Close() })

	rawKey := bytes.Repeat([]byte{0x78}, 32)
	keyEnv := "INSYNC_ALT_MAP_SEL_RB_KEY_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Setenv(keyEnv, base64.StdEncoding.EncodeToString(rawKey))
	vault, err := credentials.OpenVault(filepath.Join(dataDir, "credentials.enc"), credentials.NewEnvKeyProvider(keyEnv, nil))
	if err != nil {
		t.Fatalf("OpenVault: %v", err)
	}

	drv := mockdrive.New(backend.Capabilities{
		SupportsServerMove: true,
		SupportsHash:       true,
		CaseSensitive:      true,
	})
	if _, err := drv.SimulateEdit("seed.txt", []byte("seed-content"), time.Now().UTC()); err != nil {
		t.Fatalf("SimulateEdit seed.txt: %v", err)
	}

	const secretPass = "secret-update-pass-777"
	guardedFactory := func(_ context.Context, _ state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
		if mapping.RemoteRootID == "bad-root-id" {
			return nil, fmt.Errorf("reload failed for bad-root-id pass=%s", secretPass)
		}
		return drv, nil
	}

	coord, err := engine.NewCoordinator(engine.Options{
		Store:                 store,
		StoreFactory:          guardedFactory,
		ProgressBus:           engine.NewProgressBus(),
		WorkerCount:           2,
		DebounceWindow:        100 * time.Millisecond,
		ReconcileInterval:     10 * time.Minute,
		TolerateStartupErrors: false,
	})
	if err != nil {
		t.Fatalf("NewCoordinator: %v", err)
	}
	if err := coord.Start(context.Background()); err != nil {
		t.Fatalf("coord.Start: %v", err)
	}
	t.Cleanup(func() { _ = coord.Stop(context.Background()) })

	endpoint := filepath.Join(dataDir, "map-sel-rb.sock")
	if os.PathSeparator == '\\' {
		endpoint = `\\.\pipe\insync-alt-rpc-map-sel-rb-` + uuid.NewString()
	}
	srv, err := rpc.NewServer(rpc.Options{
		Store:        store,
		Vault:        vault,
		StoreFactory: guardedFactory,
		Coordinator:  coord,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := ipc.Listen(endpoint)
	if err != nil {
		t.Fatalf("ipc.Listen: %v", err)
	}
	serveCtx, cancelServe := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() { serveDone <- srv.Serve(serveCtx, ln) }()
	client, err := ipc.DialClient(context.Background(), endpoint)
	if err != nil {
		cancelServe()
		_ = srv.Close()
		<-serveDone
		t.Fatalf("DialClient: %v", err)
	}
	t.Cleanup(func() {
		_ = client.Close()
		cancelServe()
		_ = srv.Close()
		<-serveDone
	})

	var acctRes ipc.AddWebDAVResult
	if err := client.Call(context.Background(), ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		URL:      "http://127.0.0.1:9/dav",
		User:     "alice",
		Password: secretPass,
	}, &acctRes); err != nil {
		t.Fatalf("add webdav: %v", err)
	}

	// Subtest 0: mapping.create rollback when AddMapping fails leaves zero mapping & selective_rules rows.
	badCreateDir := filepath.Join(t.TempDir(), "bad-create")
	if err := os.MkdirAll(badCreateDir, 0o755); err != nil {
		t.Fatalf("MkdirAll badCreateDir: %v", err)
	}
	err = client.Call(context.Background(), ipc.MethodMappingCreate, ipc.MappingCreateParams{
		ID:               "map-create-rb",
		AccountID:        acctRes.Account.ID,
		RemoteRootID:     "bad-root-id",
		LocalRoot:        badCreateDir,
		Mode:             state.ModeDownload,
		SelectiveDefault: state.SelectiveDefaultExclude,
		InitialSelectiveRules: []ipc.SelectiveRuleDTO{
			{RelPath: "seed.txt", Rule: state.SelectiveInclude},
		},
	}, nil)
	if err == nil {
		t.Fatal("expected mapping.create failure for bad-root-id")
	}
	if strings.Contains(err.Error(), secretPass) {
		t.Fatalf("mapping.create error leaked secret: %v", err)
	}
	if _, getErr := store.GetMapping(context.Background(), "map-create-rb"); !errors.Is(getErr, state.ErrNotFound) {
		t.Fatalf("expected rolled-back mapping not found, got %v", getErr)
	}
	if rbRules, ruleErr := store.ListSelectiveRules(context.Background(), "map-create-rb"); ruleErr != nil || len(rbRules) != 0 {
		t.Fatalf("expected 0 selective rules after create rollback, got (%+v, %v)", rbRules, ruleErr)
	}

	// Subtest 1: Rollback when mapping had zero prior rules and fails reload on new RemoteRootID.
	dirZero := filepath.Join(t.TempDir(), "zero-rules")
	if err := os.MkdirAll(dirZero, 0o755); err != nil {
		t.Fatalf("MkdirAll dirZero: %v", err)
	}
	var mpZero ipc.MappingInfo
	if err := client.Call(context.Background(), ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:        acctRes.Account.ID,
		RemoteRootID:     "good-root-0",
		LocalRoot:        dirZero,
		Mode:             state.ModeTwoWay,
		SelectiveDefault: state.SelectiveDefaultInclude,
	}, &mpZero); err != nil {
		t.Fatalf("create mpZero: %v", err)
	}

	badRoot := "bad-root-id"
	modeDownload := state.ModeDownload
	selExclude := state.SelectiveDefaultExclude
	zeroNewRules := []ipc.SelectiveRuleDTO{{RelPath: "seed.txt", Rule: state.SelectiveInclude}}
	err = client.Call(context.Background(), ipc.MethodMappingUpdate, ipc.MappingUpdateParams{
		MappingID:        mpZero.ID,
		RemoteRootID:     &badRoot,
		Mode:             &modeDownload,
		SelectiveDefault: &selExclude,
		SelectiveRules:   &zeroNewRules,
	}, nil)
	if err == nil {
		t.Fatal("expected error on bad-root-id reload")
	}
	if strings.Contains(err.Error(), secretPass) {
		t.Fatalf("mapping.update rollback error leaked secret: %v", err)
	}
	rulesAfterZeroRB, err := store.ListSelectiveRules(context.Background(), mpZero.ID)
	if err != nil {
		t.Fatalf("ListSelectiveRules: %v", err)
	}
	if len(rulesAfterZeroRB) != 0 {
		t.Fatalf("expected 0 selective rules restored on rollback, got %+v", rulesAfterZeroRB)
	}

	// Subtest 2: Rollback of both mapping fields and non-empty prior selective rules + entries preserved.
	localDir := filepath.Join(t.TempDir(), "with-rules")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("MkdirAll localDir: %v", err)
	}
	var mp ipc.MappingInfo
	if err := client.Call(context.Background(), ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:        acctRes.Account.ID,
		RemoteDriveID:    "drv-1",
		RemoteDriveType:  "shared_folder",
		RemoteRootID:     "good-root-1",
		LocalRoot:        localDir,
		Mode:             state.ModeTwoWay,
		SelectiveDefault: state.SelectiveDefaultInclude,
		InitialSelectiveRules: []ipc.SelectiveRuleDTO{
			{RelPath: "ignored-dir", Rule: state.SelectiveExclude},
		},
	}, &mp); err != nil {
		t.Fatalf("create mp: %v", err)
	}
	if err := client.Call(context.Background(), ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil); err != nil {
		t.Fatalf("initial trigger_scan: %v", err)
	}
	entriesBefore, err := store.ListEntries(context.Background(), mp.ID)
	if err != nil || len(entriesBefore) == 0 {
		t.Fatalf("expected synced entries before update, got (%+v, %v)", entriesBefore, err)
	}

	dlDel := true
	newRules := []ipc.SelectiveRuleDTO{
		{RelPath: "seed.txt", Rule: state.SelectiveInclude},
	}
	err = client.Call(context.Background(), ipc.MethodMappingUpdate, ipc.MappingUpdateParams{
		MappingID:           mp.ID,
		RemoteRootID:        &badRoot,
		Mode:                &modeDownload,
		DownloadDeleteLocal: &dlDel,
		SelectiveDefault:    &selExclude,
		SelectiveRules:      &newRules,
	}, nil)
	if err == nil || !strings.Contains(err.Error(), "reload failed for bad-root-id") {
		t.Fatalf("expected bad-root-id reload failure, got %v", err)
	}

	gotMap, err := store.GetMapping(context.Background(), mp.ID)
	if err != nil {
		t.Fatalf("GetMapping after rollback: %v", err)
	}
	if gotMap.RemoteRootID != "good-root-1" ||
		gotMap.Mode != state.ModeTwoWay ||
		gotMap.DownloadDeleteLocal ||
		gotMap.SelectiveDefault != state.SelectiveDefaultInclude {
		t.Fatalf("mapping fields were not rolled back: %+v", gotMap)
	}
	gotRules, err := store.ListSelectiveRules(context.Background(), mp.ID)
	if err != nil {
		t.Fatalf("ListSelectiveRules after rollback: %v", err)
	}
	if len(gotRules) != 1 || gotRules[0].RelPath != "ignored-dir" || gotRules[0].Rule != state.SelectiveExclude {
		t.Fatalf("selective rules were not rolled back: %+v", gotRules)
	}
	entriesAfterRB, err := store.ListEntries(context.Background(), mp.ID)
	if err != nil || len(entriesAfterRB) != len(entriesBefore) {
		t.Fatalf("expected entries preserved on failed reload rollback, got %d want %d (err=%v)", len(entriesAfterRB), len(entriesBefore), err)
	}
	if st := coord.MappingState(mp.ID); st == "" {
		t.Fatalf("expected actor restored after rollback")
	}

	// Subtest 3: Updating Mode, DownloadDeleteLocal, SelectiveDefault, and SelectiveRules succeeds atomically AND preserves entries.
	var updated ipc.MappingInfo
	if err := client.Call(context.Background(), ipc.MethodMappingUpdate, ipc.MappingUpdateParams{
		MappingID:           mp.ID,
		Mode:                &modeDownload,
		DownloadDeleteLocal: &dlDel,
		SelectiveDefault:    &selExclude,
		SelectiveRules:      &newRules,
	}, &updated); err != nil {
		t.Fatalf("mapping.update mode+selective: %v", err)
	}
	if updated.Mode != state.ModeDownload || !updated.DownloadDeleteLocal || updated.SelectiveDefault != state.SelectiveDefaultExclude {
		t.Fatalf("unexpected updated MappingInfo: %+v", updated)
	}
	gotRules2, err := store.ListSelectiveRules(context.Background(), mp.ID)
	if err != nil {
		t.Fatalf("ListSelectiveRules after update: %v", err)
	}
	if len(gotRules2) != 1 || gotRules2[0].RelPath != "seed.txt" || gotRules2[0].Rule != state.SelectiveInclude {
		t.Fatalf("expected updated selective rules [seed.txt include], got %+v", gotRules2)
	}
	entriesAfterModeChange, err := store.ListEntries(context.Background(), mp.ID)
	if err != nil || len(entriesAfterModeChange) != len(entriesBefore) {
		t.Fatalf("changing Mode/SelectiveDefault must preserve entries, got %d want %d (err=%v)", len(entriesAfterModeChange), len(entriesBefore), err)
	}

	// Subtest 4: Updating RemoteRootID resets snapshot state (entries, conflicts, sync_state).
	// Pause first so ReloadMappingWithReset keeps the reloaded actor paused instead of
	// racing an immediate background reconcile pass against the reset assertions.
	if err := client.Call(context.Background(), ipc.MethodMappingPause, ipc.MappingIDParams{MappingID: mp.ID}, nil); err != nil {
		t.Fatalf("mapping.pause before RemoteRootID reset: %v", err)
	}
	if _, err := store.CreateConflict(context.Background(), state.Conflict{
		ID:        "cf-reset-1",
		MappingID: mp.ID,
		RelPath:   "stale.txt",
		NormKey:   "stale.txt",
		Kind:      "both_modified",
		Status:    state.ConflictPending,
	}); err != nil {
		t.Fatalf("CreateConflict before RemoteRootID reset: %v", err)
	}

	newRoot := "good-root-2"
	var resetInfo ipc.MappingInfo
	if err := client.Call(context.Background(), ipc.MethodMappingUpdate, ipc.MappingUpdateParams{
		MappingID:    mp.ID,
		RemoteRootID: &newRoot,
	}, &resetInfo); err != nil {
		t.Fatalf("mapping.update RemoteRootID: %v", err)
	}
	if resetInfo.RemoteRootID != "good-root-2" || !resetInfo.Paused {
		t.Fatalf("unexpected resetInfo: %+v, want RemoteRootID=good-root-2 Paused=true", resetInfo)
	}
	entriesAfterReset, err := store.ListEntries(context.Background(), mp.ID)
	if err != nil {
		t.Fatalf("ListEntries after RemoteRootID reset: %v", err)
	}
	if len(entriesAfterReset) != 0 {
		t.Fatalf("expected entries cleared after RemoteRootID change, got %d", len(entriesAfterReset))
	}
	conflictsAfterReset, err := store.ListConflicts(context.Background(), mp.ID, "")
	if err != nil {
		t.Fatalf("ListConflicts after RemoteRootID reset: %v", err)
	}
	if len(conflictsAfterReset) != 0 {
		t.Fatalf("expected conflicts cleared after RemoteRootID change, got %d", len(conflictsAfterReset))
	}
	if syncSt, err := store.GetMappingSyncState(context.Background(), mp.ID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("expected mapping_sync_state cleared after RemoteRootID change, got (%+v, %v)", syncSt, err)
	}
}

func TestRPC_ConflictResolveDownloadForbidsKeepLocal(t *testing.T) {
	h := newRPCHarness(t)
	dav := newTestDAVServer(t, "dl", "dl-conflict-pass")
	dav.writeFile(t, "conflict.txt", []byte("remote-authoritative"))

	acct := h.addWebDAVAccount("Download Conflict DAV", dav.server.URL, "dl", "dl-conflict-pass")
	localDir := filepath.Join(t.TempDir(), "dl-cf")
	if err := os.MkdirAll(localDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localDir, "conflict.txt"), []byte("local-version"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var mp ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID:      acct.ID,
		LocalRoot:      localDir,
		Mode:           state.ModeDownload,
		ConflictPolicy: state.PolicyQueue,
	}, &mp)

	cf, err := h.store.CreateConflict(context.Background(), state.Conflict{
		ID:        "cf-dl-1",
		MappingID: mp.ID,
		RelPath:   "conflict.txt",
		NormKey:   "conflict.txt",
		Kind:      "local_edit_remote_edit",
		Status:    state.ConflictPending,
	})
	if err != nil {
		t.Fatalf("CreateConflict: %v", err)
	}

	h.expectRPCCode(ipc.MethodConflictResolve, ipc.ConflictResolveParams{
		ConflictID: cf.ID,
		Resolution: "keep_local",
	}, ipc.CodeConflict)

	stillPending, err := h.store.GetConflict(context.Background(), cf.ID)
	if err != nil {
		t.Fatalf("GetConflict: %v", err)
	}
	if stillPending.Status != state.ConflictPending || stillPending.Resolution != "" {
		t.Fatalf("expected conflict still pending after rejected keep_local, got %+v", stillPending)
	}

	var resolved ipc.ConflictInfo
	h.mustCall(ipc.MethodConflictResolve, ipc.ConflictResolveParams{
		ConflictID: cf.ID,
		Resolution: "keep_remote",
	}, &resolved)
	if resolved.Status != state.ConflictResolved || resolved.Resolution != "keep_remote" {
		t.Fatalf("unexpected conflict resolve result: %+v", resolved)
	}
	gotData, err := os.ReadFile(filepath.Join(localDir, "conflict.txt"))
	if err != nil || string(gotData) != "remote-authoritative" {
		t.Fatalf("expected local conflict.txt overwritten by remote, got (%q, %v)", string(gotData), err)
	}
}
