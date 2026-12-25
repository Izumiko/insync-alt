package contract_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/backend/rcloneadapter"
	"insync-alt/internal/engine"
	"insync-alt/internal/rpc"
	"insync-alt/internal/state"
	"insync-alt/pkg/ipc"
	"insync-alt/tests/mockdrive"
)

var allRPCMethods = []string{
	ipc.MethodDaemonPing,
	ipc.MethodDaemonStatus,
	ipc.MethodDaemonSubscribe,
	ipc.MethodDaemonShutdown,
	ipc.MethodAccountList,
	ipc.MethodAccountStartOAuth,
	ipc.MethodAccountCompleteOAuth,
	ipc.MethodAccountAddWebDAV,
	ipc.MethodAccountRemove,
	ipc.MethodAccountReauth,
	ipc.MethodAccountSetProxy,
	ipc.MethodMappingList,
	ipc.MethodMappingCreate,
	ipc.MethodMappingUpdate,
	ipc.MethodMappingDelete,
	ipc.MethodMappingPause,
	ipc.MethodMappingResume,
	ipc.MethodRemoteListDrives,
	ipc.MethodRemoteSearchSites,
	ipc.MethodRemoteListTree,
	ipc.MethodSelectiveSyncGet,
	ipc.MethodSelectiveSyncSet,
	ipc.MethodIgnoreGet,
	ipc.MethodIgnoreSet,
	ipc.MethodConflictList,
	ipc.MethodConflictResolve,
	ipc.MethodConflictSetPolicy,
	ipc.MethodActivityList,
	ipc.MethodSyncTriggerScan,
	ipc.MethodSyncPauseAll,
	ipc.MethodSyncResumeAll,
	ipc.MethodSyncRetryAll,
}

type contractStubDiscoverer struct{}

func (d *contractStubDiscoverer) ListDrives(_ context.Context, _ state.Account, siteID string) ([]backend.RemoteDrive, error) {
	if siteID == "site-eng" {
		return []backend.RemoteDrive{
			{
				ID:        "drv-site-eng-1",
				DriveType: "documentLibrary",
				RootID:    "root-lib-1",
				Name:      "Engineering Docs",
				WebURL:    "https://contoso.sharepoint.com/sites/eng/Docs",
				Owner:     "Engineering",
				ReadOnly:  false,
				IsShared:  true,
			},
		}, nil
	}
	return []backend.RemoteDrive{
		{
			ID:        "",
			DriveType: "",
			Name:      "My Drive",
			IsDefault: true,
		},
		{
			ID:        "",
			DriveType: "shared_with_me",
			Name:      "Shared with me",
			ReadOnly:  true,
			IsShared:  true,
		},
	}, nil
}

func (d *contractStubDiscoverer) SearchSites(_ context.Context, _ state.Account, query string) ([]backend.RemoteSite, error) {
	return []backend.RemoteSite{
		{
			ID:     "site-eng",
			Name:   "Engineering (" + query + ")",
			WebURL: "https://contoso.sharepoint.com/sites/eng",
		},
	}, nil
}

type contractHarness struct {
	t           *testing.T
	rootDir     string
	dataDir     string
	configDir   string
	rcloneConf  string
	endpoint    string
	store       *state.Store
	vault       *credentials.Vault
	bus         *engine.ProgressBus
	coord       *engine.Coordinator
	discoverer  *contractStubDiscoverer
	srv         *rpc.Server
	client      *ipc.Client
	shutdownCh  chan struct{}
	serveDone   chan error
	cancelServe context.CancelFunc

	mu     sync.Mutex
	drives map[string]backend.RemoteStore
	called map[string]bool
}

func newContractHarness(t *testing.T, makeStore func(acct state.Account, m state.Mapping) backend.RemoteStore) *contractHarness {
	t.Helper()
	rootDir := t.TempDir()
	dataDir := filepath.Join(rootDir, "data")
	configDir := filepath.Join(rootDir, "config")
	rcloneDir := filepath.Join(configDir, "rclone")
	rcloneConf := filepath.Join(rcloneDir, "rclone.conf")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatalf("mkdir dataDir: %v", err)
	}
	if err := os.MkdirAll(rcloneDir, 0o700); err != nil {
		t.Fatalf("mkdir rcloneDir: %v", err)
	}

	t.Setenv("HOME", rootDir)
	t.Setenv("USERPROFILE", rootDir)
	t.Setenv("LOCALAPPDATA", filepath.Join(rootDir, "localappdata"))
	t.Setenv("APPDATA", filepath.Join(rootDir, "appdata"))
	t.Setenv("XDG_CONFIG_HOME", configDir)
	t.Setenv("XDG_DATA_HOME", dataDir)
	t.Setenv("RCLONE_CONFIG", rcloneConf)

	openRes, err := state.Open(context.Background(), filepath.Join(dataDir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	store := openRes.Store

	keyEnv := "INSYNC_ALT_CONTRACT_KEY_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Setenv(keyEnv, base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x5A}, 32)))
	vault, err := credentials.OpenVault(filepath.Join(dataDir, "credentials.enc"), credentials.NewEnvKeyProvider(keyEnv, nil))
	if err != nil {
		_ = store.Close()
		t.Fatalf("OpenVault: %v", err)
	}

	h := &contractHarness{
		t:          t,
		rootDir:    rootDir,
		dataDir:    dataDir,
		configDir:  configDir,
		rcloneConf: rcloneConf,
		endpoint:   testIPCEndpoint(dataDir),
		store:      store,
		vault:      vault,
		bus:        engine.NewProgressBus(),
		discoverer: &contractStubDiscoverer{},
		shutdownCh: make(chan struct{}),
		serveDone:  make(chan error, 1),
		drives:     make(map[string]backend.RemoteStore),
		called:     make(map[string]bool),
	}

	factory := func(_ context.Context, acct state.Account, m state.Mapping) (backend.RemoteStore, error) {
		h.mu.Lock()
		defer h.mu.Unlock()
		if existing, ok := h.drives[acct.ID]; ok {
			return existing, nil
		}
		var d backend.RemoteStore
		if makeStore != nil {
			d = makeStore(acct, m)
		} else {
			d = mockdrive.New(backend.Capabilities{
				SupportsServerMove: true,
				SupportsHash:       true,
				CaseSensitive:      true,
			})
		}
		h.drives[acct.ID] = d
		return d, nil
	}

	coord, err := engine.NewCoordinator(engine.Options{
		Store:             store,
		StoreFactory:      factory,
		ProgressBus:       h.bus,
		WorkerCount:       2,
		DebounceWindow:    150 * time.Millisecond,
		ReconcileInterval: 10 * time.Minute,
		Backoff: engine.BackoffPolicy{
			BaseDelay:   5 * time.Millisecond,
			MaxDelay:    20 * time.Millisecond,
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
	h.coord = coord

	var shutdownOnce sync.Once
	srv, err := rpc.NewServer(rpc.Options{
		Store:             store,
		Vault:             vault,
		StoreFactory:      factory,
		Discoverer:        h.discoverer,
		InvalidateAccount: func(string) {},
		OAuth:             rcloneadapter.NewOAuthService(vault),
		Coordinator:       coord,
		ProgressBus:       h.bus,
		Version:           "0.3.0-contract",
		DataDir:           dataDir,
		Endpoint:          h.endpoint,
		Logger:            slog.New(slog.NewJSONHandler(io.Discard, nil)),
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

	ln, err := ipc.Listen(h.endpoint)
	if err != nil {
		_ = srv.Close()
		_ = coord.Stop(context.Background())
		_ = store.Close()
		t.Fatalf("ipc.Listen(%q): %v", h.endpoint, err)
	}

	serveCtx, cancelServe := context.WithCancel(context.Background())
	h.cancelServe = cancelServe
	go func() {
		h.serveDone <- srv.Serve(serveCtx, ln)
	}()

	dialCtx, dialCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer dialCancel()
	client, err := ipc.DialClient(dialCtx, h.endpoint)
	if err != nil {
		cancelServe()
		_ = srv.Close()
		_ = coord.Stop(context.Background())
		_ = store.Close()
		t.Fatalf("ipc.DialClient(%q): %v", h.endpoint, err)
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
		assertNoRcloneConfig(t, h.rootDir, h.rcloneConf)
	})
	return h
}

func (h *contractHarness) call(method string, params any, out any) error {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return h.client.Call(ctx, method, params, out)
}

func (h *contractHarness) mustCall(method string, params any, out any) {
	h.t.Helper()
	if err := h.call(method, params, out); err != nil {
		h.t.Fatalf("RPC %s failed: %v", method, err)
	}
	h.mu.Lock()
	h.called[method] = true
	h.mu.Unlock()
}

func (h *contractHarness) expectCode(method string, params any, wantCode int) {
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
}

func (h *contractHarness) setDrive(accountID string, d backend.RemoteStore) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.drives[accountID] = d
}

func testIPCEndpoint(dataDir string) string {
	if runtime.GOOS == "windows" {
		return `\\.\pipe\insync-alt-contract-` + uuid.NewString()
	}
	return filepath.Join(dataDir, "s.sock")
}

func assertNoRcloneConfig(t *testing.T, rootDir, rcloneConf string) {
	t.Helper()
	if _, err := os.Stat(rcloneConf); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("rclone.conf must never be created at %q (stat err=%v)", rcloneConf, err)
	}
	for _, sub := range []string{"config", "appdata", "localappdata", ".config", "data"} {
		dir := filepath.Join(rootDir, sub)
		if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
			continue
		}
		_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if !d.IsDir() && strings.Contains(strings.ToLower(d.Name()), "rclone") {
				t.Errorf("unexpected rclone config file created: %s", p)
			}
			return nil
		})
	}
}

func sendRawFrame(t *testing.T, endpoint, payload string) ipc.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := ipc.Dial(ctx, endpoint)
	if err != nil {
		t.Fatalf("ipc.Dial(%q): %v", endpoint, err)
	}
	defer conn.Close()

	if _, err := io.WriteString(conn, payload+"\n"); err != nil {
		t.Fatalf("write raw frame: %v", err)
	}
	raw, err := ipc.NewCodec(conn).ReadRawFrame()
	if err != nil {
		t.Fatalf("read raw frame response: %v", err)
	}
	var resp ipc.Response
	if err := json.Unmarshal(raw, &resp); err != nil {
		t.Fatalf("unmarshal raw frame response %q: %v", string(raw), err)
	}
	return resp
}

func newContractOAuthServer(t *testing.T, accessTok, refreshTok string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  accessTok,
			"refresh_token": refreshTok,
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestContract_AllRPCMethodsAndErrorCodes(t *testing.T) {
	h := newContractHarness(t, nil)
	tokenSrv := newContractOAuthServer(t, "contract-access-tok-1", "contract-refresh-tok-1")

	// 1. Wire-level JSON-RPC error codes: -32700, -32600, -32601, -32602.
	parseResp := sendRawFrame(t, h.endpoint, `{not-valid-json`)
	if parseResp.Error == nil || parseResp.Error.Code != ipc.CodeParseError {
		t.Fatalf("malformed JSON response = %+v, want code %d", parseResp, ipc.CodeParseError)
	}
	if string(bytes.TrimSpace(parseResp.ID)) != "null" {
		t.Fatalf("parse error response id = %s, want null", string(parseResp.ID))
	}

	invalidReqResp := sendRawFrame(t, h.endpoint, `{"jsonrpc":"1.0","id":7,"method":"daemon.ping"}`)
	if invalidReqResp.Error == nil || invalidReqResp.Error.Code != ipc.CodeInvalidRequest {
		t.Fatalf("invalid request response = %+v, want code %d", invalidReqResp, ipc.CodeInvalidRequest)
	}

	h.expectCode("does.not.exist", nil, ipc.CodeMethodNotFound)
	h.expectCode(ipc.MethodAccountAddWebDAV, map[string]any{"url": "ftp://invalid.example"}, ipc.CodeInvalidParams)
	h.expectCode(ipc.MethodMappingDelete, ipc.MappingIDParams{MappingID: "missing-map"}, ipc.CodeNotFound)

	// 2. daemon.ping, daemon.status, daemon.subscribe.
	var ping ipc.PingResult
	h.mustCall(ipc.MethodDaemonPing, nil, &ping)
	if !ping.OK || ping.Version != "0.3.0-contract" {
		t.Fatalf("unexpected ping result: %+v", ping)
	}

	var sub ipc.SubscribeResult
	h.mustCall(ipc.MethodDaemonSubscribe, ipc.SubscribeParams{}, &sub)
	if !sub.Subscribed || len(sub.Events) != 5 {
		t.Fatalf("unexpected subscribe result: %+v", sub)
	}

	var status ipc.DaemonStatusResult
	h.mustCall(ipc.MethodDaemonStatus, nil, &status)
	if status.Endpoint != h.endpoint || status.State != engine.StateIdle {
		t.Fatalf("unexpected status result: %+v", status)
	}

	// 3. Accounts: add_webdav, list, start_oauth, complete_oauth, reauth, remove.
	var davRes ipc.AddWebDAVResult
	h.mustCall(ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		AccountID:   "acct-dav",
		DisplayName: "Contract WebDAV",
		URL:         "http://127.0.0.1:9/dav",
		User:        "alice",
		Password:    "contract-pass-secret",
	}, &davRes)

	davDrive := mockdrive.New(backend.Capabilities{
		SupportsServerMove: true,
		SupportsHash:       true,
		CaseSensitive:      true,
	})
	h.setDrive(davRes.Account.ID, davDrive)

	var proxySet ipc.AccountSetProxyResult
	h.mustCall(ipc.MethodAccountSetProxy, ipc.AccountSetProxyParams{
		AccountID: davRes.Account.ID,
		Proxy: &ipc.ProxyInput{
			Mode:     "socks5",
			Address:  "127.0.0.1:1080",
			Username: "cuser",
			Password: "contract-proxy-secret",
		},
	}, &proxySet)
	if proxySet.Account.Proxy.Mode != "socks5" || proxySet.Account.Proxy.Address != "127.0.0.1:1080" || !proxySet.Account.Proxy.HasPassword {
		t.Fatalf("unexpected account.set_proxy result: %+v", proxySet.Account.Proxy)
	}

	var proxyDirect ipc.AccountSetProxyResult
	h.mustCall(ipc.MethodAccountSetProxy, ipc.AccountSetProxyParams{
		AccountID: davRes.Account.ID,
		Proxy:     &ipc.ProxyInput{Mode: "direct"},
	}, &proxyDirect)
	if proxyDirect.Account.Proxy.Mode != "direct" || proxyDirect.Account.Proxy.Address != "" || proxyDirect.Account.Proxy.HasPassword {
		t.Fatalf("unexpected direct account.set_proxy reset result: %+v", proxyDirect.Account.Proxy)
	}

	var oauthStart ipc.StartOAuthResult
	h.mustCall(ipc.MethodAccountStartOAuth, ipc.StartOAuthParams{
		AccountID:    "acct-oauth",
		Provider:     "gdrive",
		DisplayName:  "Contract OAuth",
		ClientID:     "cid",
		ClientSecret: "csec-secret",
		AuthURL:      tokenSrv.URL + "/auth",
		TokenURL:     tokenSrv.URL + "/token",
		Headless:     true,
	}, &oauthStart)

	var oauthDone ipc.CompleteOAuthResult
	h.mustCall(ipc.MethodAccountCompleteOAuth, ipc.CompleteOAuthParams{
		SessionID:         oauthStart.SessionID,
		CodeOrCallbackURL: "http://127.0.0.1:53682/?code=auth-code&state=" + url.QueryEscape(oauthStart.State),
	}, &oauthDone)
	if oauthDone.Account.ID != "acct-oauth" {
		t.Fatalf("unexpected oauth account: %+v", oauthDone.Account)
	}

	var reauthRes ipc.AccountReauthResult
	h.mustCall(ipc.MethodAccountReauth, ipc.AccountReauthParams{
		AccountID: davRes.Account.ID,
		Password:  "contract-pass-rotated",
	}, &reauthRes)
	if reauthRes.Account.ID != davRes.Account.ID || reauthRes.Account.Status != "active" || reauthRes.OAuth != nil {
		t.Fatalf("unexpected WebDAV reauth result: %+v", reauthRes)
	}

	var accts ipc.AccountListResult
	h.mustCall(ipc.MethodAccountList, nil, &accts)
	if len(accts.Accounts) != 2 {
		t.Fatalf("account count = %d, want 2", len(accts.Accounts))
	}

	// 4. Mappings: create, overlap (-32002), list, update, pause, resume, sync controls.
	localRoot := filepath.Join(h.rootDir, "sync-root")
	nestedRoot := filepath.Join(localRoot, "nested")
	backupRoot := filepath.Join(h.rootDir, "backup-root")
	for _, dir := range []string{localRoot, nestedRoot, backupRoot} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %q: %v", dir, err)
		}
	}

	var mp ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		ID:         "map-main",
		AccountID:  davRes.Account.ID,
		LocalRoot:  localRoot,
		RemoteRoot: "",
		Mode:       state.ModeTwoWay,
	}, &mp)

	// Path overlap error (-32002).
	h.expectCode(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		AccountID: davRes.Account.ID,
		LocalRoot: nestedRoot,
		Mode:      state.ModeTwoWay,
	}, ipc.CodePathOverlap)

	var mapList ipc.MappingListResult
	h.mustCall(ipc.MethodMappingList, nil, &mapList)
	if len(mapList.Mappings) != 1 {
		t.Fatalf("mapping count = %d, want 1", len(mapList.Mappings))
	}

	newPolicy := state.PolicyQueue
	h.mustCall(ipc.MethodMappingUpdate, ipc.MappingUpdateParams{
		MappingID:      mp.ID,
		ConflictPolicy: &newPolicy,
	}, &mp)
	if mp.ConflictPolicy != state.PolicyQueue {
		t.Fatalf("mapping.update ConflictPolicy = %q, want %q", mp.ConflictPolicy, state.PolicyQueue)
	}

	// Rules: selective_sync.set/get and ignore.set/get.
	var selRes ipc.SelectiveSyncGetResult
	h.mustCall(ipc.MethodSelectiveSyncSet, ipc.SelectiveSyncSetParams{
		MappingID: mp.ID,
		Rules: []ipc.SelectiveRuleDTO{
			{RelPath: "docs", Rule: "include", AutoSyncNewChildren: true},
		},
	}, &selRes)
	h.mustCall(ipc.MethodSelectiveSyncGet, ipc.SelectiveSyncGetParams{MappingID: mp.ID}, &selRes)
	if len(selRes.Rules) != 1 || selRes.Rules[0].RelPath != "docs" {
		t.Fatalf("unexpected selective rules: %+v", selRes)
	}

	enableOpt := state.IgnoreOptionEnabled
	var globalIgnRes ipc.IgnoreGetResult
	h.mustCall(ipc.MethodIgnoreSet, ipc.IgnoreSetParams{
		Scope:             state.ScopeGlobal,
		Patterns:          []string{},
		RespectGitignore:  &enableOpt,
		RespectSyncignore: &enableOpt,
	}, &globalIgnRes)
	if !globalIgnRes.EffectiveRespectGitignore || !globalIgnRes.EffectiveRespectSyncignore {
		t.Fatalf("unexpected global ignore options: %+v", globalIgnRes)
	}

	var ignRes ipc.IgnoreGetResult
	h.mustCall(ipc.MethodIgnoreSet, ipc.IgnoreSetParams{
		Scope:    mp.ID,
		Patterns: []string{"*.tmp"},
	}, &ignRes)
	h.mustCall(ipc.MethodIgnoreGet, ipc.IgnoreGetParams{Scope: mp.ID}, &ignRes)
	if len(ignRes.Patterns) != 1 || ignRes.Patterns[0] != "*.tmp" ||
		ignRes.RespectGitignore != state.IgnoreOptionInherit ||
		!ignRes.EffectiveRespectGitignore || !ignRes.EffectiveRespectSyncignore {
		t.Fatalf("unexpected ignore rules/options: %+v", ignRes)
	}

	// Pause / resume & global sync controls.
	h.mustCall(ipc.MethodMappingPause, ipc.MappingIDParams{MappingID: mp.ID}, &mp)
	if !mp.Paused {
		t.Fatalf("expected mapping paused")
	}
	h.mustCall(ipc.MethodMappingResume, ipc.MappingIDParams{MappingID: mp.ID}, &mp)
	if mp.Paused {
		t.Fatalf("expected mapping resumed")
	}
	var pauseAllRes, resumeAllRes, retryAllRes json.RawMessage
	h.mustCall(ipc.MethodSyncPauseAll, nil, &pauseAllRes)
	h.mustCall(ipc.MethodDaemonStatus, nil, &status)
	if !status.GlobalPaused || status.State != engine.StatePaused {
		t.Fatalf("after sync.pause_all: global_paused=%v state=%q, want true/paused", status.GlobalPaused, status.State)
	}
	h.mustCall(ipc.MethodSyncResumeAll, nil, &resumeAllRes)
	h.mustCall(ipc.MethodDaemonStatus, nil, &status)
	if status.GlobalPaused || status.State == engine.StatePaused {
		t.Fatalf("after sync.resume_all: global_paused=%v state=%q, want false/active", status.GlobalPaused, status.State)
	}
	h.mustCall(ipc.MethodSyncRetryAll, nil, &retryAllRes)
	if !json.Valid(pauseAllRes) || !json.Valid(resumeAllRes) || !json.Valid(retryAllRes) {
		t.Fatalf("invalid JSON results from sync controls: pause=%q resume=%q retry=%q", string(pauseAllRes), string(resumeAllRes), string(retryAllRes))
	}

	// Seed a file under included "docs/" so remote.list_tree & conflict workflow operate on real files.
	seedPath := filepath.Join(localRoot, "docs", "note.txt")
	if err := os.MkdirAll(filepath.Dir(seedPath), 0o755); err != nil {
		t.Fatalf("mkdir docs: %v", err)
	}
	if err := os.WriteFile(seedPath, []byte("v1-baseline"), 0o644); err != nil {
		t.Fatalf("write note.txt: %v", err)
	}
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)

	var tree ipc.RemoteListTreeResult
	h.mustCall(ipc.MethodRemoteListTree, ipc.RemoteListTreeParams{
		AccountID: davRes.Account.ID,
		Recursive: true,
	}, &tree)
	foundNote := false
	for _, entry := range tree.Entries {
		if entry.RelPath == "docs/note.txt" {
			foundNote = true
		}
	}
	if !foundNote {
		t.Fatalf("remote.list_tree missing docs/note.txt: %+v", tree.Entries)
	}

	var sitesRes ipc.RemoteSearchSitesResult
	h.mustCall(ipc.MethodRemoteSearchSites, ipc.RemoteSearchSitesParams{
		AccountID: oauthDone.Account.ID,
		Query:     "eng",
	}, &sitesRes)
	if len(sitesRes.Sites) != 1 || sitesRes.Sites[0].ID != "site-eng" {
		t.Fatalf("remote.search_sites = %+v, want 1 site-eng", sitesRes.Sites)
	}

	var drivesRes ipc.RemoteListDrivesResult
	h.mustCall(ipc.MethodRemoteListDrives, ipc.RemoteListDrivesParams{
		AccountID: oauthDone.Account.ID,
		SiteID:    sitesRes.Sites[0].ID,
	}, &drivesRes)
	if len(drivesRes.Drives) != 1 || drivesRes.Drives[0].DriveType != "documentLibrary" || drivesRes.Drives[0].RootID != "root-lib-1" {
		t.Fatalf("remote.list_drives = %+v, want documentLibrary root-lib-1", drivesRes.Drives)
	}

	// 5. Conflicts: policy, list, resolve, and -32003 conflict error.
	var policyRes ipc.ConflictSetPolicyParams
	h.mustCall(ipc.MethodConflictSetPolicy, ipc.ConflictSetPolicyParams{
		MappingID: "",
		Policy:    state.PolicyAutoRename,
	}, &policyRes)
	if policyRes.MappingID != "" || policyRes.Policy != state.PolicyAutoRename {
		t.Fatalf("unexpected global set_policy result: %+v", policyRes)
	}
	h.mustCall(ipc.MethodDaemonStatus, nil, &status)
	if status.DefaultConflictPolicy != state.PolicyAutoRename {
		t.Fatalf("daemon.status DefaultConflictPolicy = %q, want %q", status.DefaultConflictPolicy, state.PolicyAutoRename)
	}
	h.mustCall(ipc.MethodConflictSetPolicy, ipc.ConflictSetPolicyParams{
		MappingID: "",
		Policy:    state.PolicyQueue,
	}, &policyRes)
	if policyRes.Policy != state.PolicyQueue {
		t.Fatalf("unexpected global set_policy reset result: %+v", policyRes)
	}
	h.mustCall(ipc.MethodDaemonStatus, nil, &status)
	if status.DefaultConflictPolicy != state.PolicyQueue {
		t.Fatalf("daemon.status DefaultConflictPolicy = %q, want %q", status.DefaultConflictPolicy, state.PolicyQueue)
	}

	h.mustCall(ipc.MethodConflictSetPolicy, ipc.ConflictSetPolicyParams{
		MappingID: mp.ID,
		Policy:    state.PolicyAutoRename,
	}, &policyRes)
	if policyRes.MappingID != mp.ID || policyRes.Policy != state.PolicyAutoRename {
		t.Fatalf("unexpected mapping set_policy result: %+v", policyRes)
	}
	h.mustCall(ipc.MethodMappingList, nil, &mapList)
	if len(mapList.Mappings) != 1 || mapList.Mappings[0].ConflictPolicy != state.PolicyAutoRename {
		t.Fatalf("mapping.list after set_policy = %+v, want conflict_policy=%q", mapList.Mappings, state.PolicyAutoRename)
	}

	h.mustCall(ipc.MethodConflictSetPolicy, ipc.ConflictSetPolicyParams{
		MappingID: mp.ID,
		Policy:    state.PolicyQueue,
	}, &policyRes)
	if policyRes.MappingID != mp.ID || policyRes.Policy != state.PolicyQueue {
		t.Fatalf("unexpected mapping set_policy reset result: %+v", policyRes)
	}
	h.mustCall(ipc.MethodMappingList, nil, &mapList)
	if len(mapList.Mappings) != 1 || mapList.Mappings[0].ConflictPolicy != state.PolicyQueue {
		t.Fatalf("mapping.list after set_policy reset = %+v, want conflict_policy=%q", mapList.Mappings, state.PolicyQueue)
	}

	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)

	if err := os.WriteFile(seedPath, []byte("local-v2-edited"), 0o644); err != nil {
		t.Fatalf("write local edit: %v", err)
	}
	if _, err := davDrive.SimulateEdit("docs/note.txt", []byte("remote-v2-edited-longer"), time.Now().UTC().Add(2*time.Second)); err != nil {
		t.Fatalf("SimulateEdit: %v", err)
	}
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)

	var cfList ipc.ConflictListResult
	h.mustCall(ipc.MethodConflictList, ipc.ConflictListParams{
		MappingID: mp.ID,
		Status:    state.ConflictPending,
	}, &cfList)
	if len(cfList.Conflicts) != 1 {
		t.Fatalf("pending conflicts = %+v, want 1", cfList.Conflicts)
	}
	cfID := cfList.Conflicts[0].ID

	var cfResolved ipc.ConflictInfo
	h.mustCall(ipc.MethodConflictResolve, ipc.ConflictResolveParams{
		ConflictID: cfID,
		Resolution: "keep_local",
	}, &cfResolved)
	if cfResolved.Status != state.ConflictResolved || cfResolved.Resolution != "keep_local" {
		t.Fatalf("unexpected resolved conflict: %+v", cfResolved)
	}

	// Re-resolving an already resolved conflict returns -32003.
	h.expectCode(ipc.MethodConflictResolve, ipc.ConflictResolveParams{
		ConflictID: cfID,
		Resolution: "keep_local",
	}, ipc.CodeConflict)

	// 6. Activity history.
	var acts ipc.ActivityListResult
	h.mustCall(ipc.MethodActivityList, ipc.ActivityListParams{
		MappingID: mp.ID,
		Limit:     20,
		Offset:    0,
	}, &acts)
	if len(acts.Activities) == 0 {
		t.Fatalf("expected non-empty activity list")
	}

	// 7. Auth required (-32004).
	davDrive.InjectError("list", "*", backend.ErrAuthRequired)
	h.expectCode(ipc.MethodRemoteListTree, ipc.RemoteListTreeParams{AccountID: davRes.Account.ID}, ipc.CodeAuthRequired)
	h.expectCode(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, ipc.CodeAuthRequired)
	davDrive.ClearError("", "")

	// 8. Cleanup via mapping.delete, account.remove, and daemon.shutdown.
	h.mustCall(ipc.MethodMappingDelete, ipc.MappingIDParams{MappingID: mp.ID}, nil)
	h.mustCall(ipc.MethodAccountRemove, ipc.AccountRemoveParams{AccountID: oauthDone.Account.ID}, nil)

	var shut ipc.ShutdownResult
	h.mustCall(ipc.MethodDaemonShutdown, nil, &shut)
	if !shut.Stopping {
		t.Fatalf("shutdown.Stopping = false, want true")
	}
	select {
	case <-h.shutdownCh:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for OnShutdown")
	}

	// Confirm every single one of the 32 IPC methods was invoked and succeeded.
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(allRPCMethods) != 32 {
		t.Fatalf("expected 32 canonical IPC methods, got %d", len(allRPCMethods))
	}
	var missing []string
	for _, m := range allRPCMethods {
		if !h.called[m] {
			missing = append(missing, m)
		}
	}
	if len(missing) > 0 {
		t.Fatalf("contract test did not exercise IPC methods: %v", missing)
	}
}

type pacedRemoteStore struct {
	*mockdrive.MockDrive
	targetPath string
	chunkDelay time.Duration
	rawTicks   atomic.Int64
}

func (p *pacedRemoteStore) Upload(ctx context.Context, relPath string, r io.Reader, size int64, modTime time.Time, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	if relPath != p.targetPath {
		return p.MockDrive.Upload(ctx, relPath, r, size, modTime, progress)
	}
	wrapped := func(done, total int64) {
		p.rawTicks.Add(1)
		time.Sleep(p.chunkDelay)
		if progress != nil {
			progress(done, total)
		}
	}
	return p.MockDrive.Upload(ctx, relPath, r, size, modTime, wrapped)
}

func TestContract_SubscribeStreamAndProgressThrottle(t *testing.T) {
	paced := &pacedRemoteStore{
		MockDrive: mockdrive.New(backend.Capabilities{
			SupportsServerMove: true,
			SupportsHash:       true,
			CaseSensitive:      true,
		}),
		targetPath: "large.bin",
		// MockDrive streams in 32 KiB chunks: 3 MiB = 96 chunks * 7ms ~= 670ms.
		chunkDelay: 7 * time.Millisecond,
	}
	h := newContractHarness(t, func(state.Account, state.Mapping) backend.RemoteStore {
		return paced
	})

	var sub ipc.SubscribeResult
	h.mustCall(ipc.MethodDaemonSubscribe, ipc.SubscribeParams{}, &sub)
	if !sub.Subscribed || len(sub.Events) != 5 {
		t.Fatalf("unexpected subscribe result: %+v", sub)
	}

	var (
		evMu          sync.Mutex
		seenMethods   = make(map[string]int)
		progressTicks []ipc.TransferProgressEvent
		clearTicks    int
		lastBytes     int64
		monotonicOK   = true
		stopCollect   = make(chan struct{})
		collectDone   = make(chan struct{})
	)
	go func() {
		defer close(collectDone)
		for {
			select {
			case <-stopCollect:
				return
			case notif, ok := <-h.client.Events():
				if !ok {
					return
				}
				evMu.Lock()
				seenMethods[notif.Method]++
				if notif.Method == ipc.EventTransferProgress {
					var ev ipc.TransferProgressEvent
					if json.Unmarshal(notif.Params, &ev) == nil {
						if len(ev.Transfers) == 0 {
							clearTicks++
						} else {
							for _, tr := range ev.Transfers {
								if tr.RelPath == "large.bin" {
									if tr.BytesTransferred < lastBytes {
										monotonicOK = false
									}
									lastBytes = tr.BytesTransferred
									progressTicks = append(progressTicks, ev)
									break
								}
							}
						}
					}
				}
				evMu.Unlock()
			}
		}
	}()

	var davRes ipc.AddWebDAVResult
	h.mustCall(ipc.MethodAccountAddWebDAV, ipc.AddWebDAVParams{
		AccountID:   "acct-stream",
		DisplayName: "Stream Test",
		URL:         "http://127.0.0.1:9/dav",
		User:        "alice",
		Password:    "stream-secret",
	}, &davRes)

	localRoot := filepath.Join(h.rootDir, "stream-root")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("mkdir localRoot: %v", err)
	}
	var mp ipc.MappingInfo
	h.mustCall(ipc.MethodMappingCreate, ipc.MappingCreateParams{
		ID:             "map-stream",
		AccountID:      davRes.Account.ID,
		LocalRoot:      localRoot,
		Mode:           state.ModeTwoWay,
		ConflictPolicy: state.PolicyQueue,
	}, &mp)

	// 1. Transfer 3 MiB file to produce ~96 raw progress callbacks and observe ~10 Hz throttled IPC events.
	const payloadSize = 3 * 1024 * 1024
	payload := bytes.Repeat([]byte{0xAB}, payloadSize)
	if err := os.WriteFile(filepath.Join(localRoot, "large.bin"), payload, 0o644); err != nil {
		t.Fatalf("write large.bin: %v", err)
	}
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)

	// 2. Induce and resolve a real conflict so conflict_detected and conflict_resolved flow through IPC.
	docPath := filepath.Join(localRoot, "conflict.txt")
	if err := os.WriteFile(docPath, []byte("base-v1"), 0o644); err != nil {
		t.Fatalf("write conflict.txt: %v", err)
	}
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)

	if err := os.WriteFile(docPath, []byte("local-conflict-v2"), 0o644); err != nil {
		t.Fatalf("write local conflict edit: %v", err)
	}
	if _, err := paced.SimulateEdit("conflict.txt", []byte("remote-conflict-v2-longer"), time.Now().UTC().Add(2*time.Second)); err != nil {
		t.Fatalf("SimulateEdit: %v", err)
	}
	h.mustCall(ipc.MethodSyncTriggerScan, ipc.SyncTriggerScanParams{MappingID: mp.ID}, nil)

	var cfList ipc.ConflictListResult
	h.mustCall(ipc.MethodConflictList, ipc.ConflictListParams{MappingID: mp.ID, Status: state.ConflictPending}, &cfList)
	if len(cfList.Conflicts) != 1 {
		t.Fatalf("expected 1 pending conflict, got %+v", cfList.Conflicts)
	}
	var resolved ipc.ConflictInfo
	h.mustCall(ipc.MethodConflictResolve, ipc.ConflictResolveParams{
		ConflictID: cfList.Conflicts[0].ID,
		Resolution: "keep_remote",
	}, &resolved)

	// Wait briefly for trailing notifications to be read from the IPC pipe/socket.
	deadline := time.Now().Add(3 * time.Second)
	wantEvents := []string{
		ipc.EventStateChanged,
		ipc.EventTransferProgress,
		ipc.EventConflictDetected,
		ipc.EventConflictResolved,
		ipc.EventActivityAdded,
	}
	for {
		evMu.Lock()
		allSeen := true
		for _, name := range wantEvents {
			if seenMethods[name] == 0 {
				allSeen = false
				break
			}
		}
		gotClear := clearTicks > 0
		evMu.Unlock()
		if allSeen && gotClear {
			break
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	close(stopCollect)
	<-collectDone

	evMu.Lock()
	defer evMu.Unlock()

	for _, name := range wantEvents {
		if seenMethods[name] == 0 {
			t.Errorf("never received notification %s; seen=%v", name, seenMethods)
		}
	}
	if clearTicks == 0 {
		t.Errorf("expected at least one clearing event.transfer_progress notification")
	}

	rawCount := paced.rawTicks.Load()
	if rawCount < 40 {
		t.Fatalf("expected >= 40 raw chunk progress callbacks, got %d", rawCount)
	}
	if len(progressTicks) < 3 {
		t.Fatalf("expected >= 3 throttled transfer_progress events for large.bin, got %d (raw=%d)", len(progressTicks), rawCount)
	}
	if len(progressTicks) >= int(rawCount/3) {
		t.Fatalf("transfer_progress events were not throttled: emitted=%d raw=%d", len(progressTicks), rawCount)
	}
	if !monotonicOK {
		t.Fatalf("transfer_progress bytes moved backwards")
	}

	for i := 1; i < len(progressTicks); i++ {
		delta := progressTicks[i].OccurredAt.Sub(progressTicks[i-1].OccurredAt)
		if delta < 90*time.Millisecond {
			t.Fatalf("transfer_progress interval %d too tight: %s (expected ~100ms throttle)", i, delta)
		}
	}
}
