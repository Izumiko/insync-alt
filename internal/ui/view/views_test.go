package view

import (
	"context"
	"encoding/json"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/ui"

	"insync-alt/internal/ui/ipcclient"
	"insync-alt/pkg/ipc"
)

type viewTestHarness struct {
	t      *testing.T
	srv    *mockIPCServer
	client *ipcclient.Client
	vs     *viewState
	tt     *ui.Tester
	uiCtx  *ui.Context
	posted atomic.Int64
}

func newViewTestHarness(
	t *testing.T,
	tab int,
	opts Options,
	handler func(req ipc.Request) (any, *ipc.RPCError),
) *viewTestHarness {
	t.Helper()

	clientConn, serverConn := net.Pipe()
	srv := startMockIPCServer(serverConn, handler)

	client := ipcclient.New(ipcclient.Options{
		Endpoint:    "pipe://test-views-" + t.Name(),
		NoAutostart: true,
		Dial: func(ctx context.Context, endpoint string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	if err := client.Start(context.Background()); err != nil {
		srv.close()
		t.Fatalf("client.Start: %v", err)
	}
	t.Cleanup(srv.close)
	t.Cleanup(func() { _ = client.Close() })

	opts.Client = client
	if opts.Version == "" {
		opts.Version = "0.1.0"
	}
	vs := newViewState(client, opts)
	vs.activeTab.Set(tab)

	h := &viewTestHarness{
		t:      t,
		srv:    srv,
		client: client,
		vs:     vs,
	}

	root := mainView(vs)
	h.tt = ui.NewTester(func() {
		h.uiCtx = ui.Current()
		root()
	}, 1080, 760)
	t.Cleanup(h.tt.Close)

	unsub := client.Subscribe(func(snap ipcclient.Snapshot) {
		h.uiCtx.Post(func() {
			vs.applySnapshot(snap)
		})
		h.posted.Add(1)
	})
	t.Cleanup(unsub)

	waitUntil(t, 2*time.Second, "initial snapshot connected", client.Connected)
	h.tt.Frame()
	return h
}

func (h *viewTestHarness) assertCleanGraph() {
	h.t.Helper()
	if u := h.tt.Untracked(); len(u) > 0 {
		h.t.Fatalf("untracked signal reads: %v", u)
	}
	if ow := h.tt.OwnedWrites(); len(ow) > 0 {
		h.t.Fatalf("owned writes detected: %v", ow)
	}
	if h.srv.shutdownSeen.Load() {
		h.t.Fatalf("UI unexpectedly sent daemon.shutdown")
	}
}

func (h *viewTestHarness) fillInput(label, text string) {
	h.t.Helper()
	node, ok := h.tt.AccessByRole(ui.RoleTextField, label)
	if !ok {
		h.t.Fatalf("text field %q not found", label)
	}
	b := node.Bounds
	h.tt.ClickAt(ui.Point{X: b.X + b.W/2, Y: b.Y + b.H/2})
	h.tt.Key(ui.Cmd, ui.KeyA)
	h.tt.Key(0, ui.KeyBackspace)
	h.tt.Type(text)
}

func (h *viewTestHarness) selectOption(label, optionText string) {
	h.t.Helper()
	if err := h.tt.Click(label); err != nil {
		h.t.Fatalf("open select %q: %v", label, err)
	}
	if err := h.tt.Click(optionText); err != nil {
		h.t.Fatalf("choose option %q in %q: %v", optionText, label, err)
	}
}

func (h *viewTestHarness) scrollIntoView(label string) {
	h.t.Helper()
	delta := float32(150)
	// Point (20, 500) is inside the outer ScrollView's left card-padding gutter, avoiding inner Tree/TextArea scrollers.
	scrollPt := ui.Point{X: 20, Y: 500}
	for range 10 {
		r, ok := h.tt.Find(label)
		if !ok {
			return
		}
		if r.Y >= 100 && r.Y+r.H <= 730 {
			return
		}
		if r.Y < 100 && delta > 0 {
			delta = -delta
		} else if r.Y+r.H > 730 && delta < 0 {
			delta = -delta
		}
		h.tt.Scroll(scrollPt, 0, delta)
	}
}

func TestAccountsTab_AddWebDAVAndClearSecrets(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu       sync.Mutex
		accounts []ipc.AccountInfo
		gotDAV   *ipc.AddWebDAVParams
	)

	h := newViewTestHarness(t, TabAccounts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: len(accounts)}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: slices.Clone(accounts)}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodAccountAddWebDAV:
			var p ipc.AddWebDAVParams
			if err := json.Unmarshal(req.Params, &p); err != nil {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: err.Error()}
			}
			cp := p
			gotDAV = &cp
			acc := ipc.AccountInfo{
				ID:          "acc-dav",
				Provider:    "webdav",
				DisplayName: p.DisplayName,
				Status:      "active",
				CreatedAt:   now,
				UpdatedAt:   now,
			}
			accounts = append(accounts, acc)
			return ipc.AddWebDAVResult{Account: acc}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("click Add Account: %v", err)
	}
	h.selectOption("Provider", "webdav")
	h.fillInput("Display Name", "Home NAS")
	h.fillInput("Server URL", "https://nas.example.com/dav")
	h.selectOption("Vendor", "nextcloud")
	h.fillInput("Username", "alice")
	h.fillInput("Password", "super-secret-pass")

	if err := h.tt.Click("Save Account"); err != nil {
		t.Fatalf("click Save Account: %v", err)
	}

	waitUntil(t, 2*time.Second, "account.add_webdav and dialog close", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := gotDAV != nil
		mu.Unlock()
		return done && !h.vs.busy.Peek() && len(h.vs.snapshot.Peek().Accounts) == 1
	})
	h.tt.Frame()

	mu.Lock()
	dav := gotDAV
	mu.Unlock()
	if dav.DisplayName != "Home NAS" || dav.URL != "https://nas.example.com/dav" || dav.Vendor != "nextcloud" || dav.User != "alice" || dav.Password != "super-secret-pass" {
		t.Fatalf("unexpected AddWebDAVParams: %+v", dav)
	}
	if h.tt.HasText("super-secret-pass") {
		t.Fatalf("plaintext password leaked in UI texts: %v", h.tt.Texts())
	}
	if !h.tt.HasText("Home NAS") {
		t.Fatalf("expected new account Home NAS in list; texts=%v", h.tt.Texts())
	}

	// Reopening Add Account and selecting webdav must show a blank password field.
	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("reopen Add Account: %v", err)
	}
	h.selectOption("Provider", "webdav")
	passNode, ok := h.tt.AccessByRole(ui.RoleTextField, "Password")
	if !ok {
		t.Fatalf("Password field not found in reopened dialog")
	}
	if passNode.Value != "" {
		t.Fatalf("reopened Password field value = %q, want empty", passNode.Value)
	}

	h.assertCleanGraph()
}

func TestAccountsTab_OAuthManualFlowAndBYOCID(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu          sync.Mutex
		accounts    []ipc.AccountInfo
		gotStart    *ipc.StartOAuthParams
		gotComplete *ipc.CompleteOAuthParams
		openedURLs  []string
	)

	h := newViewTestHarness(t, TabAccounts, Options{
		OpenExternal: func(rawURL string) error {
			mu.Lock()
			openedURLs = append(openedURLs, rawURL)
			mu.Unlock()
			return nil
		},
	}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: len(accounts)}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: slices.Clone(accounts)}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodAccountStartOAuth:
			var p ipc.StartOAuthParams
			if err := json.Unmarshal(req.Params, &p); err != nil {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: err.Error()}
			}
			cp := p
			gotStart = &cp
			return ipc.StartOAuthResult{
				SessionID:      "sess-123",
				AccountID:      "acc-g",
				Mode:           "manual",
				AuthURL:        "https://accounts.example.com/oauth?state=xyz",
				RedirectURL:    "http://127.0.0.1/callback",
				FallbackReason: "Loopback listener disabled in headless mode",
			}, nil
		case ipc.MethodAccountCompleteOAuth:
			var p ipc.CompleteOAuthParams
			if err := json.Unmarshal(req.Params, &p); err != nil {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: err.Error()}
			}
			cp := p
			gotComplete = &cp
			acc := ipc.AccountInfo{
				ID:          "acc-g",
				Provider:    "gdrive",
				DisplayName: "Google Work",
				Status:      "active",
				CreatedAt:   now,
				UpdatedAt:   now,
			}
			accounts = append(accounts, acc)
			return ipc.CompleteOAuthResult{Account: acc}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("click Add Account: %v", err)
	}
	h.selectOption("Provider", "gdrive")
	h.fillInput("Display Name", "Google Work")
	h.fillInput("Client ID", "my-client-id")
	h.fillInput("Client Secret", "my-client-secret")
	if err := h.tt.Click("Headless / manual code"); err != nil {
		t.Fatalf("toggle headless: %v", err)
	}
	if err := h.tt.Click("Start Authorization"); err != nil {
		t.Fatalf("click Start Authorization: %v", err)
	}

	waitUntil(t, 2*time.Second, "oauth session returned", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Open in Browser")
	})

	mu.Lock()
	start := gotStart
	mu.Unlock()
	if start == nil || start.Provider != "gdrive" || start.ClientID != "my-client-id" || start.ClientSecret != "my-client-secret" || !start.Headless {
		t.Fatalf("unexpected StartOAuthParams: %+v", start)
	}
	if !h.tt.HasText("Loopback listener disabled in headless mode") {
		t.Fatalf("expected FallbackReason displayed; texts=%v", h.tt.Texts())
	}

	if err := h.tt.Click("Open in Browser"); err != nil {
		t.Fatalf("click Open in Browser: %v", err)
	}
	waitUntil(t, 2*time.Second, "OpenExternal invoked", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return slices.Equal(openedURLs, []string{"https://accounts.example.com/oauth?state=xyz"})
	})

	h.fillInput("Callback URL or Code", "auth-code-secret-99")
	if err := h.tt.Click("Complete Authorization"); err != nil {
		t.Fatalf("click Complete Authorization: %v", err)
	}

	waitUntil(t, 2*time.Second, "complete_oauth finished", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := gotComplete != nil
		mu.Unlock()
		return done && !h.vs.busy.Peek() && len(h.vs.snapshot.Peek().Accounts) == 1
	})
	h.tt.Frame()

	mu.Lock()
	comp := gotComplete
	mu.Unlock()
	if comp.SessionID != "sess-123" || comp.CodeOrCallbackURL != "auth-code-secret-99" {
		t.Fatalf("unexpected CompleteOAuthParams: %+v", comp)
	}
	if h.tt.HasText("my-client-secret") || h.tt.HasText("auth-code-secret-99") {
		t.Fatalf("plaintext secret leaked in UI texts: %v", h.tt.Texts())
	}

	// Reopening Add Account must have blank Client Secret.
	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("reopen Add Account: %v", err)
	}
	secNode, ok := h.tt.AccessByRole(ui.RoleTextField, "Client Secret")
	if !ok {
		t.Fatalf("Client Secret field not found")
	}
	if secNode.Value != "" {
		t.Fatalf("Client Secret value after reopen = %q, want empty", secNode.Value)
	}

	h.assertCleanGraph()
}

func TestMappingsTab_CreateBackupMappingWithDirectoryPickerAndRemoteBrowser(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu          sync.Mutex
		mappings    []ipc.MappingInfo
		gotCreate   *ipc.MappingCreateParams
		treeQueries []string
		pickerCalls int
	)

	var uiGoroutineID = func() int {
		var buf [64]byte
		n := runtime.Stack(buf[:], false)
		line := string(buf[:n])
		if i := strings.Index(line, "["); i > 0 {
			line = line[:i]
		}
		var id int
		for _, ch := range line {
			if ch >= '0' && ch <= '9' {
				id = id*10 + int(ch-'0')
			}
		}
		return id
	}
	mainGID := uiGoroutineID()
	var pickerGID int

	h := newViewTestHarness(t, TabAccounts, Options{
		PickDirectory: func(parent *mygo.Window, title string) (string, error) {
			mu.Lock()
			pickerCalls++
			pickerGID = uiGoroutineID()
			mu.Unlock()
			return "/picked/photos", nil
		},
	}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: len(mappings)}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "onedrive", DisplayName: "Personal OneDrive", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: slices.Clone(mappings)}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListTree:
			var p ipc.RemoteListTreeParams
			_ = json.Unmarshal(req.Params, &p)
			treeQueries = append(treeQueries, p.Path)
			if p.Path == "" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "Docs", IsDir: true},
					{RelPath: "readme.txt", IsDir: false},
				}}, nil
			}
			return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{}}, nil
		case ipc.MethodMappingCreate:
			var p ipc.MappingCreateParams
			if err := json.Unmarshal(req.Params, &p); err != nil {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: err.Error()}
			}
			cp := p
			gotCreate = &cp
			m := ipc.MappingInfo{
				ID:                 "map-new",
				AccountID:          p.AccountID,
				LocalRoot:          p.LocalRoot,
				RemoteRoot:         p.RemoteRoot,
				Mode:               p.Mode,
				BackupDeleteRemote: p.BackupDeleteRemote,
				ConflictPolicy:     p.ConflictPolicy,
				PollIntervalSec:    p.PollIntervalSec,
				Status:             "idle",
				CreatedAt:          now,
				UpdatedAt:          now,
			}
			mappings = append(mappings, m)
			return m, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	if err := h.tt.Click("New Mapping"); err != nil {
		t.Fatalf("click New Mapping: %v", err)
	}

	if err := h.tt.Click("Browse…"); err != nil {
		t.Fatalf("click Browse…: %v", err)
	}
	waitUntil(t, 2*time.Second, "PickDirectory result populated", func() bool {
		h.tt.Frame()
		node, ok := h.tt.AccessByRole(ui.RoleTextField, "Local Directory")
		return ok && node.Value == "/picked/photos"
	})
	mu.Lock()
	if pickerCalls != 1 {
		t.Fatalf("pickerCalls = %d, want 1", pickerCalls)
	}
	if pickerGID == mainGID {
		t.Fatalf("PickDirectory ran on UI goroutine %d; must run off main thread", pickerGID)
	}
	mu.Unlock()

	if err := h.tt.Click("Load Remote"); err != nil {
		t.Fatalf("click Load Remote: %v", err)
	}
	waitUntil(t, 2*time.Second, "remote Docs folder rendered", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Docs")
	})

	if err := h.tt.Click("Open folder Docs"); err != nil {
		t.Fatalf("click Docs folder: %v", err)
	}
	waitUntil(t, 2*time.Second, "remote.list_tree Docs loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Remote: /Docs")
	})

	if err := h.tt.Click("Use This Folder"); err != nil {
		t.Fatalf("click Use This Folder: %v", err)
	}
	remNode, ok := h.tt.AccessByRole(ui.RoleTextField, "Remote Directory")
	if !ok || remNode.Value != "Docs" {
		t.Fatalf("Remote Directory = %q (ok=%v), want Docs", remNode.Value, ok)
	}

	h.selectOption("Mode", "backup")
	if err := h.tt.Click("backup_delete_remote"); err != nil {
		t.Fatalf("check backup_delete_remote: %v", err)
	}
	h.selectOption("Conflict Policy", "auto_rename")

	if err := h.tt.Click("Create Mapping"); err != nil {
		t.Fatalf("click Create Mapping: %v", err)
	}

	waitUntil(t, 2*time.Second, "mapping.create completed", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := gotCreate != nil
		mu.Unlock()
		return done && !h.vs.busy.Peek() && len(h.vs.snapshot.Peek().Mappings) == 1
	})
	h.tt.Frame()

	mu.Lock()
	cr := gotCreate
	queries := slices.Clone(treeQueries)
	mu.Unlock()
	if cr.AccountID != "acc-1" || cr.LocalRoot != "/picked/photos" || cr.RemoteRoot != "Docs" ||
		cr.Mode != "backup" || !cr.BackupDeleteRemote || cr.ConflictPolicy != "auto_rename" {
		t.Fatalf("unexpected MappingCreateParams: %+v", cr)
	}
	if !slices.Contains(queries, "") || !slices.Contains(queries, "Docs") {
		t.Fatalf("expected remote.list_tree queries for root and Docs; got %v", queries)
	}
	if !h.tt.HasText("backup_delete_remote") {
		t.Fatalf("expected backup_delete_remote badge on created mapping; texts=%v", h.tt.Texts())
	}

	h.assertCleanGraph()
}

func TestRulesTab_SelectiveSyncAndIgnoreEditor(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu             sync.Mutex
		savedUpdate    *ipc.MappingUpdateParams
		listTreeCalls  []ipc.RemoteListTreeParams
		ignoreByScope = map[string][]string{
			"global": {"*.tmp"},
			"map-1":  {"build/"},
		}
		ignoreOptsByScope = map[string][2]string{
			"global": {"disabled", "disabled"},
			"map-1":  {"inherit", "inherit"},
		}
		gotIgnoreSets []ipc.IgnoreSetParams
		failIgnore    bool
	)

	h := newViewTestHarness(t, TabRules, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: 1}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "dropbox", DisplayName: "DB", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: []ipc.MappingInfo{{
				ID: "map-1", AccountID: "acc-1", LocalRoot: "/work", RemoteRoot: "Work", Mode: "two_way", SelectiveDefault: "include", Status: "idle", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListTree:
			var p ipc.RemoteListTreeParams
			if err := json.Unmarshal(req.Params, &p); err != nil {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: err.Error()}
			}
			listTreeCalls = append(listTreeCalls, p)
			if p.Recursive {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: "expected lazy Recursive=false"}
			}
			if p.Path == "Work" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "Work", IsDir: true},
					{RelPath: "Work/Projects", IsDir: true},
					{RelPath: "Other", IsDir: true},
					{RelPath: "WorkOther/ShouldSkip", IsDir: true},
				}}, nil
			}
			if p.Path == "Work/Projects" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "Work/Projects/Archive", IsDir: true},
				}}, nil
			}
			return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: "unexpected remote.list_tree path " + p.Path}
		case ipc.MethodSelectiveSyncGet:
			return ipc.SelectiveSyncGetResult{
				MappingID: "map-1",
				Rules: []ipc.SelectiveRuleDTO{
					{RelPath: "Projects", Rule: "include", AutoSyncNewChildren: false},
				},
			}, nil
		case ipc.MethodMappingUpdate:
			var p ipc.MappingUpdateParams
			_ = json.Unmarshal(req.Params, &p)
			cp := p
			savedUpdate = &cp
			return ipc.MappingInfo{
				ID:               p.MappingID,
				AccountID:        "acc-1",
				LocalRoot:        "/work",
				RemoteRoot:       "Work",
				Mode:             "two_way",
				SelectiveDefault: "include",
				Status:           "idle",
				CreatedAt:        now,
				UpdatedAt:        now,
			}, nil
		case ipc.MethodIgnoreGet:
			var p ipc.IgnoreGetParams
			_ = json.Unmarshal(req.Params, &p)
			opts := ignoreOptsByScope[p.Scope]
			globalOpts := ignoreOptsByScope["global"]
			return ipc.IgnoreGetResult{
				Scope:                   p.Scope,
				Patterns:                slices.Clone(ignoreByScope[p.Scope]),
				RespectGitignore:        opts[0],
				RespectSyncignore:       opts[1],
				GlobalRespectGitignore:  globalOpts[0] == "enabled",
				GlobalRespectSyncignore: globalOpts[1] == "enabled",
			}, nil
		case ipc.MethodIgnoreSet:
			var p ipc.IgnoreSetParams
			_ = json.Unmarshal(req.Params, &p)
			if failIgnore {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: "invalid ignore pattern: [bad"}
			}
			gotIgnoreSets = append(gotIgnoreSets, p)
			ignoreByScope[p.Scope] = slices.Clone(p.Patterns)
			opts := ignoreOptsByScope[p.Scope]
			if p.RespectGitignore != nil {
				opts[0] = *p.RespectGitignore
			}
			if p.RespectSyncignore != nil {
				opts[1] = *p.RespectSyncignore
			}
			ignoreOptsByScope[p.Scope] = opts
			globalOpts := ignoreOptsByScope["global"]
			return ipc.IgnoreGetResult{
				Scope:                   p.Scope,
				Patterns:                slices.Clone(p.Patterns),
				RespectGitignore:        opts[0],
				RespectSyncignore:       opts[1],
				GlobalRespectGitignore:  globalOpts[0] == "enabled",
				GlobalRespectSyncignore: globalOpts[1] == "enabled",
			}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	waitUntil(t, 2*time.Second, "remote tree root and global ignore loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Projects") && h.tt.HasText("*.tmp")
	})
	if h.tt.HasText("Archive") {
		t.Fatalf("expected Archive not yet loaded before expanding Projects; texts=%v", h.tt.Texts())
	}
	if h.tt.HasText("Other") || h.tt.HasText("ShouldSkip") {
		t.Fatalf("out-of-root remote entries leaked into selective sync tree; texts=%v", h.tt.Texts())
	}

	// Expand Projects lazily to load Archive.
	if err := h.tt.Focus("Remote Files & Folders"); err != nil {
		t.Fatalf("focus selective tree: %v", err)
	}
	h.tt.Key(0, ui.KeyDown)
	h.tt.Key(0, ui.KeyRight)
	waitUntil(t, 2*time.Second, "Archive lazily loaded on expand", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Archive")
	})

	// Toggle Projects to exclude and enable auto_sync_new_children on Projects.
	if err := h.tt.Click("Include Projects"); err != nil {
		t.Fatalf("toggle Include Projects: %v", err)
	}
	if err := h.tt.Click("auto_sync_new_children Projects"); err != nil {
		t.Fatalf("toggle auto_sync_new_children Projects: %v", err)
	}
	if err := h.tt.Click("Save Selective Rules"); err != nil {
		t.Fatalf("click Save Selective Rules: %v", err)
	}

	waitUntil(t, 2*time.Second, "mapping.update RPC", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := savedUpdate != nil
		mu.Unlock()
		return done && !h.vs.busy.Peek()
	})
	h.tt.Frame()

	mu.Lock()
	upd := savedUpdate
	calls := slices.Clone(listTreeCalls)
	mu.Unlock()
	if upd.MappingID != "map-1" || upd.SelectiveDefault == nil || *upd.SelectiveDefault != "include" ||
		upd.SelectiveRules == nil || len(*upd.SelectiveRules) != 1 ||
		(*upd.SelectiveRules)[0].RelPath != "Projects" || (*upd.SelectiveRules)[0].Rule != "exclude" || !(*upd.SelectiveRules)[0].AutoSyncNewChildren {
		t.Fatalf("unexpected MappingUpdateParams: %+v", upd)
	}
	if len(calls) < 2 || calls[0].Recursive || calls[1].Recursive {
		t.Fatalf("expected lazy Recursive=false list_tree calls, got %+v", calls)
	}

	// Verify global ignore options + descriptions render, toggle both, edit patterns, and save.
	for _, want := range []string{
		"Respect .gitignore files",
		"Reads .gitignore files in the sync root and subfolders to ignore matching files and folders (.gitignore itself still syncs; existing files are not deleted).",
		"Ignore folders containing .syncignore",
		"Skips syncing any folder and all of its contents when a .syncignore file is present inside it (existing files are not deleted).",
	} {
		if !h.tt.HasText(want) {
			t.Fatalf("expected global ignore UI text %q; texts=%v", want, h.tt.Texts())
		}
	}
	h.scrollIntoView("Respect .gitignore files")
	if err := h.tt.Click("Respect .gitignore files"); err != nil {
		t.Fatalf("toggle Respect .gitignore files: %v", err)
	}
	h.scrollIntoView("Ignore folders containing .syncignore")
	if err := h.tt.Click("Ignore folders containing .syncignore"); err != nil {
		t.Fatalf("toggle Ignore folders containing .syncignore: %v", err)
	}
	if !h.tt.HasText("Unsaved changes") {
		t.Fatalf("expected Unsaved changes after toggling ignore options; texts=%v", h.tt.Texts())
	}

	// Edit global ignore rules and save.
	h.scrollIntoView("Ignore Patterns")
	h.fillInput("Ignore Patterns", "*.log\nnode_modules/")
	h.scrollIntoView("Save Ignore Rules")
	if err := h.tt.Click("Save Ignore Rules"); err != nil {
		t.Fatalf("save global ignore: %v", err)
	}
	waitUntil(t, 2*time.Second, "global ignore.set RPC", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := len(gotIgnoreSets) == 1
		mu.Unlock()
		return done && !h.vs.busy.Peek()
	})
	mu.Lock()
	if gotIgnoreSets[0].Scope != "global" || !slices.Equal(gotIgnoreSets[0].Patterns, []string{"*.log", "node_modules/"}) ||
		gotIgnoreSets[0].RespectGitignore == nil || *gotIgnoreSets[0].RespectGitignore != "enabled" ||
		gotIgnoreSets[0].RespectSyncignore == nil || *gotIgnoreSets[0].RespectSyncignore != "enabled" {
		t.Fatalf("unexpected global ignore.set: %+v", gotIgnoreSets[0])
	}
	mu.Unlock()

	// Switch ignore scope to Selected Mapping and verify Inherit Global (Enabled) dropdowns + override save.
	h.scrollIntoView("Selected Mapping")
	if err := h.tt.Click("Selected Mapping"); err != nil {
		t.Fatalf("switch ignore scope: %v", err)
	}
	waitUntil(t, 2*time.Second, "mapping ignore loaded", func() bool {
		h.tt.Frame()
		node, ok := h.tt.AccessByRole(ui.RoleTextField, "Ignore Patterns")
		return ok && node.Value == "build/" && h.tt.HasText("Inherit Global (Enabled)")
	})

	h.scrollIntoView("Respect .gitignore files")
	h.selectOption("Respect .gitignore files", "Disabled")
	h.scrollIntoView("Ignore Patterns")
	h.fillInput("Ignore Patterns", "dist/\n*.cache")
	h.scrollIntoView("Save Ignore Rules")
	if err := h.tt.Click("Save Ignore Rules"); err != nil {
		t.Fatalf("save mapping ignore: %v", err)
	}
	waitUntil(t, 2*time.Second, "mapping ignore.set RPC", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := len(gotIgnoreSets) == 2
		mu.Unlock()
		return done && !h.vs.busy.Peek()
	})
	mu.Lock()
	if gotIgnoreSets[1].Scope != "map-1" || !slices.Equal(gotIgnoreSets[1].Patterns, []string{"dist/", "*.cache"}) ||
		gotIgnoreSets[1].RespectGitignore == nil || *gotIgnoreSets[1].RespectGitignore != "disabled" ||
		gotIgnoreSets[1].RespectSyncignore == nil || *gotIgnoreSets[1].RespectSyncignore != "inherit" {
		t.Fatalf("unexpected mapping ignore.set: %+v", gotIgnoreSets[1])
	}
	failIgnore = true
	mu.Unlock()

	// Trigger invalid-pattern error and verify it surfaces visibly.
	h.scrollIntoView("Ignore Patterns")
	h.fillInput("Ignore Patterns", "[bad")
	h.scrollIntoView("Save Ignore Rules")
	if err := h.tt.Click("Save Ignore Rules"); err != nil {
		t.Fatalf("save invalid ignore: %v", err)
	}
	waitUntil(t, 2*time.Second, "ignore validation error displayed", func() bool {
		h.tt.Frame()
		return h.tt.HasText("invalid ignore pattern: [bad")
	})

	h.assertCleanGraph()
}

func TestConflictsTab_BackupKeepRemoteGuardBatchAndPolicies(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu             sync.Mutex
		defaultPolicy  = "queue"
		mappings       = []ipc.MappingInfo{
			{ID: "map-two", AccountID: "acc-1", LocalRoot: "/two", RemoteRoot: "Two", Mode: "two_way", ConflictPolicy: "inherit", Status: "conflict", CreatedAt: now, UpdatedAt: now},
			{ID: "map-bak", AccountID: "acc-1", LocalRoot: "/bak", RemoteRoot: "Bak", Mode: "backup", ConflictPolicy: "queue", Status: "conflict", CreatedAt: now, UpdatedAt: now},
		}
		conflicts = []ipc.ConflictInfo{
			{
				ID:             "c-two",
				MappingID:      "map-two",
				RelPath:        "notes.txt",
				Kind:           "local_edit_remote_edit",
				LocalMetaJSON:  `{"Size":128,"ModTime":"2026-01-02T03:04:05Z","ContentHash":"abcdef1234567890"}`,
				RemoteMetaJSON: `{"Size":256,"ETag":"etag-999"}`,
				Status:         "pending",
				CreatedAt:      now,
			},
			{
				ID:             "c-bak",
				MappingID:      "map-bak",
				RelPath:        "backup.bin",
				Kind:           "local_edit_remote_edit",
				LocalMetaJSON:  `raw-local-meta`,
				RemoteMetaJSON: `{}`,
				Status:         "pending",
				CreatedAt:      now,
			},
		}
		resolvedCalls []ipc.ConflictResolveParams
		policyCalls   []ipc.ConflictSetPolicyParams
	)

	h := newViewTestHarness(t, TabConflicts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{
				State:                 "conflict",
				DefaultConflictPolicy: defaultPolicy,
				AccountCount:          1,
				MappingCount:          len(mappings),
				PendingConflicts:      len(conflicts),
			}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "webdav", DisplayName: "DAV", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: slices.Clone(mappings)}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{Conflicts: slices.Clone(conflicts)}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodConflictResolve:
			var p ipc.ConflictResolveParams
			_ = json.Unmarshal(req.Params, &p)
			resolvedCalls = append(resolvedCalls, p)
			for i := range conflicts {
				if conflicts[i].ID == p.ConflictID {
					conflicts[i].Status = "resolved"
					conflicts[i].Resolution = p.Resolution
					ts := now
					conflicts[i].ResolvedAt = &ts
					return conflicts[i], nil
				}
			}
			return nil, &ipc.RPCError{Code: ipc.CodeNotFound, Message: p.ConflictID}
		case ipc.MethodConflictSetPolicy:
			var p ipc.ConflictSetPolicyParams
			_ = json.Unmarshal(req.Params, &p)
			policyCalls = append(policyCalls, p)
			if p.MappingID == "" {
				defaultPolicy = p.Policy
			} else {
				for i := range mappings {
					if mappings[i].ID == p.MappingID {
						mappings[i].ConflictPolicy = p.Policy
					}
				}
			}
			return p, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	// Metadata parsing and raw fallback must both render.
	if !h.tt.HasText("128 B") || !h.tt.HasText("raw-local-meta") {
		t.Fatalf("expected parsed and raw conflict meta; texts=%v", h.tt.Texts())
	}

	// Conflict Center rows must render mappingLabel(snap, m), not just bare account display name.
	// Each label appears once in Conflict Policy and once in Conflict Center.
	texts := h.tt.Texts()
	countText := func(target string) int {
		n := 0
		for _, s := range texts {
			if s == target {
				n++
			}
		}
		return n
	}
	if got := countText("DAV (/two → Two)"); got < 2 {
		t.Fatalf("expected DAV (/two → Two) in both Conflict Policy and Conflict Center (count=%d); texts=%v", got, texts)
	}
	if got := countText("DAV (/bak → Bak)"); got < 2 {
		t.Fatalf("expected DAV (/bak → Bak) in both Conflict Policy and Conflict Center (count=%d); texts=%v", got, texts)
	}
	if slices.Contains(texts, "DAV") {
		t.Fatalf("expected mappingLabel instead of bare account name DAV in conflict row; texts=%v", texts)
	}

	// Per-row Keep Remote on backup mapping must be disabled; on two_way must be enabled.
	bakBtn, ok := h.tt.AccessByRole(ui.RoleButton, "Keep Remote c-bak")
	if !ok || !bakBtn.Disabled {
		t.Fatalf("Keep Remote c-bak: found=%v disabled=%v, want found & disabled", ok, bakBtn.Disabled)
	}
	twoBtn, ok := h.tt.AccessByRole(ui.RoleButton, "Keep Remote c-two")
	if !ok || twoBtn.Disabled {
		t.Fatalf("Keep Remote c-two: found=%v disabled=%v, want found & enabled", ok, twoBtn.Disabled)
	}

	// Selecting both conflicts must disable batch Keep Remote and show the backup hint.
	if err := h.tt.Click("Select c-two"); err != nil {
		t.Fatalf("select c-two: %v", err)
	}
	if err := h.tt.Click("Select c-bak"); err != nil {
		t.Fatalf("select c-bak: %v", err)
	}
	h.tt.Frame()

	batchRemote, ok := h.tt.AccessByRole(ui.RoleButton, "Batch Keep Remote")
	if !ok || !batchRemote.Disabled {
		t.Fatalf("Batch Keep Remote: found=%v disabled=%v, want found & disabled", ok, batchRemote.Disabled)
	}
	if !h.tt.HasText("Keep Remote is unavailable for backup mappings") {
		t.Fatalf("expected backup keep_remote hint visible; texts=%v", h.tt.Texts())
	}

	// Resolve c-bak with keep_both.
	if err := h.tt.Click("Keep Both c-bak"); err != nil {
		t.Fatalf("click Keep Both c-bak: %v", err)
	}
	waitUntil(t, 2*time.Second, "conflict.resolve c-bak keep_both", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := len(resolvedCalls) == 1
		mu.Unlock()
		return done && !h.vs.busy.Peek()
	})
	mu.Lock()
	if resolvedCalls[0].ConflictID != "c-bak" || resolvedCalls[0].Resolution != "keep_both" {
		t.Fatalf("unexpected resolve call: %+v", resolvedCalls[0])
	}
	mu.Unlock()

	// Defensive batch check: calling resolveConflictsBatch directly with keep_remote on backup must refuse backup item without stopping silently.
	snapCopy := h.client.Snapshot()
	pendingTwo := ipc.ConflictInfo{ID: "c-two", MappingID: "map-two", RelPath: "notes.txt", Status: "pending"}
	pendingBak := ipc.ConflictInfo{ID: "c-bak", MappingID: "map-bak", RelPath: "backup.bin", Status: "pending"}
	succeeded, resolvedIDs, errs := resolveConflictsBatch(context.Background(), h.client, snapCopy, []ipc.ConflictInfo{pendingBak, pendingTwo}, "keep_remote")
	if succeeded != 1 || !slices.Equal(resolvedIDs, []string{"c-two"}) || len(errs) != 1 || !strings.Contains(errs[0], "Keep Remote is unavailable for backup mappings") {
		t.Fatalf("defensive batch resolve got succeeded=%d resolvedIDs=%v errs=%v", succeeded, resolvedIDs, errs)
	}

	// Switch global and per-mapping policies.
	h.selectOption("Global Conflict Policy", "auto_rename")
	waitUntil(t, 2*time.Second, "global conflict.set_policy", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := len(policyCalls) == 1
		mu.Unlock()
		return done && !h.vs.busy.Peek()
	})
	h.selectOption("Policy for map-two", "queue")
	waitUntil(t, 2*time.Second, "mapping conflict.set_policy", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := len(policyCalls) == 2
		mu.Unlock()
		return done && !h.vs.busy.Peek()
	})
	mu.Lock()
	if policyCalls[0].MappingID != "" || policyCalls[0].Policy != "auto_rename" {
		t.Fatalf("unexpected global policy call: %+v", policyCalls[0])
	}
	if policyCalls[1].MappingID != "map-two" || policyCalls[1].Policy != "queue" {
		t.Fatalf("unexpected mapping policy call: %+v", policyCalls[1])
	}
	mu.Unlock()

	h.assertCleanGraph()
}

func TestActivityLogDisplaysStreamedEventsAndFilters(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu                sync.Mutex
		activityListCalls int
		includeRefreshed  bool
	)

	h := newViewTestHarness(t, TabConflicts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: 2}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "onedrive", DisplayName: "OD", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: []ipc.MappingInfo{
				{ID: "map-1", AccountID: "acc-1", LocalRoot: "/alpha", RemoteRoot: "Alpha", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now},
				{ID: "map-2", AccountID: "acc-1", LocalRoot: "/beta", RemoteRoot: "Beta", Mode: "backup", Status: "idle", CreatedAt: now, UpdatedAt: now},
			}}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			activityListCalls++
			var p ipc.ActivityListParams
			_ = json.Unmarshal(req.Params, &p)
			items := []ipc.ActivityInfo{
				{ID: 1, MappingID: "map-1", RelPath: "alpha/doc.txt", Kind: "upload", Message: "Uploaded alpha doc", CreatedAt: now},
			}
			if includeRefreshed {
				items = append(items, ipc.ActivityInfo{
					ID: 3, MappingID: "map-1", RelPath: "alpha/refreshed.txt", Kind: "download", Message: "Refreshed server activity", CreatedAt: now,
				})
			}
			return ipc.ActivityListResult{Activities: items}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	if !h.tt.HasText("Uploaded alpha doc") {
		t.Fatalf("expected initial activity item; texts=%v", h.tt.Texts())
	}

	// Stream a live activity event for map-2.
	before := h.posted.Load()
	if err := h.srv.notify(ipc.EventActivityAdded, ipc.ActivityAddedEvent{
		MappingID: "map-2",
		Activity: ipc.ActivityInfo{
			ID:        2,
			MappingID: "map-2",
			RelPath:   "beta/archive.zip",
			Kind:      "backup_upload",
			Message:   "Backed up archive",
			CreatedAt: now,
		},
		OccurredAt: now,
	}); err != nil {
		t.Fatalf("notify activity_added: %v", err)
	}
	waitUntil(t, 2*time.Second, "streamed activity posted", func() bool {
		return h.posted.Load() > before && len(h.client.Snapshot().Activities) == 2
	})
	h.tt.Frame()

	if !h.tt.HasText("Backed up archive") {
		t.Fatalf("expected live streamed activity; texts=%v", h.tt.Texts())
	}

	// Filter by mapping map-2.
	h.selectOption("Filter Activity by Mapping", "OD (/beta → Beta)")
	h.tt.Frame()
	if h.tt.HasText("Uploaded alpha doc") || !h.tt.HasText("Backed up archive") {
		t.Fatalf("expected only map-2 activity after mapping filter; texts=%v", h.tt.Texts())
	}

	// Search text filter.
	h.selectOption("Filter Activity by Mapping", "All Mappings")
	h.fillInput("Search Activity", "alpha/doc")
	h.tt.Frame()
	if !h.tt.HasText("Uploaded alpha doc") || h.tt.HasText("Backed up archive") {
		t.Fatalf("expected only alpha/doc activity after search; texts=%v", h.tt.Texts())
	}

	// Refresh button must issue a new activity.list RPC and display the refreshed entry.
	h.fillInput("Search Activity", "")
	mu.Lock()
	beforeCalls := activityListCalls
	includeRefreshed = true
	mu.Unlock()
	if err := h.tt.Click("Refresh Activity"); err != nil {
		t.Fatalf("click Refresh Activity: %v", err)
	}
	waitUntil(t, 2*time.Second, "activity.list refresh completed", func() bool {
		h.tt.Frame()
		mu.Lock()
		delta := activityListCalls - beforeCalls
		mu.Unlock()
		return delta > 0 && h.tt.HasText("Refreshed server activity")
	})

	h.assertCleanGraph()
}

func TestAccountsTab_WebDAVReauthPreservesVendor(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu        sync.Mutex
		gotReauth *ipc.AccountReauthParams
	)

	h := newViewTestHarness(t, TabAccounts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-dav", Provider: "webdav", DisplayName: "Nextcloud NAS", Status: "reauth_required", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodAccountReauth:
			var p ipc.AccountReauthParams
			_ = json.Unmarshal(req.Params, &p)
			cp := p
			gotReauth = &cp
			return ipc.AccountReauthResult{Account: ipc.AccountInfo{
				ID: "acc-dav", Provider: "webdav", DisplayName: "Nextcloud NAS", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	if err := h.tt.Click("Reauth"); err != nil {
		t.Fatalf("click Reauth: %v", err)
	}
	if !h.tt.HasText("Unchanged") {
		t.Fatalf("expected Vendor to default to Unchanged on WebDAV reauth; texts=%v", h.tt.Texts())
	}
	h.fillInput("Password", "rotated-secret")
	if err := h.tt.Click("Save Credentials"); err != nil {
		t.Fatalf("click Save Credentials: %v", err)
	}

	waitUntil(t, 2*time.Second, "account.reauth completed", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := gotReauth != nil
		mu.Unlock()
		return done && !h.vs.busy.Peek()
	})
	mu.Lock()
	r := gotReauth
	mu.Unlock()
	if r.AccountID != "acc-dav" || r.Vendor != "" || r.Password != "rotated-secret" {
		t.Fatalf("unexpected AccountReauthParams: %+v", r)
	}
	if h.tt.HasText("rotated-secret") {
		t.Fatalf("plaintext password leaked in UI texts: %v", h.tt.Texts())
	}

	h.assertCleanGraph()
}

func TestDialogs_InFlightRPCClosedAndReopenedDoesNotCloseNewDialog(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	davEntered := make(chan struct{}, 1)
	davRelease := make(chan struct{})
	mapEntered := make(chan struct{}, 1)
	mapRelease := make(chan struct{})
	pickEntered := make(chan struct{}, 1)
	pickRelease := make(chan string, 1)

	h := newViewTestHarness(t, TabAccounts, Options{
		PickDirectory: func(parent *mygo.Window, title string) (string, error) {
			select {
			case pickEntered <- struct{}{}:
			default:
			}
			return <-pickRelease, nil
		},
	}, func(req ipc.Request) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "onedrive", DisplayName: "OD", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodAccountAddWebDAV:
			select {
			case davEntered <- struct{}{}:
			default:
			}
			<-davRelease
			return ipc.AddWebDAVResult{Account: ipc.AccountInfo{
				ID: "acc-dav", Provider: "webdav", DisplayName: "Slow DAV", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}, nil
		case ipc.MethodMappingCreate:
			select {
			case mapEntered <- struct{}{}:
			default:
			}
			<-mapRelease
			return ipc.MappingInfo{
				ID: "map-slow", AccountID: "acc-1", LocalRoot: "/slow", RemoteRoot: "Slow", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now,
			}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	// 1. Account dialog: close and reopen while AddWebDAV is in flight.
	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("open Add Account: %v", err)
	}
	h.selectOption("Provider", "webdav")
	h.fillInput("Server URL", "https://dav.example.com")
	if err := h.tt.Click("Save Account"); err != nil {
		t.Fatalf("click Save Account: %v", err)
	}
	waitSignal(t, davEntered, "AddWebDAV entered")
	if err := h.tt.Click("Cancel"); err != nil {
		t.Fatalf("cancel first account dialog: %v", err)
	}
	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("reopen Add Account: %v", err)
	}
	h.fillInput("Display Name", "New Draft")
	close(davRelease)
	h.tt.Frame()
	waitUntil(t, 2*time.Second, "stale AddWebDAV info posted", func() bool {
		h.tt.Frame()
		return h.tt.HasText("WebDAV account saved.")
	})
	dnNode, ok := h.tt.AccessByRole(ui.RoleTextField, "Display Name")
	if !ok || dnNode.Value != "New Draft" {
		t.Fatalf("stale AddWebDAV affected reopened dialog: node=%+v ok=%v", dnNode, ok)
	}
	if err := h.tt.Click("Cancel"); err != nil {
		t.Fatalf("close reopened account dialog: %v", err)
	}

	// 2. Mapping dialog: close and reopen while PickDirectory and CreateMapping are in flight.
	if err := h.tt.Click("New Mapping"); err != nil {
		t.Fatalf("open New Mapping: %v", err)
	}
	if err := h.tt.Click("Browse…"); err != nil {
		t.Fatalf("click Browse…: %v", err)
	}
	waitSignal(t, pickEntered, "PickDirectory entered")
	h.fillInput("Local Directory", "/slow")
	if err := h.tt.Click("Create Mapping"); err != nil {
		t.Fatalf("click Create Mapping: %v", err)
	}
	waitSignal(t, mapEntered, "CreateMapping entered")
	if err := h.tt.Click("Cancel"); err != nil {
		t.Fatalf("cancel first mapping dialog: %v", err)
	}
	if err := h.tt.Click("New Mapping"); err != nil {
		t.Fatalf("reopen New Mapping: %v", err)
	}
	h.fillInput("Local Directory", "/keep-me")
	pickRelease <- "/stale-pick"
	close(mapRelease)
	waitUntil(t, 2*time.Second, "stale CreateMapping info posted", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Mapping created.")
	})
	localNode, ok := h.tt.AccessByRole(ui.RoleTextField, "Local Directory")
	if !ok || localNode.Value != "/keep-me" {
		t.Fatalf("stale mapping callbacks affected reopened dialog: node=%+v ok=%v", localNode, ok)
	}

	h.assertCleanGraph()
}

func TestRulesTab_ConnectLoadsGlobalIgnoreAndClearsDeletedMapping(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu             sync.Mutex
		allowDial      bool
		mappings       = []ipc.MappingInfo{{ID: "map-1", AccountID: "acc-1", LocalRoot: "/work", RemoteRoot: "Work", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now}}
		ignoreScopes   []string
		selectiveGets  []string
		srv            *mockIPCServer
		srvStarted     = make(chan struct{}, 1)
	)

	client := ipcclient.New(ipcclient.Options{
		Endpoint:      "pipe://test-rules-connect",
		NoAutostart:   true,
		ReconnectBase: 5 * time.Second,
		ReconnectMax:  5 * time.Second,
		Dial: func(ctx context.Context, endpoint string) (*ipc.Client, error) {
			mu.Lock()
			ok := allowDial
			mu.Unlock()
			if !ok {
				return nil, ipcclient.ErrDisconnected
			}
			clientConn, serverConn := net.Pipe()
			s := startMockIPCServer(serverConn, func(req ipc.Request) (any, *ipc.RPCError) {
				mu.Lock()
				defer mu.Unlock()
				switch req.Method {
				case ipc.MethodDaemonSubscribe:
					return ipc.SubscribeResult{Subscribed: true}, nil
				case ipc.MethodDaemonStatus:
					return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: len(mappings)}, nil
				case ipc.MethodAccountList:
					return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
						ID: "acc-1", Provider: "dropbox", DisplayName: "DB", Status: "active", CreatedAt: now, UpdatedAt: now,
					}}}, nil
				case ipc.MethodMappingList:
					return ipc.MappingListResult{Mappings: slices.Clone(mappings)}, nil
				case ipc.MethodConflictList:
					return ipc.ConflictListResult{}, nil
				case ipc.MethodActivityList:
					return ipc.ActivityListResult{}, nil
				case ipc.MethodRemoteListTree:
					return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
						{RelPath: "Work/Alpha", IsDir: true},
					}}, nil
				case ipc.MethodSelectiveSyncGet:
					var p ipc.SelectiveSyncGetParams
					_ = json.Unmarshal(req.Params, &p)
					selectiveGets = append(selectiveGets, p.MappingID)
					return ipc.SelectiveSyncGetResult{MappingID: p.MappingID}, nil
				case ipc.MethodIgnoreGet:
					var p ipc.IgnoreGetParams
					_ = json.Unmarshal(req.Params, &p)
					ignoreScopes = append(ignoreScopes, p.Scope)
					return ipc.IgnoreGetResult{Scope: p.Scope, Patterns: []string{"*.bak"}}, nil
				default:
					return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
				}
			})
			mu.Lock()
			srv = s
			mu.Unlock()
			select {
			case srvStarted <- struct{}{}:
			default:
			}
			return ipc.NewClient(clientConn), nil
		},
	})
	if err := client.Start(context.Background()); err != nil {
		t.Fatalf("client.Start: %v", err)
	}
	t.Cleanup(func() {
		mu.Lock()
		s := srv
		mu.Unlock()
		if s != nil {
			s.close()
		}
	})
	t.Cleanup(func() { _ = client.Close() })

	vs := newViewState(client, Options{Version: "0.1.0"})
	vs.activeTab.Set(TabRules)
	var uiCtx *ui.Context
	root := mainView(vs)
	tt := ui.NewTester(func() {
		uiCtx = ui.Current()
		root()
	}, 1080, 760)
	t.Cleanup(tt.Close)
	unsub := client.Subscribe(func(snap ipcclient.Snapshot) {
		uiCtx.Post(func() { vs.applySnapshot(snap) })
	})
	t.Cleanup(unsub)

	// Connect while already on TabRules with 1 mapping on server.
	mu.Lock()
	allowDial = true
	mu.Unlock()
	if err := tt.Click("Reconnect"); err != nil {
		t.Fatalf("click Reconnect: %v", err)
	}
	waitSignal(t, srvStarted, "rules mock server connected")
	waitUntil(t, 2*time.Second, "global ignore and selective sync both loaded", func() bool {
		tt.Frame()
		mu.Lock()
		defer mu.Unlock()
		return slices.Contains(ignoreScopes, "global") && slices.Contains(selectiveGets, "map-1") && tt.HasText("*.bak")
	})

	// Delete the last mapping and refresh snapshot; selectedMappingID and selective tree must clear.
	mu.Lock()
	mappings = nil
	mu.Unlock()
	if err := client.Refresh(context.Background()); err != nil {
		t.Fatalf("client.Refresh: %v", err)
	}
	waitUntil(t, 2*time.Second, "deleted last mapping cleared UI state", func() bool {
		tt.Frame()
		return tt.HasText("Create or select a mapping to edit selective sync rules.") && !tt.HasText("Alpha")
	})
	if u := tt.Untracked(); len(u) > 0 {
		t.Fatalf("untracked signal reads: %v", u)
	}
	if ow := tt.OwnedWrites(); len(ow) > 0 {
		t.Fatalf("owned writes detected: %v", ow)
	}
}

func TestRulesTab_LoadingAndRulesErrorGuardAndStaleSaveIgnored(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu             sync.Mutex
		failRulesGet   bool
		blockRulesGet  bool
		rulesGetIn     = make(chan struct{}, 4)
		rulesGetRel    = make(chan struct{})
		blockSelSave   bool
		selSaveIn      = make(chan struct{}, 4)
		selSaveRel     = make(chan struct{})
		rulesByMapping = map[string][]ipc.SelectiveRuleDTO{
			"map-1": {{RelPath: "Docs", Rule: "include"}},
			"map-2": {{RelPath: "Photos", Rule: "exclude"}},
		}
	)

	h := newViewTestHarness(t, TabRules, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			mu.Unlock()
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			mu.Unlock()
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: 2}, nil
		case ipc.MethodAccountList:
			mu.Unlock()
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "dropbox", DisplayName: "DB", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			mu.Unlock()
			return ipc.MappingListResult{Mappings: []ipc.MappingInfo{
				{ID: "map-1", AccountID: "acc-1", LocalRoot: "/one", RemoteRoot: "One", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now},
				{ID: "map-2", AccountID: "acc-1", LocalRoot: "/two", RemoteRoot: "Two", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now},
			}}, nil
		case ipc.MethodConflictList:
			mu.Unlock()
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			mu.Unlock()
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListTree:
			var p ipc.RemoteListTreeParams
			_ = json.Unmarshal(req.Params, &p)
			mu.Unlock()
			if p.Path == "One" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{{RelPath: "One/Docs", IsDir: true}}}, nil
			}
			return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{{RelPath: "Two/Photos", IsDir: true}}}, nil
		case ipc.MethodSelectiveSyncGet:
			var p ipc.SelectiveSyncGetParams
			_ = json.Unmarshal(req.Params, &p)
			shouldFail := failRulesGet
			shouldBlock := blockRulesGet
			rules := slices.Clone(rulesByMapping[p.MappingID])
			mu.Unlock()
			if shouldBlock {
				select {
				case rulesGetIn <- struct{}{}:
				default:
				}
				<-rulesGetRel
			}
			if shouldFail {
				return nil, &ipc.RPCError{Code: ipc.CodeInternalError, Message: "rules load failed"}
			}
			return ipc.SelectiveSyncGetResult{MappingID: p.MappingID, Rules: rules}, nil
		case ipc.MethodMappingUpdate:
			var p ipc.MappingUpdateParams
			_ = json.Unmarshal(req.Params, &p)
			shouldBlock := blockSelSave
			mu.Unlock()
			if shouldBlock {
				select {
				case selSaveIn <- struct{}{}:
				default:
				}
				<-selSaveRel
			}
			return ipc.MappingInfo{ID: p.MappingID, AccountID: "acc-1", Mode: "two_way", SelectiveDefault: "include", Status: "idle", CreatedAt: now, UpdatedAt: now}, nil
		case ipc.MethodIgnoreGet:
			var p ipc.IgnoreGetParams
			_ = json.Unmarshal(req.Params, &p)
			mu.Unlock()
			return ipc.IgnoreGetResult{Scope: p.Scope, Patterns: []string{"*.tmp"}}, nil
		default:
			mu.Unlock()
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	waitUntil(t, 2*time.Second, "initial map-1 selective rules loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Docs") && h.tt.HasText("*.tmp")
	})

	// 1. Toggle Docs dirty, then fail Reload Selective Sync: existing exclude state & dirty flag must stay, Save must be disabled.
	if !h.tt.Checked("Include Docs") {
		t.Fatalf("expected Docs initially checked; texts=%v", h.tt.Texts())
	}
	if err := h.tt.Click("Include Docs"); err != nil {
		t.Fatalf("toggle Include Docs: %v", err)
	}
	if h.tt.Checked("Include Docs") {
		t.Fatalf("expected Docs unchecked after toggle; texts=%v", h.tt.Texts())
	}
	mu.Lock()
	failRulesGet = true
	blockRulesGet = true
	mu.Unlock()
	if err := h.tt.Click("Reload Selective Sync"); err != nil {
		t.Fatalf("click Reload Selective Sync: %v", err)
	}
	waitSignal(t, rulesGetIn, "Reload Selective Sync entered")
	h.tt.Frame()
	saveBtn, ok := h.tt.AccessByRole(ui.RoleButton, "Save Selective Rules")
	if !ok || !saveBtn.Disabled {
		t.Fatalf("Save Selective Rules must be disabled while loading; ok=%v disabled=%v", ok, saveBtn.Disabled)
	}
	close(rulesGetRel)
	waitUntil(t, 2*time.Second, "rules load failed shown", func() bool {
		h.tt.Frame()
		return h.tt.HasText("rules load failed")
	})
	h.tt.Frame()
	saveBtn, ok = h.tt.AccessByRole(ui.RoleButton, "Save Selective Rules")
	if !ok || !saveBtn.Disabled {
		t.Fatalf("Save Selective Rules must stay disabled after rulesErr; ok=%v disabled=%v", ok, saveBtn.Disabled)
	}
	if !h.tt.HasText("Unsaved changes") {
		t.Fatalf("expected dirty indicator preserved after rulesErr; texts=%v", h.tt.Texts())
	}
	if h.tt.Checked("Include Docs") {
		t.Fatalf("expected Docs exclude preserved after rulesErr; texts=%v", h.tt.Texts())
	}

	// 2. Recover rules load, start a slow Save on map-1, switch to map-2, release stale save -> map-2 must load Photos (excluded), untouched by map-1 save.
	mu.Lock()
	failRulesGet = false
	blockRulesGet = false
	blockSelSave = true
	mu.Unlock()
	if err := h.tt.Click("Reload Selective Sync"); err != nil {
		t.Fatalf("reload selective sync recovery: %v", err)
	}
	waitUntil(t, 2*time.Second, "Save Selective Rules re-enabled", func() bool {
		h.tt.Frame()
		b, ok := h.tt.AccessByRole(ui.RoleButton, "Save Selective Rules")
		return ok && !b.Disabled
	})
	if err := h.tt.Click("Save Selective Rules"); err != nil {
		t.Fatalf("start slow Save Selective Rules: %v", err)
	}
	waitSignal(t, selSaveIn, "SelectiveSyncSet blocked")
	h.selectOption("Mapping", "DB (/two → Two)")
	close(selSaveRel)
	waitUntil(t, 2*time.Second, "map-2 Photos excluded loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Photos") && !h.tt.Checked("Include Photos") && h.tt.HasText("exclude") && !h.tt.HasText("Docs")
	})

	h.assertCleanGraph()
}

func TestRulesTab_SwitchMappingTreeErrorAndDeleteDuringInitialLoad(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	// Part 1: switching from map-1 (loaded with Docs) to map-2 where ListRemoteTree errors
	// while GetSelectiveSync succeeds must NOT keep map-1's Docs rendered or savable under map-2.
	var (
		mu       sync.Mutex
		savedUpd *ipc.MappingUpdateParams
	)
	h := newViewTestHarness(t, TabRules, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: 2}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "dropbox", DisplayName: "DB", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: []ipc.MappingInfo{
				{ID: "map-1", AccountID: "acc-1", LocalRoot: "/one", RemoteRoot: "One", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now},
				{ID: "map-2", AccountID: "acc-1", LocalRoot: "/two", RemoteRoot: "Two", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now},
			}}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListTree:
			var p ipc.RemoteListTreeParams
			_ = json.Unmarshal(req.Params, &p)
			if p.Path == "One" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{{RelPath: "One/Docs", IsDir: true}}}, nil
			}
			return nil, &ipc.RPCError{Code: ipc.CodeInternalError, Message: "remote tree failed for map-2"}
		case ipc.MethodSelectiveSyncGet:
			var p ipc.SelectiveSyncGetParams
			_ = json.Unmarshal(req.Params, &p)
			if p.MappingID == "map-1" {
				return ipc.SelectiveSyncGetResult{MappingID: "map-1", Rules: []ipc.SelectiveRuleDTO{{RelPath: "Docs", Rule: "include"}}}, nil
			}
			return ipc.SelectiveSyncGetResult{MappingID: "map-2", Rules: []ipc.SelectiveRuleDTO{{RelPath: "OnlyMap2", Rule: "exclude"}}}, nil
		case ipc.MethodMappingUpdate:
			var p ipc.MappingUpdateParams
			_ = json.Unmarshal(req.Params, &p)
			cp := p
			savedUpd = &cp
			return ipc.MappingInfo{ID: p.MappingID, AccountID: "acc-1", Mode: "two_way", SelectiveDefault: "include", Status: "idle", CreatedAt: now, UpdatedAt: now}, nil
		case ipc.MethodIgnoreGet:
			var p ipc.IgnoreGetParams
			_ = json.Unmarshal(req.Params, &p)
			return ipc.IgnoreGetResult{Scope: p.Scope, Patterns: []string{"*.tmp"}}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	waitUntil(t, 2*time.Second, "map-1 Docs loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Docs")
	})

	h.selectOption("Mapping", "DB (/two → Two)")
	waitUntil(t, 2*time.Second, "map-2 tree error shown", func() bool {
		h.tt.Frame()
		return h.tt.HasText("remote tree failed for map-2")
	})
	h.tt.Frame()
	if h.tt.HasText("Docs") {
		t.Fatalf("stale map-1 Docs leaked under map-2 after ListRemoteTree error; texts=%v", h.tt.Texts())
	}
	if err := h.tt.Click("Save Selective Rules"); err != nil {
		t.Fatalf("click Save Selective Rules on map-2: %v", err)
	}
	waitUntil(t, 2*time.Second, "map-2 mapping.update completed", func() bool {
		h.tt.Frame()
		mu.Lock()
		defer mu.Unlock()
		return savedUpd != nil
	})
	mu.Lock()
	got := savedUpd
	mu.Unlock()
	if got.MappingID != "map-2" || got.SelectiveRules == nil || len(*got.SelectiveRules) != 1 || (*got.SelectiveRules)[0].RelPath != "OnlyMap2" {
		t.Fatalf("unexpected MappingUpdateParams for map-2: %+v", got)
	}
	h.assertCleanGraph()

	// Part 2: deleting the last mapping while initial loadSelective is still in flight
	// must clear selectiveLoading so the UI is not stuck on "Loading remote folder tree…".
	var (
		mu2         sync.Mutex
		mappings2   = []ipc.MappingInfo{{ID: "map-only", AccountID: "acc-1", LocalRoot: "/only", RemoteRoot: "Only", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now}}
		treeEntered = make(chan struct{}, 1)
		treeRelease = make(chan struct{})
	)
	clientConn, serverConn := net.Pipe()
	srv2 := startMockIPCServer(serverConn, func(req ipc.Request) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			mu2.Lock()
			cnt := len(mappings2)
			mu2.Unlock()
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: cnt}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "dropbox", DisplayName: "DB", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			mu2.Lock()
			ms := slices.Clone(mappings2)
			mu2.Unlock()
			return ipc.MappingListResult{Mappings: ms}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListTree:
			select {
			case treeEntered <- struct{}{}:
			default:
			}
			<-treeRelease
			return ipc.RemoteListTreeResult{}, nil
		case ipc.MethodSelectiveSyncGet:
			return ipc.SelectiveSyncGetResult{MappingID: "map-only"}, nil
		case ipc.MethodIgnoreGet:
			return ipc.IgnoreGetResult{Scope: "global"}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})
	client2 := ipcclient.New(ipcclient.Options{
		Endpoint:    "pipe://test-rules-del-inflight",
		NoAutostart: true,
		Dial: func(ctx context.Context, endpoint string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	if err := client2.Start(context.Background()); err != nil {
		srv2.close()
		t.Fatalf("client2.Start: %v", err)
	}
	t.Cleanup(func() {
		select {
		case <-treeRelease:
		default:
			close(treeRelease)
		}
		srv2.close()
	})
	t.Cleanup(func() { _ = client2.Close() })

	vs2 := newViewState(client2, Options{Client: client2, Version: "0.1.0"})
	vs2.activeTab.Set(TabRules)
	var uiCtx2 *ui.Context
	root2 := mainView(vs2)
	tt2 := ui.NewTester(func() {
		uiCtx2 = ui.Current()
		root2()
	}, 1080, 760)
	t.Cleanup(tt2.Close)
	unsub2 := client2.Subscribe(func(snap ipcclient.Snapshot) {
		uiCtx2.Post(func() { vs2.applySnapshot(snap) })
	})
	t.Cleanup(unsub2)

	waitSignal(t, treeEntered, "initial loadSelective blocked in remote.list_tree")
	tt2.Frame()
	if !tt2.HasText("Loading remote folder tree…") {
		t.Fatalf("expected loading indicator while initial loadSelective is in flight; texts=%v", tt2.Texts())
	}

	// Simulate deleting the last mapping directly via snapshot update while loadSelective is blocked.
	snapEmpty := client2.Snapshot()
	snapEmpty.Mappings = nil
	snapEmpty.Status.Mappings = nil
	snapEmpty.Status.MappingCount = 0
	uiCtx2.Post(func() {
		vs2.applySnapshot(snapEmpty)
	})
	waitUntil(t, 2*time.Second, "selectiveLoading cleared after deleting last mapping", func() bool {
		tt2.Frame()
		return !tt2.HasText("Loading remote folder tree…") && tt2.HasText("Create or select a mapping to edit selective sync rules.")
	})
	close(treeRelease)
	tt2.Frame()
	if tt2.HasText("Loading remote folder tree…") {
		t.Fatalf("loading indicator returned after stale response; texts=%v", tt2.Texts())
	}
	if u := tt2.Untracked(); len(u) > 0 {
		t.Fatalf("untracked signal reads: %v", u)
	}
	if ow := tt2.OwnedWrites(); len(ow) > 0 {
		t.Fatalf("owned writes detected: %v", ow)
	}
}

func TestDialogs_ClosedDialogSurfacesAsyncRPCErrors(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu             sync.Mutex
		failStartOAuth bool
	)
	startEntered := make(chan struct{}, 1)
	startRelease := make(chan struct{})
	compEntered := make(chan struct{}, 1)
	compRelease := make(chan struct{})
	davEntered := make(chan struct{}, 1)
	davRelease := make(chan struct{})
	mapEntered := make(chan struct{}, 1)
	mapRelease := make(chan struct{})

	h := newViewTestHarness(t, TabAccounts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "onedrive", DisplayName: "OD", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodAccountStartOAuth:
			mu.Lock()
			shouldFail := failStartOAuth
			mu.Unlock()
			if shouldFail {
				select {
				case startEntered <- struct{}{}:
				default:
				}
				<-startRelease
				return nil, &ipc.RPCError{Code: ipc.CodeInternalError, Message: "start oauth failed"}
			}
			return ipc.StartOAuthResult{
				SessionID: "sess-err",
				AccountID: "acc-new",
				Mode:      "manual",
				AuthURL:   "https://accounts.example.com/auth",
			}, nil
		case ipc.MethodAccountCompleteOAuth:
			select {
			case compEntered <- struct{}{}:
			default:
			}
			<-compRelease
			return nil, &ipc.RPCError{Code: ipc.CodeInternalError, Message: "complete oauth failed"}
		case ipc.MethodAccountAddWebDAV:
			select {
			case davEntered <- struct{}{}:
			default:
			}
			<-davRelease
			return nil, &ipc.RPCError{Code: ipc.CodeInternalError, Message: "webdav save failed"}
		case ipc.MethodMappingCreate:
			select {
			case mapEntered <- struct{}{}:
			default:
			}
			<-mapRelease
			return nil, &ipc.RPCError{Code: ipc.CodeInternalError, Message: "mapping create failed"}
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	// 1. StartOAuth error after closing dialog.
	mu.Lock()
	failStartOAuth = true
	mu.Unlock()
	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("open Add Account for StartOAuth: %v", err)
	}
	if err := h.tt.Click("Start Authorization"); err != nil {
		t.Fatalf("click Start Authorization: %v", err)
	}
	waitSignal(t, startEntered, "StartOAuth entered")
	if err := h.tt.Click("Cancel"); err != nil {
		t.Fatalf("cancel StartOAuth dialog: %v", err)
	}
	close(startRelease)
	waitUntil(t, 2*time.Second, "StartOAuth error surfaced in banner", func() bool {
		h.tt.Frame()
		return strings.Contains(h.vs.bannerErr.Peek(), "start oauth failed") && h.tt.HasText("start oauth failed")
	})

	// 2. CompleteOAuth error after closing dialog.
	mu.Lock()
	failStartOAuth = false
	mu.Unlock()
	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("open Add Account for CompleteOAuth: %v", err)
	}
	if err := h.tt.Click("Start Authorization"); err != nil {
		t.Fatalf("click Start Authorization: %v", err)
	}
	waitUntil(t, 2*time.Second, "oauth session ready", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Open in Browser")
	})
	h.fillInput("Callback URL or Code", "code-123")
	if err := h.tt.Click("Complete Authorization"); err != nil {
		t.Fatalf("click Complete Authorization: %v", err)
	}
	waitSignal(t, compEntered, "CompleteOAuth entered")
	if err := h.tt.Click("Cancel"); err != nil {
		t.Fatalf("cancel CompleteOAuth dialog: %v", err)
	}
	close(compRelease)
	waitUntil(t, 2*time.Second, "CompleteOAuth error surfaced in banner", func() bool {
		h.tt.Frame()
		return strings.Contains(h.vs.bannerErr.Peek(), "complete oauth failed") && h.tt.HasText("complete oauth failed")
	})

	// 3. AddWebDAV error after closing dialog.
	if err := h.tt.Click("Add Account"); err != nil {
		t.Fatalf("open Add Account for WebDAV: %v", err)
	}
	h.selectOption("Provider", "webdav")
	h.fillInput("Server URL", "https://dav.example.com")
	if err := h.tt.Click("Save Account"); err != nil {
		t.Fatalf("click Save Account: %v", err)
	}
	waitSignal(t, davEntered, "AddWebDAV entered")
	if err := h.tt.Click("Cancel"); err != nil {
		t.Fatalf("cancel WebDAV dialog: %v", err)
	}
	close(davRelease)
	waitUntil(t, 2*time.Second, "AddWebDAV error surfaced in banner", func() bool {
		h.tt.Frame()
		return strings.Contains(h.vs.bannerErr.Peek(), "webdav save failed") && h.tt.HasText("webdav save failed")
	})

	// 4. CreateMapping error after closing dialog.
	if err := h.tt.Click("New Mapping"); err != nil {
		t.Fatalf("open New Mapping: %v", err)
	}
	h.fillInput("Local Directory", "/err-map")
	if err := h.tt.Click("Create Mapping"); err != nil {
		t.Fatalf("click Create Mapping: %v", err)
	}
	waitSignal(t, mapEntered, "CreateMapping entered")
	if err := h.tt.Click("Cancel"); err != nil {
		t.Fatalf("cancel mapping dialog: %v", err)
	}
	close(mapRelease)
	waitUntil(t, 2*time.Second, "CreateMapping error surfaced in banner", func() bool {
		h.tt.Frame()
		return strings.Contains(h.vs.bannerErr.Peek(), "mapping create failed") && h.tt.HasText("mapping create failed")
	})

	h.assertCleanGraph()
}

func TestRulesTab_ReconnectOnSelectedMappingKeepsGlobalEditsAfterSwitch(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu             sync.Mutex
		allowDial      = true
		mappings       = []ipc.MappingInfo{{ID: "map-1", AccountID: "acc-1", LocalRoot: "/one", RemoteRoot: "One", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now}}
		ignoreByScope  = map[string][]string{"global": {"*.tmp"}, "map-1": {"build/"}}
		globalGets     int
		mappingGets    int
		srv            *mockIPCServer
		srvStarted     = make(chan struct{}, 2)
	)

	client := ipcclient.New(ipcclient.Options{
		Endpoint:      "pipe://test-rules-reconnect-global",
		NoAutostart:   true,
		ReconnectBase: 5 * time.Second,
		ReconnectMax:  5 * time.Second,
		Dial: func(ctx context.Context, endpoint string) (*ipc.Client, error) {
			mu.Lock()
			ok := allowDial
			mu.Unlock()
			if !ok {
				return nil, ipcclient.ErrDisconnected
			}
			clientConn, serverConn := net.Pipe()
			s := startMockIPCServer(serverConn, func(req ipc.Request) (any, *ipc.RPCError) {
				mu.Lock()
				defer mu.Unlock()
				switch req.Method {
				case ipc.MethodDaemonSubscribe:
					return ipc.SubscribeResult{Subscribed: true}, nil
				case ipc.MethodDaemonStatus:
					return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: len(mappings)}, nil
				case ipc.MethodAccountList:
					return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
						ID: "acc-1", Provider: "dropbox", DisplayName: "DB", Status: "active", CreatedAt: now, UpdatedAt: now,
					}}}, nil
				case ipc.MethodMappingList:
					return ipc.MappingListResult{Mappings: slices.Clone(mappings)}, nil
				case ipc.MethodConflictList:
					return ipc.ConflictListResult{}, nil
				case ipc.MethodActivityList:
					return ipc.ActivityListResult{}, nil
				case ipc.MethodRemoteListTree:
					return ipc.RemoteListTreeResult{}, nil
				case ipc.MethodSelectiveSyncGet:
					var p ipc.SelectiveSyncGetParams
					_ = json.Unmarshal(req.Params, &p)
					return ipc.SelectiveSyncGetResult{MappingID: p.MappingID}, nil
				case ipc.MethodIgnoreGet:
					var p ipc.IgnoreGetParams
					_ = json.Unmarshal(req.Params, &p)
					if p.Scope == "global" {
						globalGets++
					} else {
						mappingGets++
					}
					return ipc.IgnoreGetResult{Scope: p.Scope, Patterns: slices.Clone(ignoreByScope[p.Scope])}, nil
				default:
					return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
				}
			})
			mu.Lock()
			srv = s
			mu.Unlock()
			select {
			case srvStarted <- struct{}{}:
			default:
			}
			return ipc.NewClient(clientConn), nil
		},
	})
	if err := client.Start(context.Background()); err != nil {
		t.Fatalf("client.Start: %v", err)
	}
	t.Cleanup(func() {
		mu.Lock()
		s := srv
		mu.Unlock()
		if s != nil {
			s.close()
		}
	})
	t.Cleanup(func() { _ = client.Close() })

	vs := newViewState(client, Options{Client: client, Version: "0.1.0"})
	vs.activeTab.Set(TabRules)
	var uiCtx *ui.Context
	root := mainView(vs)
	tt := ui.NewTester(func() {
		uiCtx = ui.Current()
		root()
	}, 1080, 760)
	t.Cleanup(tt.Close)
	unsub := client.Subscribe(func(snap ipcclient.Snapshot) {
		uiCtx.Post(func() { vs.applySnapshot(snap) })
	})
	t.Cleanup(unsub)

	waitSignal(t, srvStarted, "initial rules mock server connected")
	waitUntil(t, 2*time.Second, "initial global ignore loaded", func() bool {
		tt.Frame()
		node, ok := tt.AccessByRole(ui.RoleTextField, "Ignore Patterns")
		return ok && node.Value == "*.tmp"
	})

	// Switch to Selected Mapping.
	if err := tt.Click("Selected Mapping"); err != nil {
		t.Fatalf("switch to Selected Mapping: %v", err)
	}
	waitUntil(t, 2*time.Second, "mapping ignore loaded", func() bool {
		tt.Frame()
		node, ok := tt.AccessByRole(ui.RoleTextField, "Ignore Patterns")
		return ok && node.Value == "build/"
	})

	// Disconnect while on Selected Mapping.
	mu.Lock()
	allowDial = false
	firstSrv := srv
	srv = nil
	prevMappingGets := mappingGets
	mu.Unlock()
	firstSrv.close()
	waitUntil(t, 2*time.Second, "client disconnected", func() bool {
		tt.Frame()
		return !client.Connected() && !vs.snapshot.Peek().Connected
	})

	// Reconnect while still on Selected Mapping.
	mu.Lock()
	allowDial = true
	mu.Unlock()
	if err := tt.Click("Reconnect"); err != nil {
		t.Fatalf("click Reconnect: %v", err)
	}
	waitSignal(t, srvStarted, "reconnected rules mock server")
	waitUntil(t, 2*time.Second, "reconnected and mapping ignore reloaded", func() bool {
		tt.Frame()
		mu.Lock()
		mg := mappingGets
		mu.Unlock()
		return vs.snapshot.Peek().Connected && mg > prevMappingGets
	})

	// Switch back to Global and wait for global ignore to load.
	mu.Lock()
	prevGlobalGets := globalGets
	mu.Unlock()
	if err := tt.Click("Global"); err != nil {
		t.Fatalf("switch back to Global: %v", err)
	}
	waitUntil(t, 2*time.Second, "global ignore reloaded on switch", func() bool {
		tt.Frame()
		mu.Lock()
		gg := globalGets
		mu.Unlock()
		node, ok := tt.AccessByRole(ui.RoleTextField, "Ignore Patterns")
		return gg == prevGlobalGets+1 && ok && node.Value == "*.tmp"
	})

	// Edit Global ignore rules without saving.
	node, ok := tt.AccessByRole(ui.RoleTextField, "Ignore Patterns")
	if !ok {
		t.Fatalf("Ignore Patterns field not found")
	}
	b := node.Bounds
	tt.ClickAt(ui.Point{X: b.X + b.W/2, Y: b.Y + b.H/2})
	tt.Key(ui.Cmd, ui.KeyA)
	tt.Key(0, ui.KeyBackspace)
	tt.Type("*.unsaved\nkeep-me/")
	tt.Frame()
	if !tt.HasText("Unsaved changes") {
		t.Fatalf("expected Unsaved changes badge after editing global ignore; texts=%v", tt.Texts())
	}

	// Trigger a snapshot change (new mapping added) that re-runs ui.WatchFunc.
	mu.Lock()
	mappings = append(mappings, ipc.MappingInfo{
		ID: "map-2", AccountID: "acc-1", LocalRoot: "/two", RemoteRoot: "Two", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now,
	})
	mu.Unlock()
	if err := client.Refresh(context.Background()); err != nil {
		t.Fatalf("client.Refresh: %v", err)
	}
	waitUntil(t, 2*time.Second, "snapshot updated with second mapping", func() bool {
		tt.Frame()
		return len(vs.snapshot.Peek().Mappings) == 2
	})
	tt.Frame()

	mu.Lock()
	finalGlobalGets := globalGets
	mu.Unlock()
	if finalGlobalGets != prevGlobalGets+1 {
		t.Fatalf("global ignore unexpectedly reloaded after snapshot change: got %d calls, want %d", finalGlobalGets, prevGlobalGets+1)
	}
	node, ok = tt.AccessByRole(ui.RoleTextField, "Ignore Patterns")
	if !ok || node.Value != "*.unsaved\nkeep-me/" {
		t.Fatalf("unsaved global ignore edits were wiped: value=%q ok=%v", node.Value, ok)
	}
	if !tt.HasText("Unsaved changes") {
		t.Fatalf("expected Unsaved changes badge preserved; texts=%v", tt.Texts())
	}
	if u := tt.Untracked(); len(u) > 0 {
		t.Fatalf("untracked signal reads: %v", u)
	}
	if ow := tt.OwnedWrites(); len(ow) > 0 {
		t.Fatalf("owned writes detected: %v", ow)
	}
}

func TestAccountsTab_OAuthLoopbackAutoPollAndCancel(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	t.Run("auto-closes dialog on new authorized loopback account", func(t *testing.T) {
		var (
			mu       sync.Mutex
			accounts []ipc.AccountInfo
		)

		h := newViewTestHarness(t, TabAccounts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
			mu.Lock()
			defer mu.Unlock()
			switch req.Method {
			case ipc.MethodDaemonSubscribe:
				return ipc.SubscribeResult{Subscribed: true}, nil
			case ipc.MethodDaemonStatus:
				return ipc.DaemonStatusResult{State: "idle", AccountCount: len(accounts)}, nil
			case ipc.MethodAccountList:
				return ipc.AccountListResult{Accounts: slices.Clone(accounts)}, nil
			case ipc.MethodMappingList:
				return ipc.MappingListResult{}, nil
			case ipc.MethodConflictList:
				return ipc.ConflictListResult{}, nil
			case ipc.MethodActivityList:
				return ipc.ActivityListResult{}, nil
			case ipc.MethodAccountStartOAuth:
				go func() {
					time.Sleep(150 * time.Millisecond)
					mu.Lock()
					accounts = []ipc.AccountInfo{{
						ID:          "acc-loop-1",
						Provider:    "onedrive",
						DisplayName: "Loopback User",
						Status:      "active",
						CreatedAt:   now,
						UpdatedAt:   now,
					}}
					mu.Unlock()
				}()
				return ipc.StartOAuthResult{
					SessionID:   "sess-loop-1",
					AccountID:   "acc-loop-1",
					Mode:        "loopback",
					AuthURL:     "https://login.example.com/auth",
					RedirectURL: "http://127.0.0.1:53682/",
				}, nil
			default:
				return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
			}
		})

		if err := h.tt.Click("Add Account"); err != nil {
			t.Fatalf("click Add Account: %v", err)
		}
		if err := h.tt.Click("Start Authorization"); err != nil {
			t.Fatalf("click Start Authorization: %v", err)
		}

		waitUntil(t, 4*time.Second, "loopback poller auto-closes dialog", func() bool {
			h.tt.Frame()
			return !h.tt.HasText("Complete Authorization") && h.tt.HasText("Account authorized.")
		})
		if got := h.client.Snapshot().Accounts; len(got) != 1 || got[0].ID != "acc-loop-1" {
			t.Fatalf("expected polled account acc-loop-1, got %+v", got)
		}
		h.assertCleanGraph()
	})

	t.Run("auto-closes reauth dialog when UpdatedAt advances", func(t *testing.T) {
		var (
			mu       sync.Mutex
			accounts = []ipc.AccountInfo{{
				ID:          "acc-reauth-1",
				Provider:    "dropbox",
				DisplayName: "Existing Dropbox",
				Status:      "auth_required",
				CreatedAt:   now,
				UpdatedAt:   now,
			}}
		)

		h := newViewTestHarness(t, TabAccounts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
			mu.Lock()
			defer mu.Unlock()
			switch req.Method {
			case ipc.MethodDaemonSubscribe:
				return ipc.SubscribeResult{Subscribed: true}, nil
			case ipc.MethodDaemonStatus:
				return ipc.DaemonStatusResult{State: "degraded", AccountCount: len(accounts)}, nil
			case ipc.MethodAccountList:
				return ipc.AccountListResult{Accounts: slices.Clone(accounts)}, nil
			case ipc.MethodMappingList:
				return ipc.MappingListResult{}, nil
			case ipc.MethodConflictList:
				return ipc.ConflictListResult{}, nil
			case ipc.MethodActivityList:
				return ipc.ActivityListResult{}, nil
			case ipc.MethodAccountReauth:
				go func() {
					time.Sleep(150 * time.Millisecond)
					mu.Lock()
					accounts[0].Status = "active"
					accounts[0].UpdatedAt = now.Add(2 * time.Second)
					mu.Unlock()
				}()
				return ipc.AccountReauthResult{
					Account: accounts[0],
					OAuth: &ipc.StartOAuthResult{
						SessionID:   "sess-reauth-loop",
						AccountID:   "acc-reauth-1",
						Mode:        "loopback",
						AuthURL:     "https://dropbox.example.com/auth",
						RedirectURL: "http://127.0.0.1:53682/",
					},
				}, nil
			default:
				return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
			}
		})

		if err := h.tt.Click("Reauth"); err != nil {
			t.Fatalf("click Reauth: %v", err)
		}
		if err := h.tt.Click("Start Authorization"); err != nil {
			t.Fatalf("click Start Authorization: %v", err)
		}

		waitUntil(t, 4*time.Second, "reauth loopback poller auto-closes dialog", func() bool {
			h.tt.Frame()
			return !h.tt.HasText("Complete Authorization") && h.tt.HasText("Account authorized.")
		})
		if got := h.client.Snapshot().Accounts[0]; got.Status != "active" {
			t.Fatalf("expected reauthed status active, got %+v", got)
		}
		h.assertCleanGraph()
	})

	t.Run("stops polling when dialog canceled", func(t *testing.T) {
		var listCalls atomic.Int32
		h := newViewTestHarness(t, TabAccounts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
			switch req.Method {
			case ipc.MethodDaemonSubscribe:
				return ipc.SubscribeResult{Subscribed: true}, nil
			case ipc.MethodDaemonStatus:
				return ipc.DaemonStatusResult{State: "idle"}, nil
			case ipc.MethodAccountList:
				listCalls.Add(1)
				return ipc.AccountListResult{}, nil
			case ipc.MethodMappingList:
				return ipc.MappingListResult{}, nil
			case ipc.MethodConflictList:
				return ipc.ConflictListResult{}, nil
			case ipc.MethodActivityList:
				return ipc.ActivityListResult{}, nil
			case ipc.MethodAccountStartOAuth:
				return ipc.StartOAuthResult{
					SessionID:   "sess-cancel",
					AccountID:   "acc-cancel",
					Mode:        "loopback",
					AuthURL:     "https://login.example.com/auth",
					RedirectURL: "http://127.0.0.1:53682/",
				}, nil
			default:
				return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
			}
		})

		if err := h.tt.Click("Add Account"); err != nil {
			t.Fatalf("click Add Account: %v", err)
		}
		if err := h.tt.Click("Start Authorization"); err != nil {
			t.Fatalf("click Start Authorization: %v", err)
		}
		waitUntil(t, 2*time.Second, "loopback session open", func() bool {
			h.tt.Frame()
			return h.tt.HasText("Open in Browser")
		})
		if err := h.tt.Click("Cancel"); err != nil {
			t.Fatalf("click Cancel: %v", err)
		}
		waitUntil(t, 2*time.Second, "dialog closed", func() bool {
			h.tt.Frame()
			return !h.tt.HasText("Open in Browser")
		})

		time.Sleep(50 * time.Millisecond)
		baseline := listCalls.Load()
		time.Sleep(700 * time.Millisecond)
		if got := listCalls.Load(); got != baseline {
			t.Fatalf("expected OAuth loopback poller stopped after Cancel: baseline=%d, later=%d", baseline, got)
		}
		h.assertCleanGraph()
	})
}

func TestApplySpaceSelectionDefaults(t *testing.T) {
	// Selecting shared_with_me from default applies download + exclude.
	got := applySpaceSelectionDefaults(spaceSelectionInput{
		PrevDriveType:    "",
		NextDriveType:    "shared_with_me",
		Mode:             "two_way",
		SelectiveDefault: "include",
	})
	if got.Mode != "download" || got.SelectiveDefault != "exclude" {
		t.Fatalf("select shared_with_me = %+v, want download + exclude", got)
	}

	// Switching away without user overrides restores two_way + include.
	got = applySpaceSelectionDefaults(spaceSelectionInput{
		PrevDriveType:    "shared_with_me",
		NextDriveType:    "team_drive",
		Mode:             "download",
		SelectiveDefault: "exclude",
	})
	if got.Mode != "two_way" || got.SelectiveDefault != "include" {
		t.Fatalf("switch away without override = %+v, want two_way + include", got)
	}

	// Manual Mode override stays intact on shared_with_me and when switching away, while untouched SelectiveDefault restores.
	got = applySpaceSelectionDefaults(spaceSelectionInput{
		PrevDriveType:       "shared_with_me",
		NextDriveType:       "team_drive",
		Mode:                "two_way",
		SelectiveDefault:    "exclude",
		ModeOverridden:      true,
		SelectiveOverridden: false,
	})
	if got.Mode != "two_way" || got.SelectiveDefault != "include" {
		t.Fatalf("mode overridden switch away = %+v, want two_way + include", got)
	}

	// Manual SelectiveDefault override on shared_with_me stays intact when switching spaces.
	got = applySpaceSelectionDefaults(spaceSelectionInput{
		PrevDriveType:       "",
		NextDriveType:       "shared_with_me",
		Mode:                "backup",
		SelectiveDefault:    "include",
		ModeOverridden:      true,
		SelectiveOverridden: true,
	})
	if got.Mode != "backup" || got.SelectiveDefault != "include" {
		t.Fatalf("both overridden entering shared_with_me = %+v, want backup + include", got)
	}

	// Manual download override on shared_with_me stays download when switching away.
	got = applySpaceSelectionDefaults(spaceSelectionInput{
		PrevDriveType:       "shared_with_me",
		NextDriveType:       "documentLibrary",
		Mode:                "download",
		SelectiveDefault:    "exclude",
		ModeOverridden:      true,
		SelectiveOverridden: true,
	})
	if got.Mode != "download" || got.SelectiveDefault != "exclude" {
		t.Fatalf("manual download+exclude preserved = %+v, want download + exclude", got)
	}
}

func TestResolveUseFolderTarget(t *testing.T) {
	sharedSpace := remoteSpaceRef{DriveType: "shared_with_me"}

	// Staying at shared_with_me root keeps shared_with_me.
	got := resolveUseFolderTarget(sharedSpace, "", pinnedSharedFolder{})
	if got.Space != sharedSpace || got.RemoteRoot != "" {
		t.Fatalf("shared_with_me root = %+v, want shared_with_me with empty RemoteRoot", got)
	}

	// Google Drive pinnable shared folder (DriveType: "shared_folder", RootID: "g-fld-1").
	gPinned := pinnedSharedFolder{
		TopRelPath: "TeamDocs",
		DriveID:    "",
		DriveType:  "shared_folder",
		RootID:     "g-fld-1",
	}
	got = resolveUseFolderTarget(sharedSpace, "TeamDocs", gPinned)
	if got.Space != (remoteSpaceRef{DriveType: "shared_folder", RootID: "g-fld-1"}) || got.RemoteRoot != "" {
		t.Fatalf("gdrive pinned top = %+v", got)
	}
	got = resolveUseFolderTarget(sharedSpace, "TeamDocs/2026/Q1", gPinned)
	if got.Space != (remoteSpaceRef{DriveType: "shared_folder", RootID: "g-fld-1"}) || got.RemoteRoot != "2026/Q1" {
		t.Fatalf("gdrive pinned sub = %+v", got)
	}

	// OneDrive sharer folder (DriveID + native DriveType + RootID).
	odPinned := pinnedSharedFolder{
		TopRelPath: "Budget",
		DriveID:    "sharer-drv-1",
		DriveType:  "business",
		RootID:     "od-item-99",
	}
	got = resolveUseFolderTarget(sharedSpace, "Budget/FY26", odPinned)
	if got.Space != (remoteSpaceRef{DriveID: "sharer-drv-1", DriveType: "business", RootID: "od-item-99"}) || got.RemoteRoot != "FY26" {
		t.Fatalf("onedrive pinned sub = %+v", got)
	}

	// Dropbox shared folder (DriveID + dropbox_namespace).
	dbPinned := pinnedSharedFolder{
		TopRelPath: "Design",
		DriveID:    "ns-777",
		DriveType:  "dropbox_namespace",
		RootID:     "",
	}
	got = resolveUseFolderTarget(sharedSpace, "Design", dbPinned)
	if got.Space != (remoteSpaceRef{DriveID: "ns-777", DriveType: "dropbox_namespace"}) || got.RemoteRoot != "" {
		t.Fatalf("dropbox pinned top = %+v", got)
	}

	// Non-shared_with_me space keeps original space fields and sets RemoteRoot.
	tdSpace := remoteSpaceRef{DriveID: "td-1", DriveType: "team_drive"}
	got = resolveUseFolderTarget(tdSpace, "Eng/Specs", pinnedSharedFolder{})
	if got.Space != tdSpace || got.RemoteRoot != "Eng/Specs" {
		t.Fatalf("team_drive = %+v", got)
	}
}

func TestBuildInitialSelectiveRules(t *testing.T) {
	rules := buildInitialSelectiveRules([]string{
		"TeamDocs/Q1.pdf",
		"budget.xlsx",
		"TeamDocs/Q1.pdf",
		"/TeamDocs/Archive/",
	}, "")
	want := []ipc.SelectiveRuleDTO{
		{RelPath: "TeamDocs/Archive", Rule: "include"},
		{RelPath: "TeamDocs/Q1.pdf", Rule: "include"},
		{RelPath: "budget.xlsx", Rule: "include"},
	}
	if !slices.Equal(rules, want) {
		t.Fatalf("buildInitialSelectiveRules root = %+v, want %+v", rules, want)
	}

	scoped := buildInitialSelectiveRules([]string{
		"Work/TeamDocs/Q1.pdf",
		"Work/Notes.txt",
		"Outside/Skip.txt",
	}, "Work")
	wantScoped := []ipc.SelectiveRuleDTO{
		{RelPath: "Notes.txt", Rule: "include"},
		{RelPath: "TeamDocs/Q1.pdf", Rule: "include"},
	}
	if !slices.Equal(scoped, wantScoped) {
		t.Fatalf("buildInitialSelectiveRules scoped = %+v, want %+v", scoped, wantScoped)
	}
}

func TestRulesHelpers_MergeLazyTreeAndSwitchSelectiveDefaultDraft(t *testing.T) {
	// Root lazy load includes both folders and files; folders remain Loaded=false.
	roots := mergeLazyTreeChildren(nil, "", []ipc.RemoteTreeEntry{
		{RelPath: "readme.md", IsDir: false, Size: 2048},
		{RelPath: "TeamA", IsDir: true},
		{RelPath: "Archive", IsDir: true},
	}, nil)
	if len(roots) != 3 {
		t.Fatalf("root count = %d, want 3", len(roots))
	}
	// Folders sorted before files, alphabetically.
	if roots[0].RelPath != "Archive" || !roots[0].IsDir || roots[0].Loaded ||
		roots[1].RelPath != "TeamA" || !roots[1].IsDir || roots[1].Loaded ||
		roots[2].RelPath != "readme.md" || roots[2].IsDir || roots[2].Size != 2048 || roots[2].Children != nil {
		t.Fatalf("unexpected sorted root nodes: %+v, %+v, %+v", roots[0], roots[1], roots[2])
	}

	// Expanding TeamA merges children and marks TeamA.Loaded = true.
	roots = mergeLazyTreeChildren(roots, "TeamA", []ipc.RemoteTreeEntry{
		{RelPath: "TeamA/spec.pdf", IsDir: false, Size: 5120},
		{RelPath: "TeamA/Sub", IsDir: true},
	}, nil)
	if !roots[1].Loaded || len(roots[1].Children) != 2 {
		t.Fatalf("expected TeamA Loaded=true with 2 children, got %+v", roots[1])
	}
	if roots[1].Children[0].RelPath != "TeamA/Sub" || !roots[1].Children[0].IsDir ||
		roots[1].Children[1].RelPath != "TeamA/spec.pdf" || roots[1].Children[1].IsDir {
		t.Fatalf("unexpected TeamA children: %+v", roots[1].Children)
	}

	// Switching include -> exclude pre-checks visible non-excluded top-level items (TeamA, readme.md)
	// while preserving Archive as excluded without mutating the input map.
	orig := map[string]ipc.SelectiveRuleDTO{
		"Archive": {RelPath: "Archive", Rule: "exclude"},
	}
	draft := switchSelectiveDefaultDraft("include", "exclude", roots, orig)
	if _, leaked := orig["TeamA"]; leaked {
		t.Fatalf("switchSelectiveDefaultDraft mutated input map: %+v", orig)
	}
	if draft["TeamA"].Rule != "include" || draft["readme.md"].Rule != "include" || draft["Archive"].Rule != "exclude" {
		t.Fatalf("unexpected draft rules after include->exclude: %+v", draft)
	}
}

func TestMappingsTab_SpacesSharePointSearchDownloadAndOptInBrowser(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu             sync.Mutex
		mappings       []ipc.MappingInfo
		driveCalls     []ipc.RemoteListDrivesParams
		siteCalls      []ipc.RemoteSearchSitesParams
		treeCalls      []ipc.RemoteListTreeParams
		createdParams  []ipc.MappingCreateParams
	)

	h := newViewTestHarness(t, TabAccounts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 2, MappingCount: len(mappings)}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{
				{ID: "acc-od", Provider: "onedrive", DisplayName: "Work OneDrive", Status: "active", CreatedAt: now, UpdatedAt: now},
				{ID: "acc-gd", Provider: "gdrive", DisplayName: "Personal Google", Status: "active", CreatedAt: now, UpdatedAt: now},
			}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: slices.Clone(mappings)}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListDrives:
			var p ipc.RemoteListDrivesParams
			_ = json.Unmarshal(req.Params, &p)
			driveCalls = append(driveCalls, p)
			if p.AccountID == "acc-od" && p.SiteID == "site-fin" {
				return ipc.RemoteListDrivesResult{Drives: []ipc.RemoteDriveInfo{
					{ID: "drv-fin-1", DriveType: "documentLibrary", Name: "Finance Docs", IsShared: true},
				}}, nil
			}
			if p.AccountID == "acc-od" {
				return ipc.RemoteListDrivesResult{Drives: []ipc.RemoteDriveInfo{
					{ID: "drv-od-me", DriveType: "personal", Name: "OneDrive", IsDefault: true},
					{ID: "drv-od-ro", DriveType: "documentLibrary", Name: "Engineering", ReadOnly: true, IsShared: true},
					{ID: "", DriveType: "shared_with_me", Name: "Shared with me", IsShared: true},
				}}, nil
			}
			return ipc.RemoteListDrivesResult{Drives: []ipc.RemoteDriveInfo{
				{ID: "", DriveType: "", Name: "My Drive", IsDefault: true},
				{ID: "td-1", DriveType: "team_drive", Name: "Team Alpha", ReadOnly: true, IsShared: true},
				{ID: "", DriveType: "shared_with_me", Name: "Shared with me", IsShared: true},
			}}, nil
		case ipc.MethodRemoteSearchSites:
			var p ipc.RemoteSearchSitesParams
			_ = json.Unmarshal(req.Params, &p)
			siteCalls = append(siteCalls, p)
			return ipc.RemoteSearchSitesResult{Sites: []ipc.RemoteSiteInfo{
				{ID: "site-fin", Name: "Finance Portal", WebURL: "https://contoso.sharepoint.com/sites/fin"},
			}}, nil
		case ipc.MethodRemoteListTree:
			var p ipc.RemoteListTreeParams
			_ = json.Unmarshal(req.Params, &p)
			treeCalls = append(treeCalls, p)
			if p.Recursive {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: "dialog browser must use Recursive=false"}
			}
			if p.RemoteDriveType == "shared_with_me" && p.Path == "" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "TeamDocs", IsDir: true, DriveType: "shared_folder", RootID: "fld-shared-1", Owner: "Alice"},
					{RelPath: "budget.xlsx", IsDir: false, Size: 4096, ReadOnly: true, Owner: "Bob"},
				}}, nil
			}
			if p.RemoteDriveType == "shared_with_me" && p.Path == "TeamDocs" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "TeamDocs/Q1.pdf", IsDir: false, Size: 8192},
				}}, nil
			}
			return ipc.RemoteListTreeResult{}, nil
		case ipc.MethodMappingCreate:
			var p ipc.MappingCreateParams
			_ = json.Unmarshal(req.Params, &p)
			createdParams = append(createdParams, p)
			m := ipc.MappingInfo{
				ID:                  "map-" + string(rune('1'+len(mappings))),
				AccountID:           p.AccountID,
				RemoteDriveID:       p.RemoteDriveID,
				RemoteDriveType:     p.RemoteDriveType,
				RemoteRootID:        p.RemoteRootID,
				LocalRoot:           p.LocalRoot,
				RemoteRoot:          p.RemoteRoot,
				Mode:                p.Mode,
				BackupDeleteRemote:  p.BackupDeleteRemote,
				DownloadDeleteLocal: p.DownloadDeleteLocal,
				SelectiveDefault:    p.SelectiveDefault,
				ConflictPolicy:      p.ConflictPolicy,
				Status:              "idle",
				CreatedAt:           now,
				UpdatedAt:           now,
			}
			mappings = append(mappings, m)
			return m, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	if err := h.tt.Click("New Mapping"); err != nil {
		t.Fatalf("click New Mapping: %v", err)
	}
	waitUntil(t, 2*time.Second, "onedrive drives loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("OneDrive · Personal") && !h.tt.HasText("Loading spaces…")
	})

	// Search SharePoint sites on OneDrive and load Finance Docs.
	if err := h.tt.Click("Search SharePoint Sites"); err != nil {
		t.Fatalf("open SharePoint search: %v", err)
	}
	h.fillInput("SharePoint Site Query", "Finance")
	if err := h.tt.Click("Search Sites"); err != nil {
		t.Fatalf("click Search Sites: %v", err)
	}
	waitUntil(t, 2*time.Second, "SharePoint site result visible", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Finance Portal")
	})
	if err := h.tt.Click("Finance Portal"); err != nil {
		t.Fatalf("select SharePoint site: %v", err)
	}
	waitUntil(t, 2*time.Second, "Finance Docs library selected", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Finance Docs · SharePoint")
	})

	// Switch account to Google Drive and verify drives reload & SharePoint search hides.
	h.selectOption("Account", "Personal Google")
	waitUntil(t, 2*time.Second, "gdrive drives loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("My Drive") && !h.tt.HasText("Loading spaces…")
	})
	if h.tt.HasText("Search SharePoint Sites") {
		t.Fatalf("SharePoint search must hide for gdrive; texts=%v", h.tt.Texts())
	}

	// Select Shared with me -> defaults Mode=download and Selective Sync Mode=exclude.
	h.selectOption("Remote Space", "Shared with me")
	h.tt.Frame()
	if !h.tt.HasText("download_delete_local") {
		t.Fatalf("expected download_delete_local checkbox when mode auto-set to download; texts=%v", h.tt.Texts())
	}
	if h.tt.Checked("download_delete_local") {
		t.Fatalf("download_delete_local must default to unchecked")
	}

	// Open remote browser: shows BOTH folders and files, allows opt-in checking across folders.
	if err := h.tt.Click("Load Remote"); err != nil {
		t.Fatalf("click Load Remote: %v", err)
	}
	waitUntil(t, 2*time.Second, "shared_with_me root entries rendered", func() bool {
		h.tt.Frame()
		return h.tt.HasText("TeamDocs") && h.tt.HasText("budget.xlsx")
	})
	if err := h.tt.Click("Select budget.xlsx"); err != nil {
		t.Fatalf("check budget.xlsx: %v", err)
	}
	if err := h.tt.Click("Open folder TeamDocs"); err != nil {
		t.Fatalf("open TeamDocs: %v", err)
	}
	waitUntil(t, 2*time.Second, "TeamDocs/Q1.pdf rendered", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Q1.pdf")
	})
	if err := h.tt.Click("Select TeamDocs/Q1.pdf"); err != nil {
		t.Fatalf("check TeamDocs/Q1.pdf: %v", err)
	}
	h.tt.Frame()
	if !h.tt.HasText("2 selected") {
		t.Fatalf("expected selected counter '2 selected'; texts=%v", h.tt.Texts())
	}

	h.fillInput("Local Directory", "/downloads/shared")
	if err := h.tt.Click("Create Mapping"); err != nil {
		t.Fatalf("click Create Mapping: %v", err)
	}
	waitUntil(t, 2*time.Second, "opt-in shared_with_me mapping created", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := len(createdParams) == 1
		mu.Unlock()
		return done && !h.tt.HasText("Create Mapping") && len(h.vs.snapshot.Peek().Mappings) == 1
	})

	mu.Lock()
	cr1 := createdParams[0]
	mu.Unlock()
	wantRules := []ipc.SelectiveRuleDTO{
		{RelPath: "TeamDocs/Q1.pdf", Rule: "include"},
		{RelPath: "budget.xlsx", Rule: "include"},
	}
	if cr1.AccountID != "acc-gd" || cr1.RemoteDriveType != "shared_with_me" ||
		cr1.Mode != "download" || cr1.DownloadDeleteLocal || cr1.SelectiveDefault != "exclude" ||
		!slices.Equal(cr1.InitialSelectiveRules, wantRules) {
		t.Fatalf("unexpected opt-in MappingCreateParams: %+v", cr1)
	}
	if !h.tt.HasText("download") || !h.tt.HasText("Shared with me") || !h.tt.HasText("opt-in") {
		t.Fatalf("expected download, Shared with me, and opt-in badges on mapping card; texts=%v", h.tt.Texts())
	}

	// Second mapping: switch selective_default to include, drill into pinnable TeamDocs, click Use This Folder -> pins shared_folder + RootID.
	if err := h.tt.Click("New Mapping"); err != nil {
		t.Fatalf("open second New Mapping: %v", err)
	}
	h.selectOption("Account", "Personal Google")
	waitUntil(t, 2*time.Second, "gdrive drives loaded for second mapping", func() bool {
		h.tt.Frame()
		return h.tt.HasText("My Drive") && !h.tt.HasText("Loading spaces…")
	})
	h.selectOption("Remote Space", "Shared with me")
	h.selectOption("Selective Sync Mode", "Include all by default")
	if err := h.tt.Click("Load Remote"); err != nil {
		t.Fatalf("load remote for pinned shared folder: %v", err)
	}
	waitUntil(t, 2*time.Second, "TeamDocs visible", func() bool {
		h.tt.Frame()
		return h.tt.HasText("TeamDocs")
	})
	if err := h.tt.Click("Open folder TeamDocs"); err != nil {
		t.Fatalf("drill into TeamDocs: %v", err)
	}
	waitUntil(t, 2*time.Second, "TeamDocs opened", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Remote: /TeamDocs")
	})
	if err := h.tt.Click("Use This Folder"); err != nil {
		t.Fatalf("click Use This Folder: %v", err)
	}
	if err := h.tt.Click("download_delete_local"); err != nil {
		t.Fatalf("check download_delete_local: %v", err)
	}
	h.fillInput("Local Directory", "/downloads/teamdocs")
	if err := h.tt.Click("Create Mapping"); err != nil {
		t.Fatalf("create pinned mapping: %v", err)
	}
	waitUntil(t, 2*time.Second, "pinned shared folder mapping created", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := len(createdParams) == 2
		mu.Unlock()
		return done && !h.tt.HasText("Create Mapping") && len(h.vs.snapshot.Peek().Mappings) == 2
	})

	mu.Lock()
	cr2 := createdParams[1]
	sCalls := slices.Clone(siteCalls)
	tCalls := slices.Clone(treeCalls)
	mu.Unlock()
	if cr2.RemoteDriveType != "shared_folder" || cr2.RemoteRootID != "fld-shared-1" || cr2.RemoteRoot != "" ||
		cr2.Mode != "download" || !cr2.DownloadDeleteLocal || cr2.SelectiveDefault != "include" {
		t.Fatalf("unexpected pinned MappingCreateParams: %+v", cr2)
	}
	if len(sCalls) != 1 || sCalls[0].Query != "Finance" {
		t.Fatalf("unexpected SharePoint site search calls: %+v", sCalls)
	}
	if len(tCalls) == 0 {
		t.Fatalf("expected remote.list_tree calls")
	}
	if !h.tt.HasText("Shared Folder") || !h.tt.HasText("Pinned") || !h.tt.HasText("download_delete_local") {
		t.Fatalf("expected Shared Folder, Pinned, and download_delete_local badges on second card; texts=%v", h.tt.Texts())
	}

	h.assertCleanGraph()
}

func TestRulesTab_LazyExpandFilesAndDraftSelectiveDefault(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu             sync.Mutex
		listTreeCalls  []ipc.RemoteListTreeParams
		selSetCalls    int
		mappingUpdates []ipc.MappingUpdateParams
	)

	h := newViewTestHarness(t, TabRules, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: 1}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "onedrive", DisplayName: "OD", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: []ipc.MappingInfo{{
				ID:               "map-1",
				AccountID:        "acc-1",
				RemoteDriveID:    "drv-sp",
				RemoteDriveType:  "documentLibrary",
				RemoteRootID:     "root-1",
				LocalRoot:        "/work",
				RemoteRoot:       "Work",
				Mode:             "download",
				SelectiveDefault: "include",
				Status:           "idle",
				CreatedAt:        now,
				UpdatedAt:        now,
			}}}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListTree:
			var p ipc.RemoteListTreeParams
			_ = json.Unmarshal(req.Params, &p)
			listTreeCalls = append(listTreeCalls, p)
			if p.Recursive {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: "must not use Recursive=true"}
			}
			if p.Path == "Work" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "Work/TeamA", IsDir: true},
					{RelPath: "Work/Archive", IsDir: true},
					{RelPath: "Work/readme.md", IsDir: false, Size: 1024},
				}}, nil
			}
			if p.Path == "Work/TeamA" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "Work/TeamA/spec.pdf", IsDir: false, Size: 4096},
					{RelPath: "Work/TeamA/Sub", IsDir: true},
				}}, nil
			}
			return ipc.RemoteListTreeResult{}, nil
		case ipc.MethodSelectiveSyncGet:
			return ipc.SelectiveSyncGetResult{
				MappingID: "map-1",
				Rules:     []ipc.SelectiveRuleDTO{{RelPath: "Archive", Rule: "exclude"}},
			}, nil
		case ipc.MethodSelectiveSyncSet:
			selSetCalls++
			return ipc.SelectiveSyncGetResult{}, nil
		case ipc.MethodMappingUpdate:
			var p ipc.MappingUpdateParams
			_ = json.Unmarshal(req.Params, &p)
			mappingUpdates = append(mappingUpdates, p)
			return ipc.MappingInfo{
				ID:               "map-1",
				AccountID:        "acc-1",
				RemoteDriveID:    "drv-sp",
				RemoteDriveType:  "documentLibrary",
				RemoteRootID:     "root-1",
				LocalRoot:        "/work",
				RemoteRoot:       "Work",
				Mode:             "download",
				SelectiveDefault: *p.SelectiveDefault,
				Status:           "idle",
				CreatedAt:        now,
				UpdatedAt:        now,
			}, nil
		case ipc.MethodIgnoreGet:
			return ipc.IgnoreGetResult{Scope: "global"}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	waitUntil(t, 2*time.Second, "root files and folders loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("TeamA") && h.tt.HasText("readme.md") && h.tt.HasText("Archive")
	})
	if h.tt.HasText("spec.pdf") {
		t.Fatalf("expected spec.pdf not loaded before expanding TeamA")
	}
	// File row should NOT have auto_sync_new_children checkbox; folder row should.
	if _, ok := h.tt.Find("auto_sync_new_children readme.md"); ok {
		t.Fatalf("file row readme.md must not render auto_sync_new_children checkbox")
	}
	if _, ok := h.tt.Find("auto_sync_new_children TeamA"); !ok {
		t.Fatalf("folder row TeamA should render auto_sync_new_children checkbox")
	}

	// Expand TeamA lazily.
	if err := h.tt.Focus("Remote Files & Folders"); err != nil {
		t.Fatalf("focus tree: %v", err)
	}
	h.tt.Key(0, ui.KeyDown) // Archive (dirs sorted alphabetically: Archive, TeamA, readme.md)
	h.tt.Key(0, ui.KeyDown) // TeamA
	h.tt.Key(0, ui.KeyRight)
	waitUntil(t, 2*time.Second, "TeamA children lazily loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("spec.pdf") && h.tt.HasText("Sub")
	})

	mu.Lock()
	calls := slices.Clone(listTreeCalls)
	mu.Unlock()
	if len(calls) != 2 ||
		calls[0].RemoteDriveID != "drv-sp" || calls[0].RemoteDriveType != "documentLibrary" || calls[0].RemoteRootID != "root-1" || calls[0].Path != "Work" || calls[0].Recursive ||
		calls[1].Path != "Work/TeamA" || calls[1].Recursive {
		t.Fatalf("unexpected lazy ListRemoteTree calls: %+v", calls)
	}

	// Switch Selective Default from include -> exclude: marks Unsaved changes without firing RPC,
	// pre-checking TeamA and readme.md while leaving Archive excluded.
	h.selectOption("Selective Default", "Opt-in only (exclude by default)")
	h.tt.Frame()
	if !h.tt.HasText("Unsaved changes") {
		t.Fatalf("expected Unsaved changes badge after draft selective_default change; texts=%v", h.tt.Texts())
	}
	mu.Lock()
	if len(mappingUpdates) != 0 || selSetCalls != 0 {
		mu.Unlock()
		t.Fatalf("draft selective_default switch must not fire RPC immediately")
	}
	mu.Unlock()
	if !h.tt.Checked("Include TeamA") || !h.tt.Checked("Include readme.md") || h.tt.Checked("Include Archive") {
		t.Fatalf("expected TeamA=true, readme.md=true, Archive=false after include->exclude draft conversion")
	}

	// Uncheck readme.md and save atomically via mapping.update.
	if err := h.tt.Click("Include readme.md"); err != nil {
		t.Fatalf("uncheck readme.md: %v", err)
	}
	if err := h.tt.Click("Save Selective Rules"); err != nil {
		t.Fatalf("save selective rules: %v", err)
	}
	waitUntil(t, 2*time.Second, "atomic mapping.update completed", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := len(mappingUpdates) == 1
		mu.Unlock()
		return done && !h.vs.busy.Peek()
	})

	mu.Lock()
	upds := slices.Clone(mappingUpdates)
	sCalls := selSetCalls
	mu.Unlock()
	if sCalls != 0 {
		t.Fatalf("expected no selective_sync.set RPC when saving atomically via mapping.update, got %d", sCalls)
	}
	if len(upds) != 1 || upds[0].MappingID != "map-1" ||
		upds[0].SelectiveDefault == nil || *upds[0].SelectiveDefault != "exclude" ||
		upds[0].SelectiveRules == nil {
		t.Fatalf("unexpected atomic mapping.update params: %+v", upds)
	}
	var gotTeamA bool
	for _, r := range *upds[0].SelectiveRules {
		if r.RelPath == "readme.md" && r.Rule == "include" {
			t.Fatalf("unchecked readme.md should not remain included: %+v", *upds[0].SelectiveRules)
		}
		if r.RelPath == "TeamA" && r.Rule == "include" {
			gotTeamA = true
		}
	}
	if !gotTeamA {
		t.Fatalf("expected TeamA include rule in atomic update: %+v", *upds[0].SelectiveRules)
	}

	h.assertCleanGraph()
}

func TestConflictsTab_DownloadKeepLocalGuardAndHint(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu            sync.Mutex
		mappings      = []ipc.MappingInfo{
			{ID: "map-two", AccountID: "acc-1", LocalRoot: "/two", RemoteRoot: "Two", Mode: "two_way", ConflictPolicy: "queue", Status: "conflict", CreatedAt: now, UpdatedAt: now},
			{ID: "map-dl", AccountID: "acc-1", LocalRoot: "/dl", RemoteRoot: "Shared", RemoteDriveType: "shared_with_me", Mode: "download", ConflictPolicy: "queue", Status: "conflict", CreatedAt: now, UpdatedAt: now},
		}
		conflicts = []ipc.ConflictInfo{
			{ID: "c-two", MappingID: "map-two", RelPath: "two.txt", Kind: "local_edit_remote_edit", Status: "pending", CreatedAt: now},
			{ID: "c-dl", MappingID: "map-dl", RelPath: "dl.txt", Kind: "local_edit_remote_edit", Status: "pending", CreatedAt: now},
		}
		resolvedCalls []ipc.ConflictResolveParams
	)

	h := newViewTestHarness(t, TabConflicts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "conflict", DefaultConflictPolicy: "queue", AccountCount: 1, MappingCount: len(mappings), PendingConflicts: len(conflicts)}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "gdrive", DisplayName: "GD", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: slices.Clone(mappings)}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{Conflicts: slices.Clone(conflicts)}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodConflictResolve:
			var p ipc.ConflictResolveParams
			_ = json.Unmarshal(req.Params, &p)
			resolvedCalls = append(resolvedCalls, p)
			for i := range conflicts {
				if conflicts[i].ID == p.ConflictID {
					conflicts[i].Status = "resolved"
					conflicts[i].Resolution = p.Resolution
					ts := now
					conflicts[i].ResolvedAt = &ts
					return conflicts[i], nil
				}
			}
			return nil, &ipc.RPCError{Code: ipc.CodeNotFound, Message: p.ConflictID}
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	if !isDownloadMapping(h.client.Snapshot(), "map-dl") || isDownloadMapping(h.client.Snapshot(), "map-two") {
		t.Fatalf("isDownloadMapping mismatch")
	}
	if !h.tt.HasText("download") || !h.tt.HasText("Download mapping (Keep Local disabled)") {
		t.Fatalf("expected download badge and per-row download hint; texts=%v", h.tt.Texts())
	}

	dlLocalBtn, ok := h.tt.AccessByRole(ui.RoleButton, "Keep Local c-dl")
	if !ok || !dlLocalBtn.Disabled {
		t.Fatalf("Keep Local c-dl: found=%v disabled=%v, want found & disabled", ok, dlLocalBtn.Disabled)
	}
	dlRemoteBtn, ok := h.tt.AccessByRole(ui.RoleButton, "Keep Remote c-dl")
	if !ok || dlRemoteBtn.Disabled {
		t.Fatalf("Keep Remote c-dl: found=%v disabled=%v, want found & enabled", ok, dlRemoteBtn.Disabled)
	}
	twoLocalBtn, ok := h.tt.AccessByRole(ui.RoleButton, "Keep Local c-two")
	if !ok || twoLocalBtn.Disabled {
		t.Fatalf("Keep Local c-two: found=%v disabled=%v, want found & enabled", ok, twoLocalBtn.Disabled)
	}

	// Selecting c-dl disables Batch Keep Local and shows banner hint.
	if err := h.tt.Click("Select c-dl"); err != nil {
		t.Fatalf("select c-dl: %v", err)
	}
	h.tt.Frame()
	batchLocal, ok := h.tt.AccessByRole(ui.RoleButton, "Batch Keep Local")
	if !ok || !batchLocal.Disabled {
		t.Fatalf("Batch Keep Local: found=%v disabled=%v, want found & disabled", ok, batchLocal.Disabled)
	}
	if !h.tt.HasText("Keep Local is unavailable for download mappings") {
		t.Fatalf("expected keep_local download banner hint; texts=%v", h.tt.Texts())
	}

	// Resolve c-dl via Keep Remote.
	if err := h.tt.Click("Keep Remote c-dl"); err != nil {
		t.Fatalf("click Keep Remote c-dl: %v", err)
	}
	waitUntil(t, 2*time.Second, "conflict.resolve c-dl keep_remote", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := len(resolvedCalls) == 1
		mu.Unlock()
		return done && !h.vs.busy.Peek()
	})

	// Defensive batch check refuses keep_local on download mapping while allowing two_way item.
	snapCopy := h.client.Snapshot()
	pendingTwo := ipc.ConflictInfo{ID: "c-two", MappingID: "map-two", RelPath: "two.txt", Status: "pending"}
	pendingDL := ipc.ConflictInfo{ID: "c-dl", MappingID: "map-dl", RelPath: "dl.txt", Status: "pending"}
	succeeded, resolvedIDs, errs := resolveConflictsBatch(context.Background(), h.client, snapCopy, []ipc.ConflictInfo{pendingDL, pendingTwo}, "keep_local")
	if succeeded != 1 || !slices.Equal(resolvedIDs, []string{"c-two"}) || len(errs) != 1 || !strings.Contains(errs[0], "Keep Local is unavailable for download mappings") {
		t.Fatalf("defensive batch resolve got succeeded=%d resolvedIDs=%v errs=%v", succeeded, resolvedIDs, errs)
	}

	h.assertCleanGraph()
}

func TestMappingsTab_EditDownloadOptInMappingPreservesFieldsAndUseFolder(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu          sync.Mutex
		driveCalls  int
		treeQueries []ipc.RemoteListTreeParams
		mappings    = []ipc.MappingInfo{{
			ID:                  "map-edit-shared",
			AccountID:           "acc-od",
			RemoteDriveID:       "sharer-drv-1",
			RemoteDriveType:     "shared_folder",
			RemoteRootID:        "fld-root-9",
			LocalRoot:           "/local/shared",
			RemoteRoot:          "InitialSub",
			Mode:                "download",
			DownloadDeleteLocal: true,
			SelectiveDefault:    "exclude",
			ConflictPolicy:      "queue",
			PollIntervalSec:     120,
			Status:              "idle",
			CreatedAt:           now,
			UpdatedAt:           now,
		}}
		gotUpdate *ipc.MappingUpdateParams
	)

	h := newViewTestHarness(t, TabAccounts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: len(mappings)}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-od", Provider: "onedrive", DisplayName: "Work OD", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: slices.Clone(mappings)}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListDrives:
			driveCalls++
			return ipc.RemoteListDrivesResult{Drives: []ipc.RemoteDriveInfo{
				{ID: "drv-me", DriveType: "personal", Name: "OneDrive", IsDefault: true},
				{ID: "", DriveType: "shared_with_me", Name: "Shared with me", IsShared: true},
			}}, nil
		case ipc.MethodRemoteListTree:
			var p ipc.RemoteListTreeParams
			_ = json.Unmarshal(req.Params, &p)
			treeQueries = append(treeQueries, p)
			if p.Recursive {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: "expected Recursive=false"}
			}
			if p.Path == "InitialSub" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "InitialSub/SubFolder", IsDir: true},
					{RelPath: "InitialSub/note.txt", IsDir: false, Size: 512},
				}}, nil
			}
			return ipc.RemoteListTreeResult{}, nil
		case ipc.MethodMappingUpdate:
			var p ipc.MappingUpdateParams
			_ = json.Unmarshal(req.Params, &p)
			cp := p
			gotUpdate = &cp
			if p.RemoteRoot != nil {
				mappings[0].RemoteRoot = *p.RemoteRoot
			}
			return mappings[0], nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	if err := h.tt.Click("Edit /local/shared"); err != nil {
		t.Fatalf("click Edit /local/shared: %v", err)
	}
	waitUntil(t, 2*time.Second, "ListRemoteDrives resolved in Edit dialog", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := driveCalls >= 1
		mu.Unlock()
		return done && !h.tt.HasText("Loading spaces…")
	})

	if !h.tt.Checked("download_delete_local") {
		t.Fatalf("expected download_delete_local initially checked in Edit dialog")
	}

	if err := h.tt.Click("Load Remote"); err != nil {
		t.Fatalf("click Load Remote: %v", err)
	}
	waitUntil(t, 2*time.Second, "edit remote browser entries rendered", func() bool {
		h.tt.Frame()
		return h.tt.HasText("SubFolder") && h.tt.HasText("note.txt")
	})

	if !h.tt.HasText("Use This Folder") {
		t.Fatalf("expected Use This Folder button in Edit dialog even with selective_default=exclude; texts=%v", h.tt.Texts())
	}
	if _, ok := h.tt.Find("Select InitialSub/SubFolder"); ok {
		t.Fatalf("create-only opt-in checkbox must not appear in Edit dialog")
	}
	if _, ok := h.tt.Find("Select InitialSub/note.txt"); ok {
		t.Fatalf("create-only opt-in file checkbox must not appear in Edit dialog")
	}
	if h.tt.HasText("0 selected") {
		t.Fatalf("create-only selected counter must not appear in Edit dialog; texts=%v", h.tt.Texts())
	}

	if err := h.tt.Click("Open folder InitialSub/SubFolder"); err != nil {
		t.Fatalf("open InitialSub/SubFolder: %v", err)
	}
	waitUntil(t, 2*time.Second, "Remote: /InitialSub/SubFolder rendered", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Remote: /InitialSub/SubFolder")
	})
	if err := h.tt.Click("Use This Folder"); err != nil {
		t.Fatalf("click Use This Folder: %v", err)
	}
	remNode, ok := h.tt.AccessByRole(ui.RoleTextField, "Remote Directory")
	if !ok || remNode.Value != "InitialSub/SubFolder" {
		t.Fatalf("Remote Directory = %q (ok=%v), want InitialSub/SubFolder", remNode.Value, ok)
	}

	if err := h.tt.Click("Save Mapping"); err != nil {
		t.Fatalf("click Save Mapping: %v", err)
	}
	waitUntil(t, 2*time.Second, "mapping.update completed", func() bool {
		h.tt.Frame()
		mu.Lock()
		done := gotUpdate != nil
		mu.Unlock()
		return done && !h.tt.HasText("Edit Mapping")
	})

	mu.Lock()
	upd := gotUpdate
	queries := slices.Clone(treeQueries)
	mu.Unlock()
	if len(queries) < 2 ||
		queries[0].RemoteDriveID != "sharer-drv-1" ||
		queries[0].RemoteDriveType != "shared_folder" ||
		queries[0].RemoteRootID != "fld-root-9" {
		t.Fatalf("expected ListRemoteTree to preserve space fields, got %+v", queries)
	}
	if upd.MappingID != "map-edit-shared" ||
		upd.RemoteDriveID == nil || *upd.RemoteDriveID != "sharer-drv-1" ||
		upd.RemoteDriveType == nil || *upd.RemoteDriveType != "shared_folder" ||
		upd.RemoteRootID == nil || *upd.RemoteRootID != "fld-root-9" ||
		upd.RemoteRoot == nil || *upd.RemoteRoot != "InitialSub/SubFolder" ||
		upd.Mode == nil || *upd.Mode != "download" ||
		upd.DownloadDeleteLocal == nil || !*upd.DownloadDeleteLocal ||
		upd.SelectiveDefault == nil || *upd.SelectiveDefault != "exclude" ||
		upd.SelectiveRules != nil ||
		upd.PollIntervalSec == nil || *upd.PollIntervalSec != 120 {
		t.Fatalf("unexpected MappingUpdateParams: %+v", upd)
	}

	h.assertCleanGraph()
}

func newConcurrentViewTestHarness(
	t *testing.T,
	tab int,
	opts Options,
	handler func(req ipc.Request) (any, *ipc.RPCError),
) *viewTestHarness {
	t.Helper()

	clientConn, serverConn := net.Pipe()
	codec := ipc.NewCodec(serverConn)
	var writeMu sync.Mutex
	var shutdownSeen atomic.Bool
	done := make(chan struct{})
	var reqWG sync.WaitGroup
	go func() {
		defer close(done)
		defer func() { _ = codec.Close() }()
		for {
			raw, err := codec.ReadRawFrame()
			if err != nil {
				return
			}
			var req ipc.Request
			if err := json.Unmarshal(raw, &req); err != nil {
				continue
			}
			if req.Method == ipc.MethodDaemonShutdown {
				shutdownSeen.Store(true)
			}
			reqWG.Add(1)
			go func(r ipc.Request) {
				defer reqWG.Done()
				res, rpcErr := handler(r)
				resp := ipc.Response{
					JSONRPC: ipc.JSONRPCVersion,
					ID:      r.ID,
					Error:   rpcErr,
				}
				if rpcErr == nil && res != nil {
					if data, err := json.Marshal(res); err == nil {
						resp.Result = data
					}
				}
				writeMu.Lock()
				_ = codec.WriteJSON(resp)
				writeMu.Unlock()
			}(req)
		}
	}()
	t.Cleanup(func() {
		_ = codec.Close()
		<-done
		reqWG.Wait()
	})

	client := ipcclient.New(ipcclient.Options{
		Endpoint:    "pipe://test-async-views-" + t.Name(),
		NoAutostart: true,
		Dial: func(ctx context.Context, endpoint string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	if err := client.Start(context.Background()); err != nil {
		t.Fatalf("client.Start: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	opts.Client = client
	if opts.Version == "" {
		opts.Version = "0.1.0"
	}
	vs := newViewState(client, opts)
	vs.activeTab.Set(tab)

	srv := &mockIPCServer{codec: codec, done: done}
	srv.shutdownSeen.Store(shutdownSeen.Load())
	h := &viewTestHarness{
		t:      t,
		srv:    srv,
		client: client,
		vs:     vs,
	}
	root := mainView(vs)
	h.tt = ui.NewTester(func() {
		h.uiCtx = ui.Current()
		root()
	}, 1080, 760)
	t.Cleanup(h.tt.Close)

	unsub := client.Subscribe(func(snap ipcclient.Snapshot) {
		h.uiCtx.Post(func() {
			vs.applySnapshot(snap)
		})
		h.posted.Add(1)
	})
	t.Cleanup(unsub)

	waitUntil(t, 2*time.Second, "initial snapshot connected", client.Connected)
	h.tt.Frame()
	return h
}

func TestRulesTab_StaleSelectiveChildLoadDoesNotClearNewMappingLoading(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	m1ChildRelease := make(chan struct{})
	m2ChildRelease := make(chan struct{})
	m1ChildStarted := make(chan struct{}, 1)
	m2ChildStarted := make(chan struct{}, 1)

	mappings := []ipc.MappingInfo{
		{
			ID: "map-1", AccountID: "acc-1", RemoteDriveID: "drv-1",
			LocalRoot: "/m1", RemoteRoot: "", Mode: "two_way", SelectiveDefault: "include",
			Status: "idle", CreatedAt: now, UpdatedAt: now,
		},
		{
			ID: "map-2", AccountID: "acc-1", RemoteDriveID: "drv-2",
			LocalRoot: "/m2", RemoteRoot: "", Mode: "two_way", SelectiveDefault: "include",
			Status: "idle", CreatedAt: now, UpdatedAt: now,
		},
	}

	h := newConcurrentViewTestHarness(t, TabRules, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 1, MappingCount: len(mappings)}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "onedrive", DisplayName: "OD", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: slices.Clone(mappings)}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodIgnoreGet:
			return ipc.IgnoreGetResult{Scope: "global"}, nil
		case ipc.MethodSelectiveSyncGet:
			var p ipc.SelectiveSyncGetParams
			_ = json.Unmarshal(req.Params, &p)
			return ipc.SelectiveSyncGetResult{MappingID: p.MappingID}, nil
		case ipc.MethodRemoteListTree:
			var p ipc.RemoteListTreeParams
			_ = json.Unmarshal(req.Params, &p)
			if p.Path == "" {
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "Shared", IsDir: true},
				}}, nil
			}
			if p.RemoteDriveID == "drv-1" && p.Path == "Shared" {
				select {
				case m1ChildStarted <- struct{}{}:
				default:
				}
				<-m1ChildRelease
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "Shared/from-m1.txt", IsDir: false, Size: 10},
				}}, nil
			}
			if p.RemoteDriveID == "drv-2" && p.Path == "Shared" {
				select {
				case m2ChildStarted <- struct{}{}:
				default:
				}
				<-m2ChildRelease
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "Shared/from-m2.txt", IsDir: false, Size: 20},
				}}, nil
			}
			return ipc.RemoteListTreeResult{}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})
	t.Cleanup(func() {
		select {
		case <-m1ChildRelease:
		default:
			close(m1ChildRelease)
		}
		select {
		case <-m2ChildRelease:
		default:
			close(m2ChildRelease)
		}
	})

	waitUntil(t, 2*time.Second, "map-1 root loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Shared")
	})

	// Expand Shared on map-1 and wait for its child RPC to block.
	if err := h.tt.Focus("Remote Files & Folders"); err != nil {
		t.Fatalf("focus tree map-1: %v", err)
	}
	h.tt.Key(0, ui.KeyDown)
	h.tt.Key(0, ui.KeyRight)
	waitUntil(t, 2*time.Second, "map-1 Shared child load started", func() bool {
		h.tt.Frame()
		select {
		case <-m1ChildStarted:
			return true
		default:
			return false
		}
	})

	// Switch to map-2, wait for root, and expand same-named Shared folder.
	h.selectOption("Mapping", "OD (/m2 → /)")
	waitUntil(t, 2*time.Second, "map-2 root loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Shared") && !h.tt.HasText("Loading…")
	})
	if err := h.tt.Focus("Remote Files & Folders"); err != nil {
		t.Fatalf("focus tree map-2: %v", err)
	}
	h.tt.Key(0, ui.KeyDown)
	h.tt.Key(0, ui.KeyRight)
	waitUntil(t, 2*time.Second, "map-2 Shared child load started", func() bool {
		h.tt.Frame()
		select {
		case <-m2ChildStarted:
			return true
		default:
			return false
		}
	})
	if !h.tt.HasText("Loading…") {
		t.Fatalf("expected Loading… indicator for map-2 Shared; texts=%v", h.tt.Texts())
	}

	// Release slow map-1 response; map-2 MUST still show Loading…!
	close(m1ChildRelease)
	time.Sleep(80 * time.Millisecond)
	h.tt.Frame()
	if !h.tt.HasText("Loading…") {
		t.Fatalf("stale map-1 response cleared map-2 loadingDirs indicator; texts=%v", h.tt.Texts())
	}
	if h.tt.HasText("from-m1.txt") {
		t.Fatalf("stale map-1 entry leaked into map-2 tree; texts=%v", h.tt.Texts())
	}

	// Release map-2 response and verify it completes cleanly.
	close(m2ChildRelease)
	waitUntil(t, 2*time.Second, "map-2 Shared child loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("from-m2.txt") && !h.tt.HasText("Loading…")
	})
	h.assertCleanGraph()
}

func TestMappingsTab_SharePointSiteClearAndStaleRemoteBrowseIgnored(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	staleSiteTreeRelease := make(chan struct{})
	staleSiteTreeStarted := make(chan struct{}, 1)
	staleAccTreeRelease := make(chan struct{})
	staleAccTreeStarted := make(chan struct{}, 1)

	var siteReturnZero atomic.Bool

	h := newConcurrentViewTestHarness(t, TabAccounts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle", AccountCount: 2, MappingCount: 1}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{
				{ID: "acc-od", Provider: "onedrive", DisplayName: "Work OD", Status: "active", CreatedAt: now, UpdatedAt: now},
				{ID: "acc-gd", Provider: "gdrive", DisplayName: "Personal GD", Status: "active", CreatedAt: now, UpdatedAt: now},
			}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: []ipc.MappingInfo{{
				ID: "map-sp", AccountID: "acc-od", RemoteDriveID: "drv-sp", RemoteDriveType: "documentLibrary",
				RemoteRootID: "root-1", LocalRoot: "/sp", Mode: "download", Status: "idle", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListDrives:
			var p ipc.RemoteListDrivesParams
			_ = json.Unmarshal(req.Params, &p)
			if p.AccountID == "acc-od" && p.SiteID == "site-fin" {
				if siteReturnZero.Load() {
					return ipc.RemoteListDrivesResult{Drives: nil}, nil
				}
				return ipc.RemoteListDrivesResult{Drives: []ipc.RemoteDriveInfo{
					{ID: "drv-fin", DriveType: "documentLibrary", Name: "Finance Docs"},
				}}, nil
			}
			if p.AccountID == "acc-od" {
				return ipc.RemoteListDrivesResult{Drives: []ipc.RemoteDriveInfo{
					{ID: "drv-me", DriveType: "personal", Name: "OneDrive", IsDefault: true},
				}}, nil
			}
			return ipc.RemoteListDrivesResult{Drives: []ipc.RemoteDriveInfo{
				{ID: "", DriveType: "", Name: "My Drive", IsDefault: true},
			}}, nil
		case ipc.MethodRemoteSearchSites:
			var p ipc.RemoteSearchSitesParams
			_ = json.Unmarshal(req.Params, &p)
			if p.Query == "Empty" {
				return ipc.RemoteSearchSitesResult{}, nil
			}
			return ipc.RemoteSearchSitesResult{Sites: []ipc.RemoteSiteInfo{
				{ID: "site-fin", Name: "Finance Portal"},
			}}, nil
		case ipc.MethodRemoteListTree:
			var p ipc.RemoteListTreeParams
			_ = json.Unmarshal(req.Params, &p)
			if p.RemoteDriveID == "drv-fin" {
				select {
				case staleSiteTreeStarted <- struct{}{}:
				default:
				}
				<-staleSiteTreeRelease
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "stale-finance.pdf", IsDir: false, Size: 99},
				}}, nil
			}
			if p.RemoteDriveID == "drv-me" {
				select {
				case staleAccTreeStarted <- struct{}{}:
				default:
				}
				<-staleAccTreeRelease
				return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
					{RelPath: "stale-onedrive.txt", IsDir: false, Size: 42},
				}}, nil
			}
			return ipc.RemoteListTreeResult{}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})
	t.Cleanup(func() {
		select {
		case <-staleSiteTreeRelease:
		default:
			close(staleSiteTreeRelease)
		}
		select {
		case <-staleAccTreeRelease:
		default:
			close(staleAccTreeRelease)
		}
	})

	// Verify live locale switch updates mappingSpaceBadges and friendlyMode("download").
	h.tt.SetLocale(LocaleEn)
	t.Cleanup(func() { h.tt.SetLocale("") })
	h.tt.Frame()
	if !h.tt.HasText("SharePoint") || !h.tt.HasText("Pinned") {
		t.Fatalf("expected English space badges SharePoint and Pinned; texts=%v", h.tt.Texts())
	}
	if got := friendlyMode("download"); got != tr("mode.download") {
		t.Fatalf("friendlyMode(download) = %q, want %q", got, tr("mode.download"))
	}
	h.tt.SetLocale(LocaleZh)
	h.tt.Frame()
	if !h.tt.HasText("已固定共享目录") {
		t.Fatalf("expected live locale switch to update pinned space badge to 已固定共享目录; texts=%v", h.tt.Texts())
	}
	h.tt.SetLocale(LocaleEn)
	h.tt.Frame()

	// Open New Mapping and verify no_sites does NOT appear before searching.
	if err := h.tt.Click("New Mapping"); err != nil {
		t.Fatalf("click New Mapping: %v", err)
	}
	waitUntil(t, 2*time.Second, "onedrive drives loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("OneDrive · Personal")
	})
	if err := h.tt.Click("Search SharePoint Sites"); err != nil {
		t.Fatalf("open SharePoint search: %v", err)
	}
	h.fillInput("SharePoint Site Query", "Empty")
	h.tt.Frame()
	if h.tt.HasText("No SharePoint sites found.") {
		t.Fatalf("no_sites must NOT appear before clicking Search Sites; texts=%v", h.tt.Texts())
	}
	if err := h.tt.Click("Search Sites"); err != nil {
		t.Fatalf("search Empty sites: %v", err)
	}
	waitUntil(t, 2*time.Second, "no_sites shown after empty search", func() bool {
		h.tt.Frame()
		return h.tt.HasText("No SharePoint sites found.")
	})

	// Search real site, select it, start slow Load Remote, then click Back to Personal Spaces (Clear Site).
	h.fillInput("SharePoint Site Query", "Finance")
	if err := h.tt.Click("Search Sites"); err != nil {
		t.Fatalf("search Finance sites: %v", err)
	}
	waitUntil(t, 2*time.Second, "Finance Portal shown", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Finance Portal")
	})
	if err := h.tt.Click("Finance Portal"); err != nil {
		t.Fatalf("select Finance Portal: %v", err)
	}
	waitUntil(t, 2*time.Second, "Finance Docs selected", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Finance Docs · SharePoint")
	})

	if err := h.tt.Click("Load Remote"); err != nil {
		t.Fatalf("click Load Remote on site: %v", err)
	}
	waitUntil(t, 2*time.Second, "site ListRemoteTree started", func() bool {
		h.tt.Frame()
		select {
		case <-staleSiteTreeStarted:
			return true
		default:
			return false
		}
	})

	// Clear site: must reset spaceKey to Personal and ignore stale Finance tree response.
	if err := h.tt.Click("Back to Personal Spaces"); err != nil {
		t.Fatalf("click Back to Personal Spaces: %v", err)
	}
	close(staleSiteTreeRelease)
	time.Sleep(80 * time.Millisecond)
	h.tt.Frame()
	if h.tt.HasText("stale-finance.pdf") {
		t.Fatalf("stale SharePoint ListRemoteTree leaked after Clear Site; texts=%v", h.tt.Texts())
	}
	waitUntil(t, 2*time.Second, "OneDrive personal space restored after Clear Site", func() bool {
		h.tt.Frame()
		return h.tt.HasText("OneDrive · Personal")
	})

	// Selecting a site that returns zero drives must reset spaceKey back to default.
	siteReturnZero.Store(true)
	if err := h.tt.Click("Search SharePoint Sites"); err != nil {
		t.Fatalf("reopen SharePoint search: %v", err)
	}
	h.fillInput("SharePoint Site Query", "Finance")
	if err := h.tt.Click("Search Sites"); err != nil {
		t.Fatalf("search Finance sites again: %v", err)
	}
	waitUntil(t, 2*time.Second, "Finance Portal shown again", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Finance Portal")
	})
	if err := h.tt.Click("Finance Portal"); err != nil {
		t.Fatalf("select zero-drive Finance Portal: %v", err)
	}
	waitUntil(t, 2*time.Second, "spaceKey reset to Main Drive on zero-drive site", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Main Drive") && !h.tt.HasText("Finance Docs · SharePoint")
	})
	siteReturnZero.Store(false)

	// Return to personal spaces so personal drive is active, then start slow Load Remote and switch account.
	if err := h.tt.Click("Back to Personal Spaces"); err != nil {
		t.Fatalf("click Back to Personal Spaces 2: %v", err)
	}
	waitUntil(t, 2*time.Second, "OneDrive personal space restored 2", func() bool {
		h.tt.Frame()
		return h.tt.HasText("OneDrive · Personal")
	})
	if err := h.tt.Click("Load Remote"); err != nil {
		t.Fatalf("click Load Remote on personal OD: %v", err)
	}
	waitUntil(t, 2*time.Second, "OD personal ListRemoteTree started", func() bool {
		h.tt.Frame()
		select {
		case <-staleAccTreeStarted:
			return true
		default:
			return false
		}
	})
	h.selectOption("Account", "Personal GD")
	close(staleAccTreeRelease)
	time.Sleep(80 * time.Millisecond)
	h.tt.Frame()
	if h.tt.HasText("stale-onedrive.txt") {
		t.Fatalf("stale OneDrive ListRemoteTree leaked after account switch; texts=%v", h.tt.Texts())
	}
	waitUntil(t, 2*time.Second, "gdrive My Drive loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("My Drive")
	})

	h.assertCleanGraph()
}
