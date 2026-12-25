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
		mu.Lock()
		defer mu.Unlock()
		return gotDAV != nil && len(h.client.Snapshot().Accounts) == 1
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
		mu.Lock()
		defer mu.Unlock()
		return gotComplete != nil && len(h.client.Snapshot().Accounts) == 1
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
		mu.Lock()
		defer mu.Unlock()
		return gotCreate != nil && len(h.client.Snapshot().Mappings) == 1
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
		savedSelective *ipc.SelectiveSyncSetParams
		ignoreByScope  = map[string][]string{
			"global": {"*.tmp"},
			"map-1":  {"build/"},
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
				ID: "map-1", AccountID: "acc-1", LocalRoot: "/work", RemoteRoot: "Work", Mode: "two_way", Status: "idle", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodRemoteListTree:
			return ipc.RemoteListTreeResult{Entries: []ipc.RemoteTreeEntry{
				{RelPath: "Projects", IsDir: true},
				{RelPath: "Projects/Archive", IsDir: true},
			}}, nil
		case ipc.MethodSelectiveSyncGet:
			return ipc.SelectiveSyncGetResult{
				MappingID: "map-1",
				Rules: []ipc.SelectiveRuleDTO{
					{RelPath: "Projects", Rule: "include", AutoSyncNewChildren: false},
				},
			}, nil
		case ipc.MethodSelectiveSyncSet:
			var p ipc.SelectiveSyncSetParams
			_ = json.Unmarshal(req.Params, &p)
			cp := p
			savedSelective = &cp
			return ipc.SelectiveSyncGetResult{MappingID: p.MappingID, Rules: p.Rules}, nil
		case ipc.MethodIgnoreGet:
			var p ipc.IgnoreGetParams
			_ = json.Unmarshal(req.Params, &p)
			return ipc.IgnoreGetResult{Scope: p.Scope, Patterns: slices.Clone(ignoreByScope[p.Scope])}, nil
		case ipc.MethodIgnoreSet:
			var p ipc.IgnoreSetParams
			_ = json.Unmarshal(req.Params, &p)
			if failIgnore {
				return nil, &ipc.RPCError{Code: ipc.CodeInvalidParams, Message: "invalid ignore pattern: [bad"}
			}
			gotIgnoreSets = append(gotIgnoreSets, p)
			ignoreByScope[p.Scope] = slices.Clone(p.Patterns)
			return ipc.IgnoreGetResult{Scope: p.Scope, Patterns: p.Patterns}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	waitUntil(t, 2*time.Second, "remote tree and global ignore loaded", func() bool {
		h.tt.Frame()
		return h.tt.HasText("Projects") && h.tt.HasText("Archive") && h.tt.HasText("*.tmp")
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

	waitUntil(t, 2*time.Second, "selective_sync.set RPC", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return savedSelective != nil
	})
	h.tt.Frame()

	mu.Lock()
	sel := savedSelective
	mu.Unlock()
	if sel.MappingID != "map-1" || len(sel.Rules) != 1 ||
		sel.Rules[0].RelPath != "Projects" || sel.Rules[0].Rule != "exclude" || !sel.Rules[0].AutoSyncNewChildren {
		t.Fatalf("unexpected SelectiveSyncSetParams: %+v", sel)
	}

	// Edit global ignore rules and save.
	h.fillInput("Ignore Patterns", "*.log\nnode_modules/")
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
	if gotIgnoreSets[0].Scope != "global" || !slices.Equal(gotIgnoreSets[0].Patterns, []string{"*.log", "node_modules/"}) {
		t.Fatalf("unexpected global ignore.set: %+v", gotIgnoreSets[0])
	}
	mu.Unlock()

	// Switch ignore scope to Selected Mapping and save.
	if err := h.tt.Click("Selected Mapping"); err != nil {
		t.Fatalf("switch ignore scope: %v", err)
	}
	waitUntil(t, 2*time.Second, "mapping ignore loaded", func() bool {
		h.tt.Frame()
		node, ok := h.tt.AccessByRole(ui.RoleTextField, "Ignore Patterns")
		return ok && node.Value == "build/"
	})

	h.fillInput("Ignore Patterns", "dist/\n*.cache")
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
	if gotIgnoreSets[1].Scope != "map-1" || !slices.Equal(gotIgnoreSets[1].Patterns, []string{"dist/", "*.cache"}) {
		t.Fatalf("unexpected mapping ignore.set: %+v", gotIgnoreSets[1])
	}
	failIgnore = true
	mu.Unlock()

	// Trigger invalid-pattern error and verify it surfaces visibly.
	h.fillInput("Ignore Patterns", "[bad")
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

	h := newViewTestHarness(t, TabConflicts, Options{}, func(req ipc.Request) (any, *ipc.RPCError) {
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
			var p ipc.ActivityListParams
			_ = json.Unmarshal(req.Params, &p)
			return ipc.ActivityListResult{Activities: []ipc.ActivityInfo{
				{ID: 1, MappingID: "map-1", RelPath: "alpha/doc.txt", Kind: "upload", Message: "Uploaded alpha doc", CreatedAt: now},
			}}, nil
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

	// Refresh button calls activity.list.
	if err := h.tt.Click("Refresh Activity"); err != nil {
		t.Fatalf("click Refresh Activity: %v", err)
	}
	waitUntil(t, 2*time.Second, "activity.list called", func() bool {
		return h.srv.hasMethod(ipc.MethodActivityList)
	})

	h.assertCleanGraph()
}
