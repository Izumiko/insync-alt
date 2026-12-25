package view

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image/color"
	"image/png"
	"io"
	"net"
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

type mockIPCServer struct {
	codec   *ipc.Codec
	done    chan struct{}
	handler func(req ipc.Request) (any, *ipc.RPCError)

	mu            sync.Mutex
	methodsCalled []string
	shutdownSeen  atomic.Bool
}

func startMockIPCServer(conn net.Conn, handler func(req ipc.Request) (any, *ipc.RPCError)) *mockIPCServer {
	s := &mockIPCServer{
		codec:   ipc.NewCodec(conn),
		done:    make(chan struct{}),
		handler: handler,
	}
	go s.serve()
	return s
}

func (s *mockIPCServer) serve() {
	defer close(s.done)
	defer func() { _ = s.codec.Close() }()

	for {
		raw, err := s.codec.ReadRawFrame()
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				return
			}
			return
		}
		var req ipc.Request
		if err := json.Unmarshal(raw, &req); err != nil {
			continue
		}
		s.mu.Lock()
		s.methodsCalled = append(s.methodsCalled, req.Method)
		s.mu.Unlock()
		if req.Method == ipc.MethodDaemonShutdown {
			s.shutdownSeen.Store(true)
		}

		res, rpcErr := s.handler(req)
		resp := ipc.Response{
			JSONRPC: ipc.JSONRPCVersion,
			ID:      req.ID,
			Error:   rpcErr,
		}
		if rpcErr == nil && res != nil {
			data, err := json.Marshal(res)
			if err == nil {
				resp.Result = data
			}
		}
		if err := s.codec.WriteJSON(resp); err != nil {
			return
		}
	}
}

func (s *mockIPCServer) notify(method string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return s.codec.WriteJSON(ipc.Notification{
		JSONRPC: ipc.JSONRPCVersion,
		Method:  method,
		Params:  data,
	})
}

func (s *mockIPCServer) hasMethod(method string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Contains(s.methodsCalled, method)
}

func (s *mockIPCServer) close() {
	_ = s.codec.Close()
	<-s.done
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func waitSignal(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
	}
}

func TestStateIconPNGProducesValidStateIcons(t *testing.T) {
	states := []string{
		"idle",
		"scanning",
		"syncing",
		"paused",
		"conflict",
		"degraded",
		"offline",
		"disconnected",
	}

	seen := make(map[string][]byte, len(states))
	for _, st := range states {
		clean := StateIconPNG(st, 0)
		badged := StateIconPNG(st, 3)

		for name, raw := range map[string][]byte{"clean": clean, "badged": badged} {
			img, err := png.Decode(bytes.NewReader(raw))
			if err != nil {
				t.Fatalf("state %q (%s): decode PNG: %v", st, name, err)
			}
			b := img.Bounds()
			if b.Dx() != 32 || b.Dy() != 32 {
				t.Fatalf("state %q (%s): got %dx%d, want 32x32", st, name, b.Dx(), b.Dy())
			}
		}

		if bytes.Equal(clean, badged) {
			t.Fatalf("state %q: conflict badge did not change rendered pixels", st)
		}
		seen[st] = clean
	}

	if bytes.Equal(seen["idle"], seen["degraded"]) {
		t.Fatalf("idle and degraded icons should differ")
	}
	if bytes.Equal(seen["syncing"], seen["paused"]) {
		t.Fatalf("syncing and paused icons should differ")
	}
}

func TestAppIconPNGValidAndTransparentCorners(t *testing.T) {
	raw := AppIconPNG()
	img, err := png.Decode(bytes.NewReader(raw))
	if err != nil {
		t.Fatalf("decode AppIconPNG: %v", err)
	}
	b := img.Bounds()
	if b.Dx() != 256 || b.Dy() != 256 {
		t.Fatalf("AppIconPNG dimensions = %dx%d, want 256x256", b.Dx(), b.Dy())
	}
	for _, pt := range [][2]int{{0, 0}, {255, 0}, {0, 255}, {255, 255}} {
		c := color.NRGBAModel.Convert(img.At(pt[0], pt[1])).(color.NRGBA)
		if c.A != 0 {
			t.Fatalf("corner (%d,%d) alpha = %d, want 0 (transparent outside squircle)", pt[0], pt[1], c.A)
		}
	}
	center := color.NRGBAModel.Convert(img.At(128, 128)).(color.NRGBA)
	if center.A != 255 {
		t.Fatalf("center (128,128) alpha = %d, want 255", center.A)
	}
}

func TestFlyoutViewLiveProgressPauseAndConflictBadge(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu           sync.Mutex
		globalPaused bool
		state        = "syncing"
		conflicts    []ipc.ConflictInfo
		transfers    []ipc.TransferProgressItem
	)

	clientConn, serverConn := net.Pipe()
	srv := startMockIPCServer(serverConn, func(req ipc.Request) (any, *ipc.RPCError) {
		mu.Lock()
		paused := globalPaused
		st := state
		confs := slices.Clone(conflicts)
		xfers := slices.Clone(transfers)
		mu.Unlock()

		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{
				State:           st,
				GlobalPaused:    paused,
				MappingCount:    1,
				AccountCount:    1,
				ActiveTransfers: xfers,
			}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{
				Accounts: []ipc.AccountInfo{{
					ID:          "acc-1",
					Provider:    "drive",
					DisplayName: "Primary Drive",
					Status:      "active",
					CreatedAt:   now,
					UpdatedAt:   now,
				}},
			}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{
				Mappings: []ipc.MappingInfo{{
					ID:         "map-1",
					AccountID:  "acc-1",
					LocalRoot:  "/local/work",
					RemoteRoot: "Work",
					Mode:       "two_way",
					Paused:     paused,
					Status:     st,
					CreatedAt:  now,
					UpdatedAt:  now,
				}},
			}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{Conflicts: confs}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodSyncPauseAll:
			mu.Lock()
			globalPaused = true
			state = "paused"
			mu.Unlock()
			return map[string]any{"ok": true}, nil
		case ipc.MethodSyncResumeAll:
			mu.Lock()
			globalPaused = false
			state = "idle"
			mu.Unlock()
			return map[string]any{"ok": true}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})

	client := ipcclient.New(ipcclient.Options{
		Endpoint:    "pipe://test-flyout",
		NoAutostart: true,
		Dial: func(ctx context.Context, endpoint string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	if err := client.Start(context.Background()); err != nil {
		srv.close()
		t.Fatalf("client.Start: %v", err)
	}
	t.Cleanup(func() {
		srv.close()
	})
	t.Cleanup(func() {
		_ = client.Close()
	})

	var openedTabs []int
	vs := newViewState(client, Options{
		Version: "test",
		OnOpenDashboard: func(tab int) {
			openedTabs = append(openedTabs, tab)
		},
	})

	var uiCtx *ui.Context
	root := flyoutView(vs)
	tt := ui.NewTester(func() {
		uiCtx = ui.Current()
		root()
	}, 360, 420)
	t.Cleanup(tt.Close)

	var postedCount atomic.Int64
	unsub := client.Subscribe(func(snap ipcclient.Snapshot) {
		uiCtx.Post(func() {
			vs.applySnapshot(snap)
		})
		postedCount.Add(1)
	})
	t.Cleanup(unsub)

	transfer := ipc.TransferProgressItem{
		MappingID:        "map-1",
		RelPath:          "docs/report.pdf",
		Direction:        "upload",
		BytesTransferred: 512,
		TotalBytes:       1024,
		BytesPerSec:      2048,
		ETASeconds:       12,
		UpdatedAt:        now,
	}
	mu.Lock()
	transfers = []ipc.TransferProgressItem{transfer}
	mu.Unlock()
	beforeTransfer := postedCount.Load()
	if err := srv.notify(ipc.EventTransferProgress, ipc.TransferProgressEvent{
		MappingID:  "map-1",
		Transfers:  []ipc.TransferProgressItem{transfer},
		OccurredAt: now,
	}); err != nil {
		t.Fatalf("notify transfer_progress: %v", err)
	}
	waitUntil(t, 2*time.Second, "transfer snapshot posted", func() bool {
		return postedCount.Load() > beforeTransfer && len(client.Snapshot().ActiveTransfers) == 1
	})

	conflict := ipc.ConflictInfo{
		ID:        "conf-1",
		MappingID: "map-1",
		RelPath:   "docs/report.pdf",
		Kind:      "both_modified",
		Status:    "pending",
		CreatedAt: now,
	}
	mu.Lock()
	conflicts = []ipc.ConflictInfo{conflict}
	mu.Unlock()
	beforeConflict := postedCount.Load()
	if err := srv.notify(ipc.EventConflictDetected, ipc.ConflictEvent{
		MappingID:  "map-1",
		Conflict:   conflict,
		OccurredAt: now,
	}); err != nil {
		t.Fatalf("notify conflict_detected: %v", err)
	}
	waitUntil(t, 2*time.Second, "conflict snapshot posted", func() bool {
		return postedCount.Load() > beforeConflict && client.Snapshot().PendingConflictCount() == 1
	})

	tt.Frame()
	if !tt.HasText("docs/report.pdf") {
		t.Fatalf("expected active transfer file name in flyout; texts=%v", tt.Texts())
	}
	if !tt.HasText("2.0 KB/s") {
		t.Fatalf("expected transfer speed in flyout; texts=%v", tt.Texts())
	}
	if !tt.HasText("1 conflict") {
		t.Fatalf("expected conflict count badge in flyout; texts=%v", tt.Texts())
	}

	if err := tt.Click("Pause All"); err != nil {
		t.Fatalf("click Pause All: %v", err)
	}
	waitUntil(t, 2*time.Second, "sync.pause_all RPC", func() bool {
		return srv.hasMethod(ipc.MethodSyncPauseAll) && client.Snapshot().Status.GlobalPaused
	})
	tt.Frame()

	if !tt.HasText("Resume All") {
		t.Fatalf("expected Resume All button after pausing; texts=%v", tt.Texts())
	}
	if err := tt.Click("Resume All"); err != nil {
		t.Fatalf("click Resume All: %v", err)
	}
	waitUntil(t, 2*time.Second, "sync.resume_all RPC", func() bool {
		return srv.hasMethod(ipc.MethodSyncResumeAll) && !client.Snapshot().Status.GlobalPaused
	})
	tt.Frame()

	if err := tt.Click("1 conflict"); err != nil {
		t.Fatalf("click conflict badge: %v", err)
	}
	if !slices.Equal(openedTabs, []int{TabConflicts}) {
		t.Fatalf("openedTabs = %v, want [%d]", openedTabs, TabConflicts)
	}
	if u := tt.Untracked(); len(u) > 0 {
		t.Fatalf("untracked signal reads: %v", u)
	}
	if srv.shutdownSeen.Load() {
		t.Fatalf("UI unexpectedly sent daemon.shutdown")
	}
}

func TestShellOverviewBannerAndActions(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	var (
		mu         sync.Mutex
		allowDial  bool
		mappingSt  = "syncing"
		mappingErr string
		srv        *mockIPCServer
		srvStarted = make(chan struct{}, 1)
	)

	client := ipcclient.New(ipcclient.Options{
		Endpoint:      "pipe://test-shell",
		NoAutostart:   true,
		ReconnectBase: 5 * time.Second,
		ReconnectMax:  5 * time.Second,
		Dial: func(ctx context.Context, endpoint string) (*ipc.Client, error) {
			mu.Lock()
			ok := allowDial
			mu.Unlock()
			if !ok {
				return nil, errors.New("syncd unavailable")
			}
			clientConn, serverConn := net.Pipe()
			s := startMockIPCServer(serverConn, func(req ipc.Request) (any, *ipc.RPCError) {
				mu.Lock()
				st := mappingSt
				mErr := mappingErr
				mu.Unlock()

				switch req.Method {
				case ipc.MethodDaemonSubscribe:
					return ipc.SubscribeResult{Subscribed: true}, nil
				case ipc.MethodDaemonStatus:
					return ipc.DaemonStatusResult{
						State:        st,
						Version:      "0.1.0",
						AccountCount: 1,
						MappingCount: 1,
					}, nil
				case ipc.MethodAccountList:
					return ipc.AccountListResult{
						Accounts: []ipc.AccountInfo{{
							ID:          "acc-1",
							Provider:    "drive",
							DisplayName: "Work Drive",
							Status:      "active",
							CreatedAt:   now,
							UpdatedAt:   now,
						}},
					}, nil
				case ipc.MethodMappingList:
					return ipc.MappingListResult{
						Mappings: []ipc.MappingInfo{{
							ID:         "map-1",
							AccountID:  "acc-1",
							LocalRoot:  "/local/docs",
							RemoteRoot: "Docs",
							Mode:       "two_way",
							Status:     st,
							LastError:  mErr,
							CreatedAt:  now,
							UpdatedAt:  now,
						}},
					}, nil
				case ipc.MethodConflictList:
					return ipc.ConflictListResult{}, nil
				case ipc.MethodActivityList:
					return ipc.ActivityListResult{
						Activities: []ipc.ActivityInfo{{
							ID:        1,
							MappingID: "map-1",
							RelPath:   "notes.md",
							Kind:      "upload",
							Message:   "Uploaded notes.md",
							CreatedAt: now,
						}},
					}, nil
				case ipc.MethodSyncTriggerScan:
					return map[string]any{"ok": true}, nil
				case ipc.MethodSyncRetryAll:
					return map[string]any{"ok": true}, nil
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
	t.Cleanup(func() {
		_ = client.Close()
	})

	vs := newViewState(client, Options{Version: "0.1.0"})

	var uiCtx *ui.Context
	root := mainView(vs)
	tt := ui.NewTester(func() {
		uiCtx = ui.Current()
		root()
	}, 980, 680)
	t.Cleanup(tt.Close)

	var postedCount atomic.Int64
	unsub := client.Subscribe(func(snap ipcclient.Snapshot) {
		uiCtx.Post(func() {
			vs.applySnapshot(snap)
		})
		postedCount.Add(1)
	})
	t.Cleanup(unsub)

	if !tt.HasText("Disconnected from syncd") {
		t.Fatalf("expected disconnected banner initially; texts=%v", tt.Texts())
	}

	mu.Lock()
	allowDial = true
	mu.Unlock()
	if err := tt.Click("Reconnect"); err != nil {
		t.Fatalf("click Reconnect: %v", err)
	}
	waitSignal(t, srvStarted, "mock server after Reconnect")
	waitUntil(t, 2*time.Second, "client connected", client.Connected)

	mu.Lock()
	s := srv
	mu.Unlock()
	beforeTransfer := postedCount.Load()
	if err := s.notify(ipc.EventTransferProgress, ipc.TransferProgressEvent{
		MappingID: "map-1",
		Transfers: []ipc.TransferProgressItem{{
			MappingID:        "map-1",
			RelPath:          "video.mp4",
			Direction:        "download",
			BytesTransferred: 2048,
			TotalBytes:       8192,
			BytesPerSec:      4096,
			ETASeconds:       1.5,
			UpdatedAt:        now,
		}},
		OccurredAt: now,
	}); err != nil {
		t.Fatalf("notify transfer_progress: %v", err)
	}
	waitUntil(t, 2*time.Second, "transfer hydrated and posted", func() bool {
		return postedCount.Load() > beforeTransfer && len(client.Snapshot().ActiveTransfers) == 1
	})
	tt.Frame()

	for _, want := range []string{"Syncing", "video.mp4", "Uploaded notes.md"} {
		if !tt.HasText(want) {
			t.Fatalf("expected %q in overview; texts=%v", want, tt.Texts())
		}
	}

	if err := tt.Click("Scan Now"); err != nil {
		t.Fatalf("click Scan Now: %v", err)
	}
	waitUntil(t, 2*time.Second, "sync.trigger_scan RPC", func() bool {
		return s.hasMethod(ipc.MethodSyncTriggerScan)
	})

	mu.Lock()
	mappingSt = "degraded"
	mappingErr = "rate limited"
	mu.Unlock()
	beforeDegraded := postedCount.Load()
	if err := s.notify(ipc.EventStateChanged, ipc.StateChangedEvent{
		MappingID:  "map-1",
		State:      "degraded",
		Error:      "rate limited",
		OccurredAt: now,
	}); err != nil {
		t.Fatalf("notify state_changed degraded: %v", err)
	}
	waitUntil(t, 2*time.Second, "degraded state snapshot posted", func() bool {
		return postedCount.Load() > beforeDegraded && client.Snapshot().Status.State == "degraded"
	})
	tt.Frame()
	if !strings.Contains(strings.Join(tt.Texts(), " "), "rate limited") {
		t.Fatalf("expected mapping error text in overview; texts=%v", tt.Texts())
	}

	if err := tt.Click("Retry Errors"); err != nil {
		t.Fatalf("click Retry Errors: %v", err)
	}
	waitUntil(t, 2*time.Second, "sync.retry_all RPC", func() bool {
		return s.hasMethod(ipc.MethodSyncRetryAll)
	})
	tt.Frame()

	if u := tt.Untracked(); len(u) > 0 {
		t.Fatalf("untracked signal reads: %v", u)
	}
	if s.shutdownSeen.Load() {
		t.Fatalf("UI unexpectedly sent daemon.shutdown")
	}
	if !strings.Contains(strings.Join(tt.Texts(), " "), "rate limited") {
		t.Fatalf("expected mapping error text in overview after Retry Errors; texts=%v", tt.Texts())
	}
}

func TestEffectiveStateAndTrayMenuRetryForOffline(t *testing.T) {
	if got := effectiveState(ipcclient.Snapshot{
		Connected: false,
		Status:    ipc.DaemonStatusResult{State: "offline", GlobalPaused: true},
	}); got != "disconnected" {
		t.Fatalf("disconnected effectiveState = %q, want disconnected", got)
	}

	if got := effectiveState(ipcclient.Snapshot{
		Connected: true,
		Status:    ipc.DaemonStatusResult{State: "offline", GlobalPaused: true},
	}); got != "offline" {
		t.Fatalf("explicit state effectiveState = %q, want offline", got)
	}

	if got := effectiveState(ipcclient.Snapshot{
		Connected: true,
		Status:    ipc.DaemonStatusResult{State: "", GlobalPaused: true},
	}); got != "paused" {
		t.Fatalf("fallback paused effectiveState = %q, want paused", got)
	}

	client := ipcclient.New(ipcclient.Options{Endpoint: "tray-menu-test", NoAutostart: true})
	vs := newViewState(client, Options{Version: "test"})
	tc := &trayController{vs: vs}
	tc.menu = newTrayMenu(tc, nil, nil, nil)
	retryItem := tc.menu.ItemByID("retry")
	if retryItem == nil {
		t.Fatal("expected tray retry menu item")
	}

	for _, tcCase := range []struct {
		name      string
		connected bool
		state     string
		wantRetry bool
	}{
		{name: "idle", connected: true, state: "idle", wantRetry: false},
		{name: "degraded", connected: true, state: "degraded", wantRetry: true},
		{name: "offline", connected: true, state: "offline", wantRetry: true},
		{name: "offline_disconnected", connected: false, state: "offline", wantRetry: false},
	} {
		tc.syncMenu(ipcclient.Snapshot{
			Connected: tcCase.connected,
			Status:    ipc.DaemonStatusResult{State: tcCase.state},
		})
		if got := retryItem.IsEnabled(); got != tcCase.wantRetry {
			t.Fatalf("case %s: retryItem.IsEnabled() = %v, want %v", tcCase.name, got, tcCase.wantRetry)
		}
	}
}

func TestShellOverviewShowsRetryErrorsWhenOffline(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)

	clientConn, serverConn := net.Pipe()
	srv := startMockIPCServer(serverConn, func(req ipc.Request) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{
				State:        "offline",
				Version:      "0.1.0",
				AccountCount: 1,
				MappingCount: 1,
			}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{
				ID: "acc-1", Provider: "webdav", DisplayName: "DAV", Status: "active", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: []ipc.MappingInfo{{
				ID: "map-1", AccountID: "acc-1", LocalRoot: "/local/docs", RemoteRoot: "Docs",
				Mode: "two_way", Status: "offline", LastError: "dial tcp: lookup failed", CreatedAt: now, UpdatedAt: now,
			}}}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodSyncRetryAll:
			return map[string]any{"ok": true}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})
	t.Cleanup(srv.close)

	client := ipcclient.New(ipcclient.Options{
		Endpoint:    "pipe://test-shell-offline",
		NoAutostart: true,
		Dial: func(context.Context, string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	if err := client.Start(context.Background()); err != nil {
		t.Fatalf("client.Start: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	vs := newViewState(client, Options{Version: "0.1.0"})
	var uiCtx *ui.Context
	root := mainView(vs)
	tt := ui.NewTester(func() {
		uiCtx = ui.Current()
		root()
	}, 980, 680)
	t.Cleanup(tt.Close)

	unsub := client.Subscribe(func(snap ipcclient.Snapshot) {
		uiCtx.Post(func() {
			vs.applySnapshot(snap)
		})
	})
	t.Cleanup(unsub)

	waitUntil(t, 2*time.Second, "offline Retry Errors button visible", func() bool {
		tt.Frame()
		return tt.HasText("Retry Errors")
	})

	if err := tt.Click("Retry Errors"); err != nil {
		t.Fatalf("click Retry Errors when offline: %v", err)
	}
	waitUntil(t, 2*time.Second, "sync.retry_all called", func() bool {
		return srv.hasMethod(ipc.MethodSyncRetryAll)
	})

	if u := tt.Untracked(); len(u) > 0 {
		t.Fatalf("untracked signal reads: %v", u)
	}
}

func TestTrayMenuQuitAllEnablementAndConfirmation(t *testing.T) {
	t.Run("enablement", func(t *testing.T) {
		client := ipcclient.New(ipcclient.Options{Endpoint: "tray-quit-all-enable", NoAutostart: true})
		vs := newViewState(client, Options{Version: "test"})
		tc := &trayController{vs: vs}
		tc.menu = newTrayMenu(tc, nil, nil, nil)

		quitItem := tc.menu.ItemByID("quit")
		quitAllItem := tc.menu.ItemByID("quit_all")
		if quitItem == nil || quitAllItem == nil {
			t.Fatal("expected quit and quit_all tray menu items")
		}
		if quitAllItem.IsEnabled() {
			t.Fatal("quit_all should start disabled before syncMenu")
		}

		tc.syncMenu(ipcclient.Snapshot{Connected: false})
		if !quitItem.IsEnabled() {
			t.Fatal("quit should stay enabled when disconnected")
		}
		if quitAllItem.IsEnabled() {
			t.Fatal("quit_all should be disabled when disconnected")
		}

		tc.syncMenu(ipcclient.Snapshot{Connected: true})
		if !quitAllItem.IsEnabled() {
			t.Fatal("quit_all should be enabled when connected")
		}

		tc.syncMenu(ipcclient.Snapshot{Connected: false})
		if quitAllItem.IsEnabled() {
			t.Fatal("quit_all should be disabled again when disconnected")
		}
	})

	newConnectedController := func(
		t *testing.T,
		shutdownErr *ipc.RPCError,
		confirmFn func(parent *mygo.Window, title, message, detail, confirmLabel, cancelLabel string) (bool, error),
		onQuit func(),
	) (*trayController, *mockIPCServer) {
		t.Helper()
		clientConn, serverConn := net.Pipe()
		srv := startMockIPCServer(serverConn, func(req ipc.Request) (any, *ipc.RPCError) {
			switch req.Method {
			case ipc.MethodDaemonSubscribe:
				return ipc.SubscribeResult{Subscribed: true}, nil
			case ipc.MethodDaemonStatus:
				return ipc.DaemonStatusResult{State: "idle"}, nil
			case ipc.MethodAccountList:
				return ipc.AccountListResult{}, nil
			case ipc.MethodMappingList:
				return ipc.MappingListResult{}, nil
			case ipc.MethodConflictList:
				return ipc.ConflictListResult{}, nil
			case ipc.MethodActivityList:
				return ipc.ActivityListResult{}, nil
			case ipc.MethodDaemonShutdown:
				if shutdownErr != nil {
					return nil, shutdownErr
				}
				return ipc.ShutdownResult{Stopping: true}, nil
			default:
				return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
			}
		})
		t.Cleanup(srv.close)

		client := ipcclient.New(ipcclient.Options{
			Endpoint:    "pipe://test-quit-all-" + t.Name(),
			NoAutostart: true,
			Dial: func(context.Context, string) (*ipc.Client, error) {
				return ipc.NewClient(clientConn), nil
			},
		})
		if err := client.Start(context.Background()); err != nil {
			t.Fatalf("client.Start: %v", err)
		}
		t.Cleanup(func() { _ = client.Close() })
		waitUntil(t, 2*time.Second, "client connected", client.Connected)

		vs := newViewState(client, Options{
			Version:        "test",
			ConfirmQuitAll: confirmFn,
		})
		tc := &trayController{vs: vs}
		tc.menu = newTrayMenu(tc, nil, nil, onQuit)
		tc.syncMenu(client.Snapshot())
		return tc, srv
	}

	t.Run("cancel_does_not_shutdown_or_quit", func(t *testing.T) {
		var (
			confirmCalls atomic.Int32
			quitCalls    atomic.Int32
			mu           sync.Mutex
			gotTitle     string
			gotMsg       string
			gotDetail    string
			gotConfirm   string
			gotCancel    string
		)
		tc, srv := newConnectedController(t, nil, func(_ *mygo.Window, title, message, detail, confirmLabel, cancelLabel string) (bool, error) {
			mu.Lock()
			gotTitle = title
			gotMsg = message
			gotDetail = detail
			gotConfirm = confirmLabel
			gotCancel = cancelLabel
			mu.Unlock()
			confirmCalls.Add(1)
			return false, nil
		}, func() {
			quitCalls.Add(1)
		})

		item := tc.menu.ItemByID("quit_all")
		item.Click(item, nil)
		waitUntil(t, 2*time.Second, "first cancel confirmation", func() bool {
			return confirmCalls.Load() == 1 && !tc.quitAllPending.Load()
		})

		mu.Lock()
		if gotTitle != tr("app.name") || gotMsg != tr("tray.confirm_quit_all.title") || gotDetail != tr("tray.confirm_quit_all.body") || gotConfirm != tr("tray.confirm_quit_all.confirm") || gotCancel != tr("action.cancel") {
			mu.Unlock()
			t.Fatalf("unexpected dialog strings: title=%q msg=%q detail=%q confirm=%q cancel=%q", gotTitle, gotMsg, gotDetail, gotConfirm, gotCancel)
		}
		mu.Unlock()

		// Clicking again after cancellation must open confirmation again.
		item.Click(item, nil)
		waitUntil(t, 2*time.Second, "second cancel confirmation", func() bool {
			return confirmCalls.Load() == 2 && !tc.quitAllPending.Load()
		})

		if srv.shutdownSeen.Load() {
			t.Fatal("daemon.shutdown must not be sent when confirmation is canceled")
		}
		if quitCalls.Load() != 0 {
			t.Fatalf("onQuit called %d times, want 0", quitCalls.Load())
		}
	})

	t.Run("confirm_shuts_down_daemon_and_quits", func(t *testing.T) {
		var quitCalls atomic.Int32
		tc, srv := newConnectedController(t, nil, func(_ *mygo.Window, _, _, _, _, _ string) (bool, error) {
			return true, nil
		}, func() {
			quitCalls.Add(1)
		})

		item := tc.menu.ItemByID("quit_all")
		item.Click(item, nil)
		waitUntil(t, 2*time.Second, "quit called after shutdown", func() bool {
			return quitCalls.Load() == 1 && !tc.quitAllPending.Load()
		})
		if !srv.shutdownSeen.Load() {
			t.Fatal("expected daemon.shutdown to be sent after confirmation")
		}
	})

	t.Run("rpc_error_prevents_quit", func(t *testing.T) {
		var quitCalls atomic.Int32
		tc, srv := newConnectedController(t, &ipc.RPCError{Code: ipc.CodeInternalError, Message: "shutdown blocked"}, func(_ *mygo.Window, _, _, _, _, _ string) (bool, error) {
			return true, nil
		}, func() {
			quitCalls.Add(1)
		})

		item := tc.menu.ItemByID("quit_all")
		item.Click(item, nil)
		waitUntil(t, 2*time.Second, "failed shutdown completed", func() bool {
			return srv.hasMethod(ipc.MethodDaemonShutdown) && !tc.quitAllPending.Load()
		})
		if quitCalls.Load() != 0 {
			t.Fatalf("onQuit must not be called when daemon.shutdown returns RPC error; got %d", quitCalls.Load())
		}
	})

	t.Run("disconnected_still_quits_after_confirm", func(t *testing.T) {
		client := ipcclient.New(ipcclient.Options{Endpoint: "pipe://disconnected", NoAutostart: true})
		var quitCalls atomic.Int32
		vs := newViewState(client, Options{
			Version: "test",
			ConfirmQuitAll: func(_ *mygo.Window, _, _, _, _, _ string) (bool, error) {
				return true, nil
			},
		})
		tc := &trayController{vs: vs}
		tc.menu = newTrayMenu(tc, nil, nil, func() {
			quitCalls.Add(1)
		})

		item := tc.menu.ItemByID("quit_all")
		item.Click(item, nil)
		waitUntil(t, 2*time.Second, "onQuit called when client disconnected", func() bool {
			return quitCalls.Load() == 1 && !tc.quitAllPending.Load()
		})
	})

	t.Run("reentrancy_guarded_while_confirm_open", func(t *testing.T) {
		var (
			confirmCalls atomic.Int32
			quitCalls    atomic.Int32
			entered      = make(chan struct{})
			release      = make(chan struct{})
		)
		tc, srv := newConnectedController(t, nil, func(_ *mygo.Window, _, _, _, _, _ string) (bool, error) {
			if confirmCalls.Add(1) == 1 {
				close(entered)
			}
			<-release
			return true, nil
		}, func() {
			quitCalls.Add(1)
		})

		item := tc.menu.ItemByID("quit_all")
		item.Click(item, nil)
		<-entered
		item.Click(item, nil)
		close(release)

		waitUntil(t, 2*time.Second, "single confirmation finished", func() bool {
			return quitCalls.Load() == 1 && !tc.quitAllPending.Load()
		})
		if confirmCalls.Load() != 1 {
			t.Fatalf("confirmCalls = %d, want 1", confirmCalls.Load())
		}
		if !srv.shutdownSeen.Load() {
			t.Fatal("expected daemon.shutdown after guarded confirmation")
		}
	})
}
