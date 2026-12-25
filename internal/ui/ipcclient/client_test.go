package ipcclient

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"insync-alt/pkg/ipc"
)

type mockConnServer struct {
	codec   *ipc.Codec
	done    chan struct{}
	handler func(req ipc.Request, codec *ipc.Codec) (any, *ipc.RPCError)

	mu            sync.Mutex
	methodsCalled []string
	shutdownSeen  atomic.Bool
}

func startMockConnServer(conn net.Conn, handler func(req ipc.Request, codec *ipc.Codec) (any, *ipc.RPCError)) *mockConnServer {
	s := &mockConnServer{
		codec:   ipc.NewCodec(conn),
		done:    make(chan struct{}),
		handler: handler,
	}
	go s.serve()
	return s
}

func (s *mockConnServer) serve() {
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

		res, rpcErr := s.handler(req, s.codec)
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

func (s *mockConnServer) notify(method string, payload any) error {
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

func (s *mockConnServer) methods() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.methodsCalled)
}

func (s *mockConnServer) close() {
	_ = s.codec.Close()
	<-s.done
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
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

func TestSubscribeBeforeHydrateReplaysBufferedEvents(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	acctListEntered := make(chan struct{})
	releaseAcctList := make(chan struct{})

	now := time.Now().UTC().Truncate(time.Second)
	existingActivity := ipc.ActivityInfo{
		ID:        10,
		MappingID: "map-1",
		RelPath:   "existing.txt",
		Kind:      "upload",
		Message:   "uploaded existing.txt",
		CreatedAt: now,
	}
	bufferedActivity := ipc.ActivityInfo{
		ID:        11,
		MappingID: "map-1",
		RelPath:   "buffered.txt",
		Kind:      "upload",
		Message:   "uploaded buffered.txt",
		CreatedAt: now.Add(time.Second),
	}
	bufferedConflict := ipc.ConflictInfo{
		ID:        "conf-buffered",
		MappingID: "map-1",
		RelPath:   "conflict.txt",
		Kind:      "modify_modify",
		Status:    "pending",
		CreatedAt: now.Add(time.Second),
	}

	srv := startMockConnServer(serverConn, func(req ipc.Request, _ *ipc.Codec) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{
				State:   "idle",
				Version: "1.0.0",
			}, nil
		case ipc.MethodAccountList:
			close(acctListEntered)
			<-releaseAcctList
			return ipc.AccountListResult{
				Accounts: []ipc.AccountInfo{{ID: "acct-1", Provider: "webdav", DisplayName: "DAV", Status: "active"}},
			}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{
				Mappings: []ipc.MappingInfo{{ID: "map-1", AccountID: "acct-1", Status: "idle"}},
			}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{Conflicts: nil}, nil
		case ipc.MethodActivityList:
			// Include bufferedActivity in the snapshot too, verifying dedup by ID.
			return ipc.ActivityListResult{Activities: []ipc.ActivityInfo{bufferedActivity, existingActivity}}, nil
		default:
			return struct{}{}, nil
		}
	})
	defer srv.close()

	c := New(Options{
		Endpoint:    "pipe-test",
		NoAutostart: true,
		Dial: func(ctx context.Context, _ string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})

	startErr := make(chan error, 1)
	go func() {
		startErr <- c.Start(context.Background())
	}()

	select {
	case <-acctListEntered:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for account.list")
	}

	if err := srv.notify(ipc.EventActivityAdded, ipc.ActivityAddedEvent{
		MappingID:  "map-1",
		Activity:   bufferedActivity,
		OccurredAt: now.Add(time.Second),
	}); err != nil {
		t.Fatalf("notify activity failed: %v", err)
	}
	if err := srv.notify(ipc.EventConflictDetected, ipc.ConflictEvent{
		MappingID:  "map-1",
		Conflict:   bufferedConflict,
		OccurredAt: now.Add(time.Second),
	}); err != nil {
		t.Fatalf("notify conflict failed: %v", err)
	}

	// Give client reader loop a moment to receive notifications before releasing account.list.
	time.Sleep(25 * time.Millisecond)
	close(releaseAcctList)

	if err := <-startErr; err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	methods := srv.methods()
	subIdx := slices.Index(methods, ipc.MethodDaemonSubscribe)
	statusIdx := slices.Index(methods, ipc.MethodDaemonStatus)
	if subIdx < 0 || statusIdx < 0 || subIdx > statusIdx {
		t.Fatalf("expected daemon.subscribe before daemon.status, got order: %v", methods)
	}

	snap := c.Snapshot()
	if !snap.Connected {
		t.Fatal("expected Connected=true")
	}
	if len(snap.Activities) != 2 {
		t.Fatalf("expected 2 deduplicated activities, got %d: %+v", len(snap.Activities), snap.Activities)
	}
	if snap.Activities[0].ID != 11 || snap.Activities[1].ID != 10 {
		t.Fatalf("unexpected activity order/IDs: %+v", snap.Activities)
	}
	if len(snap.Conflicts) != 1 || snap.Conflicts[0].ID != "conf-buffered" {
		t.Fatalf("expected buffered conflict in snapshot, got %+v", snap.Conflicts)
	}
	if snap.PendingConflictCount() != 1 || snap.Status.PendingConflicts != 1 {
		t.Fatalf("expected pending conflict count 1, got count=%d status=%d", snap.PendingConflictCount(), snap.Status.PendingConflicts)
	}
}

func TestReconnectBackoffAndFullRehydration(t *testing.T) {
	var attempt atomic.Int32
	var mu sync.Mutex
	var dialTimes []time.Time
	var servers []*mockConnServer
	var firstSrv *mockConnServer

	c := New(Options{
		Endpoint:      "reconnect-test",
		NoAutostart:   true,
		ReconnectBase: 20 * time.Millisecond,
		ReconnectMax:  80 * time.Millisecond,
		Dial: func(ctx context.Context, _ string) (*ipc.Client, error) {
			n := attempt.Add(1)
			mu.Lock()
			dialTimes = append(dialTimes, time.Now())
			mu.Unlock()

			// Fail attempt 2 and 3 to exercise exponential backoff before attempt 4 succeeds.
			if n == 2 || n == 3 {
				return nil, errors.New("temporary dial failure")
			}

			clientConn, serverConn := net.Pipe()
			gen := int(n)
			srv := startMockConnServer(serverConn, func(req ipc.Request, _ *ipc.Codec) (any, *ipc.RPCError) {
				switch req.Method {
				case ipc.MethodDaemonSubscribe:
					return ipc.SubscribeResult{Subscribed: true}, nil
				case ipc.MethodDaemonStatus:
					ver := "v1"
					if gen >= 4 {
						ver = "v2"
					}
					return ipc.DaemonStatusResult{State: "idle", Version: ver}, nil
				case ipc.MethodAccountList:
					id := "acct-v1"
					if gen >= 4 {
						id = "acct-v2"
					}
					return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{ID: id, Provider: "webdav", Status: "active"}}}, nil
				case ipc.MethodMappingList:
					id := "map-v1"
					if gen >= 4 {
						id = "map-v2"
					}
					return ipc.MappingListResult{Mappings: []ipc.MappingInfo{{ID: id, AccountID: "acct", Status: "idle"}}}, nil
				case ipc.MethodConflictList:
					if gen >= 4 {
						return ipc.ConflictListResult{Conflicts: []ipc.ConflictInfo{{ID: "c-v2", Status: "pending"}}}, nil
					}
					return ipc.ConflictListResult{Conflicts: []ipc.ConflictInfo{{ID: "c-v1", Status: "pending"}}}, nil
				case ipc.MethodActivityList:
					actID := int64(1)
					if gen >= 4 {
						actID = 2
					}
					return ipc.ActivityListResult{Activities: []ipc.ActivityInfo{{ID: actID, Kind: "info", Message: "gen"}}}, nil
				default:
					return struct{}{}, nil
				}
			})
			mu.Lock()
			servers = append(servers, srv)
			if n == 1 {
				firstSrv = srv
			}
			mu.Unlock()
			return ipc.NewClient(clientConn), nil
		},
	})
	defer func() {
		_ = c.Close()
		mu.Lock()
		srvs := slices.Clone(servers)
		mu.Unlock()
		for _, s := range srvs {
			s.close()
		}
	}()

	var disconnectedSeen atomic.Bool
	unsub := c.Subscribe(func(s Snapshot) {
		if !s.Connected && s.Status.Version == "v1" {
			disconnectedSeen.Store(true)
		}
	})
	defer unsub()

	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if got := c.Snapshot().Status.Version; got != "v1" {
		t.Fatalf("expected initial version v1, got %q", got)
	}

	// Drop first server connection mid-stream.
	firstSrv.close()

	waitFor(t, 3*time.Second, "disconnect state", func() bool {
		return disconnectedSeen.Load()
	})
	waitFor(t, 3*time.Second, "reconnected v2 hydration", func() bool {
		s := c.Snapshot()
		return s.Connected && s.Status.Version == "v2"
	})

	snap := c.Snapshot()
	if len(snap.Accounts) != 1 || snap.Accounts[0].ID != "acct-v2" {
		t.Fatalf("expected fresh accounts, got %+v", snap.Accounts)
	}
	if len(snap.Mappings) != 1 || snap.Mappings[0].ID != "map-v2" {
		t.Fatalf("expected fresh mappings, got %+v", snap.Mappings)
	}
	if len(snap.Conflicts) != 1 || snap.Conflicts[0].ID != "c-v2" {
		t.Fatalf("expected fresh conflicts, got %+v", snap.Conflicts)
	}
	if len(snap.Activities) != 1 || snap.Activities[0].ID != 2 {
		t.Fatalf("expected fresh activities, got %+v", snap.Activities)
	}

	mu.Lock()
	times := slices.Clone(dialTimes)
	mu.Unlock()
	if len(times) < 4 {
		t.Fatalf("expected at least 4 dial attempts, got %d", len(times))
	}
	// Backoff between attempt 2->3 (~20ms ±20%) and 3->4 (~40ms ±20%).
	d23 := times[2].Sub(times[1])
	d34 := times[3].Sub(times[2])
	if d23 < 10*time.Millisecond {
		t.Fatalf("expected backoff delay between attempt 2 and 3, got %v", d23)
	}
	if d34 < 25*time.Millisecond {
		t.Fatalf("expected increased backoff delay between attempt 3 and 4, got %v", d34)
	}
}

func TestEventApplicationAndAggregateState(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	srv := startMockConnServer(serverConn, func(req ipc.Request, _ *ipc.Codec) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle"}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{
				Mappings: []ipc.MappingInfo{
					{ID: "m1", Status: "idle"},
					{ID: "m2", Status: "idle"},
				},
			}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		default:
			return struct{}{}, nil
		}
	})
	defer srv.close()

	c := New(Options{
		Endpoint:      "events-test",
		NoAutostart:   true,
		ActivityLimit: 3,
		Dial: func(ctx context.Context, _ string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	mustNotify := func(method string, payload any) {
		t.Helper()
		if err := srv.notify(method, payload); err != nil {
			t.Fatalf("notify %s failed: %v", method, err)
		}
	}
	waitState := func(want string) {
		t.Helper()
		waitFor(t, 2*time.Second, "state "+want, func() bool {
			return c.Snapshot().Status.State == want
		})
	}

	// Verify priority: syncing > scanning > degraded > offline > conflict > all paused > idle.
	mustNotify(ipc.EventStateChanged, ipc.StateChangedEvent{MappingID: "m1", State: "conflict"})
	waitState("conflict")

	mustNotify(ipc.EventStateChanged, ipc.StateChangedEvent{MappingID: "m2", State: "offline"})
	waitState("offline")

	mustNotify(ipc.EventStateChanged, ipc.StateChangedEvent{MappingID: "m1", State: "degraded"})
	waitState("degraded")

	mustNotify(ipc.EventStateChanged, ipc.StateChangedEvent{MappingID: "m2", State: "scanning"})
	waitState("scanning")

	mustNotify(ipc.EventStateChanged, ipc.StateChangedEvent{MappingID: "m1", State: "syncing"})
	waitState("syncing")

	mustNotify(ipc.EventStateChanged, ipc.StateChangedEvent{MappingID: "m1", State: "paused"})
	mustNotify(ipc.EventStateChanged, ipc.StateChangedEvent{MappingID: "m2", State: "paused"})
	waitState("paused")

	// Global state_changed event updates Status.State and GlobalPaused.
	mustNotify(ipc.EventStateChanged, ipc.StateChangedEvent{MappingID: "", State: "idle"})
	waitFor(t, 2*time.Second, "global idle state", func() bool {
		s := c.Snapshot()
		return s.Status.State == "idle" && !s.Status.GlobalPaused
	})

	// Transfer progress replaces active transfer list.
	mustNotify(ipc.EventTransferProgress, ipc.TransferProgressEvent{
		MappingID: "m1",
		Transfers: []ipc.TransferProgressItem{
			{MappingID: "m1", RelPath: "a.bin", Direction: "upload", BytesTransferred: 50, TotalBytes: 100},
		},
	})
	waitFor(t, 2*time.Second, "transfer progress", func() bool {
		s := c.Snapshot()
		return len(s.ActiveTransfers) == 1 && s.ActiveTransfers[0].BytesTransferred == 50
	})

	// Conflict detected & resolved update Conflicts and PendingConflicts.
	mustNotify(ipc.EventConflictDetected, ipc.ConflictEvent{
		MappingID: "m1",
		Conflict:  ipc.ConflictInfo{ID: "c1", MappingID: "m1", RelPath: "doc.txt", Status: "pending"},
	})
	mustNotify(ipc.EventConflictDetected, ipc.ConflictEvent{
		MappingID: "m1",
		Conflict:  ipc.ConflictInfo{ID: "c2", MappingID: "m1", RelPath: "doc2.txt", Status: "pending"},
	})
	waitFor(t, 2*time.Second, "2 pending conflicts", func() bool {
		s := c.Snapshot()
		return s.PendingConflictCount() == 2 && s.Status.PendingConflicts == 2
	})

	mustNotify(ipc.EventConflictResolved, ipc.ConflictEvent{
		MappingID: "m1",
		Conflict:  ipc.ConflictInfo{ID: "c1", MappingID: "m1", RelPath: "doc.txt", Status: "resolved", Resolution: "keep_both"},
	})
	waitFor(t, 2*time.Second, "1 pending conflict", func() bool {
		s := c.Snapshot()
		return s.PendingConflictCount() == 1 && s.Status.PendingConflicts == 1 && len(s.Conflicts) == 2
	})

	// Activity deduplication by ID and cap at ActivityLimit (3).
	for _, id := range []int64{1, 2, 2, 3, 4} {
		mustNotify(ipc.EventActivityAdded, ipc.ActivityAddedEvent{
			MappingID: "m1",
			Activity:  ipc.ActivityInfo{ID: id, MappingID: "m1", Kind: "info", Message: "msg"},
		})
	}
	waitFor(t, 2*time.Second, "capped activities", func() bool {
		acts := c.Snapshot().Activities
		return len(acts) == 3 && acts[0].ID == 4 && acts[1].ID == 3 && acts[2].ID == 2
	})

	// Verify Clone deep-copies slices so mutating snapshot doesn't corrupt client state.
	cloned := c.Snapshot()
	cloned.Activities[0].Message = "mutated"
	cloned.Conflicts[0].Status = "mutated"
	cloned.Mappings[0].Status = "mutated"
	cloned.ActiveTransfers[0].BytesTransferred = 999
	fresh := c.Snapshot()
	if fresh.Activities[0].Message == "mutated" ||
		fresh.Conflicts[0].Status == "mutated" ||
		fresh.Mappings[0].Status == "mutated" ||
		fresh.ActiveTransfers[0].BytesTransferred == 999 {
		t.Fatal("Snapshot.Clone failed to deep copy slices")
	}

	// Verify aggregateDaemonState with no mappings and GlobalPaused.
	if got := aggregateDaemonState(true, nil); got != "paused" {
		t.Fatalf("expected paused for empty mappings with GlobalPaused=true, got %q", got)
	}
	if got := aggregateDaemonState(false, nil); got != "idle" {
		t.Fatalf("expected idle for empty mappings with GlobalPaused=false, got %q", got)
	}
}

func TestMutatingRPCsRefreshSnapshotAndCloseKeepsDaemonAlive(t *testing.T) {
	var mu sync.Mutex
	globalPaused := false
	defaultPolicy := "queue"
	accounts := []ipc.AccountInfo{}
	mappings := []ipc.MappingInfo{}
	conflicts := []ipc.ConflictInfo{
		{ID: "c-1", MappingID: "m-1", RelPath: "x.txt", Status: "pending"},
	}

	clientConn, serverConn := net.Pipe()
	srv := startMockConnServer(serverConn, func(req ipc.Request, _ *ipc.Codec) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{
				State:                 aggregateDaemonState(globalPaused, mappings),
				GlobalPaused:          globalPaused,
				DefaultConflictPolicy: defaultPolicy,
			}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: slices.Clone(accounts)}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: slices.Clone(mappings)}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{Conflicts: slices.Clone(conflicts)}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		case ipc.MethodAccountAddWebDAV:
			acct := ipc.AccountInfo{ID: "acct-dav", Provider: "webdav", DisplayName: "MyDAV", Status: "active"}
			accounts = append(accounts, acct)
			return ipc.AddWebDAVResult{Account: acct}, nil
		case ipc.MethodMappingCreate:
			var p ipc.MappingCreateParams
			_ = json.Unmarshal(req.Params, &p)
			m := ipc.MappingInfo{ID: "m-1", AccountID: p.AccountID, LocalRoot: p.LocalRoot, RemoteRoot: p.RemoteRoot, Mode: p.Mode, Status: "idle"}
			mappings = append(mappings, m)
			return m, nil
		case ipc.MethodSyncPauseAll:
			globalPaused = true
			for i := range mappings {
				mappings[i].Paused = true
			}
			return struct{}{}, nil
		case ipc.MethodSyncResumeAll:
			globalPaused = false
			for i := range mappings {
				mappings[i].Paused = false
			}
			return struct{}{}, nil
		case ipc.MethodConflictResolve:
			var p ipc.ConflictResolveParams
			_ = json.Unmarshal(req.Params, &p)
			conflicts[0].Status = "resolved"
			conflicts[0].Resolution = p.Resolution
			return conflicts[0], nil
		case ipc.MethodConflictSetPolicy:
			var p ipc.ConflictSetPolicyParams
			_ = json.Unmarshal(req.Params, &p)
			defaultPolicy = p.Policy
			return p, nil
		default:
			return struct{}{}, nil
		}
	})
	defer srv.close()

	c := New(Options{
		Endpoint:    "mutating-test",
		NoAutostart: true,
		Dial: func(ctx context.Context, _ string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	if _, err := c.AddWebDAV(ctx, ipc.AddWebDAVParams{URL: "https://dav.example", DisplayName: "MyDAV"}); err != nil {
		t.Fatalf("AddWebDAV failed: %v", err)
	}
	if len(c.Snapshot().Accounts) != 1 {
		t.Fatalf("expected snapshot to reflect added account, got %+v", c.Snapshot().Accounts)
	}

	if _, err := c.CreateMapping(ctx, ipc.MappingCreateParams{AccountID: "acct-dav", LocalRoot: "/tmp", RemoteRoot: "/", Mode: "two_way"}); err != nil {
		t.Fatalf("CreateMapping failed: %v", err)
	}
	if len(c.Snapshot().Mappings) != 1 {
		t.Fatalf("expected snapshot to reflect created mapping, got %+v", c.Snapshot().Mappings)
	}

	if err := c.PauseAll(ctx); err != nil {
		t.Fatalf("PauseAll failed: %v", err)
	}
	if !c.Snapshot().Status.GlobalPaused || c.Snapshot().Status.State != "paused" {
		t.Fatalf("expected paused snapshot after PauseAll, got %+v", c.Snapshot().Status)
	}

	if err := c.ResumeAll(ctx); err != nil {
		t.Fatalf("ResumeAll failed: %v", err)
	}
	if c.Snapshot().Status.GlobalPaused || c.Snapshot().Status.State != "idle" {
		t.Fatalf("expected idle snapshot after ResumeAll, got %+v", c.Snapshot().Status)
	}

	if _, err := c.ResolveConflict(ctx, "c-1", "keep_both"); err != nil {
		t.Fatalf("ResolveConflict failed: %v", err)
	}
	if c.Snapshot().PendingConflictCount() != 0 {
		t.Fatalf("expected 0 pending conflicts after ResolveConflict, got %+v", c.Snapshot().Conflicts)
	}

	if _, err := c.SetConflictPolicy(ctx, "", "auto_rename"); err != nil {
		t.Fatalf("SetConflictPolicy failed: %v", err)
	}
	if c.Snapshot().Status.DefaultConflictPolicy != "auto_rename" {
		t.Fatalf("expected auto_rename policy in snapshot, got %q", c.Snapshot().Status.DefaultConflictPolicy)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if srv.shutdownSeen.Load() {
		t.Fatal("Client.Close must NEVER send daemon.shutdown")
	}

	// Verify idempotent Close and ErrDisconnected on Call after close.
	if err := c.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
	if err := c.Call(ctx, ipc.MethodDaemonPing, nil, nil); !errors.Is(err, ErrDisconnected) {
		t.Fatalf("expected ErrDisconnected after Close, got %v", err)
	}
}

func TestContextCancelDisconnectsCleanly(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	srv := startMockConnServer(serverConn, func(req ipc.Request, _ *ipc.Codec) (any, *ipc.RPCError) {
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
		default:
			return struct{}{}, nil
		}
	})
	defer srv.close()

	c := New(Options{
		Endpoint:    "cancel-test",
		NoAutostart: true,
		Dial: func(ctx context.Context, _ string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if !c.Connected() {
		t.Fatal("expected connected before cancel")
	}

	cancel()
	waitFor(t, 2*time.Second, "disconnect after ctx cancel", func() bool {
		return !c.Connected()
	})
	if err := c.Close(); err != nil {
		t.Fatalf("Close after cancel failed: %v", err)
	}
}

func TestOutOfOrderNotificationsDropped(t *testing.T) {
	c := New(Options{Endpoint: "order-test", NoAutostart: true})
	var mu sync.Mutex
	var got []Snapshot
	unsub := c.Subscribe(func(s Snapshot) {
		mu.Lock()
		got = append(got, s)
		mu.Unlock()
	})
	defer unsub()

	newer := Snapshot{Connected: false, LastError: "closed"}
	stale := Snapshot{Connected: true, LastError: ""}
	latest := Snapshot{Connected: true, Status: ipc.DaemonStatusResult{Version: "v2"}}

	c.notify(2, newer)
	c.notify(1, stale)
	c.notify(2, stale)
	c.notify(3, latest)

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 2 {
		t.Fatalf("expected 2 delivered snapshots (seq 2 and 3), got %d: %+v", len(got), got)
	}
	if got[0].Connected || got[0].LastError != "closed" {
		t.Fatalf("expected first snapshot seq=2 closed, got %+v", got[0])
	}
	if !got[1].Connected || got[1].Status.Version != "v2" {
		t.Fatalf("expected second snapshot seq=3 v2, got %+v", got[1])
	}
}

func TestRefreshBuffersAndReplaysConcurrentEvents(t *testing.T) {
	var refreshPhase atomic.Int32
	refreshAcctEntered := make(chan struct{}, 4)
	releaseRefreshAcct := make(chan struct{})
	failRefreshEntered := make(chan struct{}, 4)
	releaseFailRefresh := make(chan struct{})

	clientConn, serverConn := net.Pipe()
	srv := startMockConnServer(serverConn, func(req ipc.Request, _ *ipc.Codec) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle"}, nil
		case ipc.MethodAccountList:
			switch refreshPhase.Load() {
			case 1:
				refreshAcctEntered <- struct{}{}
				<-releaseRefreshAcct
			case 2:
				failRefreshEntered <- struct{}{}
				<-releaseFailRefresh
				return nil, &ipc.RPCError{Code: ipc.CodeInternalError, Message: "refresh boom"}
			}
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{ID: "a1", Status: "active"}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{
				Mappings: []ipc.MappingInfo{{ID: "m1", AccountID: "a1", Status: "idle"}},
			}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		default:
			return struct{}{}, nil
		}
	})
	defer srv.close()

	c := New(Options{
		Endpoint:    "refresh-buffer-test",
		NoAutostart: true,
		Dial: func(ctx context.Context, _ string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer func() { _ = c.Close() }()

	// Phase 1: successful Refresh must preserve events emitted mid-refresh.
	refreshPhase.Store(1)
	refreshErr := make(chan error, 1)
	go func() {
		refreshErr <- c.Refresh(ctx)
	}()

	select {
	case <-refreshAcctEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Refresh account.list")
	}

	if err := srv.notify(ipc.EventStateChanged, ipc.StateChangedEvent{MappingID: "m1", State: "syncing"}); err != nil {
		t.Fatalf("notify state_changed failed: %v", err)
	}
	if err := srv.notify(ipc.EventTransferProgress, ipc.TransferProgressEvent{
		MappingID: "m1",
		Transfers: []ipc.TransferProgressItem{
			{MappingID: "m1", RelPath: "a.bin", Direction: "upload", BytesTransferred: 42, TotalBytes: 100},
		},
	}); err != nil {
		t.Fatalf("notify transfer_progress failed: %v", err)
	}
	if err := srv.notify(ipc.EventConflictDetected, ipc.ConflictEvent{
		MappingID: "m1",
		Conflict:  ipc.ConflictInfo{ID: "c-mid", MappingID: "m1", RelPath: "c.txt", Status: "pending"},
	}); err != nil {
		t.Fatalf("notify conflict_detected failed: %v", err)
	}
	if err := srv.notify(ipc.EventActivityAdded, ipc.ActivityAddedEvent{
		MappingID: "m1",
		Activity:  ipc.ActivityInfo{ID: 99, MappingID: "m1", Kind: "upload", Message: "mid-refresh"},
	}); err != nil {
		t.Fatalf("notify activity_added failed: %v", err)
	}

	// Wait until runPump has buffered all 4 events before releasing Refresh.
	waitFor(t, 2*time.Second, "4 buffered events during Refresh", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.pump != nil && len(c.pump.buffered) == 4
	})
	close(releaseRefreshAcct)

	if err := <-refreshErr; err != nil {
		t.Fatalf("Refresh failed: %v", err)
	}

	snap := c.Snapshot()
	if len(snap.Mappings) != 1 || snap.Mappings[0].Status != "syncing" || snap.Status.State != "syncing" {
		t.Fatalf("expected replayed syncing state, got mappings=%+v status=%+v", snap.Mappings, snap.Status)
	}
	if len(snap.ActiveTransfers) != 1 || snap.ActiveTransfers[0].BytesTransferred != 42 {
		t.Fatalf("expected replayed transfer progress, got %+v", snap.ActiveTransfers)
	}
	if snap.PendingConflictCount() != 1 || snap.Conflicts[0].ID != "c-mid" {
		t.Fatalf("expected replayed conflict c-mid, got %+v", snap.Conflicts)
	}
	if len(snap.Activities) != 1 || snap.Activities[0].ID != 99 {
		t.Fatalf("expected replayed activity 99, got %+v", snap.Activities)
	}

	// Phase 2: failed Refresh must replay buffered events and restore live mode.
	refreshPhase.Store(2)
	failErr := make(chan error, 1)
	go func() {
		failErr <- c.Refresh(ctx)
	}()

	select {
	case <-failRefreshEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for failing Refresh account.list")
	}

	if err := srv.notify(ipc.EventActivityAdded, ipc.ActivityAddedEvent{
		MappingID: "m1",
		Activity:  ipc.ActivityInfo{ID: 100, MappingID: "m1", Kind: "info", Message: "during-failed-refresh"},
	}); err != nil {
		t.Fatalf("notify activity 100 failed: %v", err)
	}
	waitFor(t, 2*time.Second, "buffered event during failed Refresh", func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.pump != nil && len(c.pump.buffered) == 1
	})
	close(releaseFailRefresh)

	if err := <-failErr; err == nil {
		t.Fatal("expected error from failing Refresh")
	}
	waitFor(t, 2*time.Second, "activity 100 replayed after failed Refresh", func() bool {
		acts := c.Snapshot().Activities
		return len(acts) >= 1 && acts[0].ID == 100
	})

	// Confirm live mode was restored after failed Refresh.
	if err := srv.notify(ipc.EventActivityAdded, ipc.ActivityAddedEvent{
		MappingID: "m1",
		Activity:  ipc.ActivityInfo{ID: 101, MappingID: "m1", Kind: "info", Message: "after-failed-refresh"},
	}); err != nil {
		t.Fatalf("notify activity 101 failed: %v", err)
	}
	waitFor(t, 2*time.Second, "live activity 101 after failed Refresh", func() bool {
		acts := c.Snapshot().Activities
		return len(acts) >= 1 && acts[0].ID == 101
	})
}

func TestConcurrentStartCloseNoRace(t *testing.T) {
	for i := 0; i < 40; i++ {
		var srvMu sync.Mutex
		var srv *mockConnServer

		c := New(Options{
			Endpoint:      "race-start-close",
			NoAutostart:   true,
			ReconnectBase: 10 * time.Millisecond,
			ReconnectMax:  20 * time.Millisecond,
			Dial: func(ctx context.Context, _ string) (*ipc.Client, error) {
				if i%3 == 0 {
					time.Sleep(time.Duration(i%5) * time.Millisecond)
				}
				clientConn, serverConn := net.Pipe()
				s := startMockConnServer(serverConn, func(req ipc.Request, _ *ipc.Codec) (any, *ipc.RPCError) {
					switch req.Method {
					case ipc.MethodDaemonSubscribe:
						return ipc.SubscribeResult{Subscribed: true}, nil
					case ipc.MethodDaemonStatus:
						if i%3 == 1 {
							time.Sleep(time.Millisecond)
						}
						return ipc.DaemonStatusResult{State: "idle"}, nil
					case ipc.MethodAccountList:
						return ipc.AccountListResult{}, nil
					case ipc.MethodMappingList:
						return ipc.MappingListResult{}, nil
					case ipc.MethodConflictList:
						return ipc.ConflictListResult{}, nil
					case ipc.MethodActivityList:
						return ipc.ActivityListResult{}, nil
					default:
						return struct{}{}, nil
					}
				})
				srvMu.Lock()
				srv = s
				srvMu.Unlock()
				return ipc.NewClient(clientConn), nil
			},
		})

		startDone := make(chan struct{})
		closeDone := make(chan struct{})
		go func() {
			defer close(startDone)
			_ = c.Start(context.Background())
		}()
		go func() {
			defer close(closeDone)
			if i%4 == 0 {
				time.Sleep(time.Millisecond)
			}
			_ = c.Close()
		}()

		<-startDone
		<-closeDone
		if c.Connected() {
			t.Fatalf("iteration %d: expected Connected=false after concurrent Start/Close", i)
		}
		srvMu.Lock()
		s := srv
		srvMu.Unlock()
		if s != nil {
			s.close()
		}
	}
}

func TestState_PerMappingNonPausedEventClearsGlobalPaused(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	clientConn, serverConn := net.Pipe()
	srv := startMockConnServer(serverConn, func(req ipc.Request, _ *ipc.Codec) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{
				State:        "paused",
				GlobalPaused: true,
				MappingCount: 1,
				AccountCount: 1,
			}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{Accounts: []ipc.AccountInfo{{ID: "a1", Provider: "webdav", Status: "active"}}}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{Mappings: []ipc.MappingInfo{{
				ID:        "m1",
				AccountID: "a1",
				LocalRoot: "/tmp/sync",
				Mode:      "two_way",
				Paused:    true,
				Status:    "paused",
				CreatedAt: now,
				UpdatedAt: now,
			}}}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		default:
			return struct{}{}, nil
		}
	})
	defer srv.close()

	c := New(Options{
		Endpoint:    "state-global-paused-clear",
		NoAutostart: true,
		Dial: func(context.Context, string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	defer func() { _ = c.Close() }()

	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	initSnap := c.Snapshot()
	if !initSnap.Status.GlobalPaused || initSnap.Status.State != "paused" {
		t.Fatalf("initial snap GlobalPaused=%v State=%q, want true/paused", initSnap.Status.GlobalPaused, initSnap.Status.State)
	}

	// Resuming mapping m1 via per-mapping event must clear GlobalPaused and update aggregated State.
	if err := srv.notify(ipc.EventStateChanged, ipc.StateChangedEvent{
		MappingID:  "m1",
		State:      "idle",
		OccurredAt: now,
	}); err != nil {
		t.Fatalf("notify m1 idle: %v", err)
	}
	waitFor(t, 2*time.Second, "GlobalPaused cleared on idle mapping event", func() bool {
		s := c.Snapshot()
		return !s.Status.GlobalPaused && s.Status.State == "idle" && len(s.Mappings) == 1 && !s.Mappings[0].Paused
	})

	// Global pause event sets GlobalPaused, then an active degraded/offline mapping event clears it.
	if err := srv.notify(ipc.EventStateChanged, ipc.StateChangedEvent{
		MappingID:  "",
		State:      "paused",
		OccurredAt: now,
	}); err != nil {
		t.Fatalf("notify global paused: %v", err)
	}
	waitFor(t, 2*time.Second, "global paused applied", func() bool {
		return c.Snapshot().Status.GlobalPaused
	})

	if err := srv.notify(ipc.EventStateChanged, ipc.StateChangedEvent{
		MappingID:  "m1",
		State:      "offline",
		Error:      "dial failed",
		OccurredAt: now,
	}); err != nil {
		t.Fatalf("notify m1 offline: %v", err)
	}
	waitFor(t, 2*time.Second, "offline mapping event clears GlobalPaused", func() bool {
		s := c.Snapshot()
		return !s.Status.GlobalPaused && s.Status.State == "offline" && s.Mappings[0].LastError == "dial failed"
	})
}

func TestShutdownDaemonCallsRPC(t *testing.T) {
	clientConn, serverConn := net.Pipe()
	srv := startMockConnServer(serverConn, func(req ipc.Request, _ *ipc.Codec) (any, *ipc.RPCError) {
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
			return ipc.ShutdownResult{Stopping: true}, nil
		default:
			return struct{}{}, nil
		}
	})
	defer srv.close()

	c := New(Options{
		Endpoint:    "shutdown-daemon-test",
		NoAutostart: true,
		Dial: func(context.Context, string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	res, err := c.ShutdownDaemon(context.Background())
	if err != nil {
		t.Fatalf("ShutdownDaemon failed: %v", err)
	}
	if !res.Stopping {
		t.Fatalf("ShutdownDaemon Stopping = false, want true")
	}
	if !srv.shutdownSeen.Load() {
		t.Fatal("expected daemon.shutdown RPC to be sent")
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if _, err := c.ShutdownDaemon(context.Background()); !errors.Is(err, ErrDisconnected) {
		t.Fatalf("expected ErrDisconnected after Close, got %v", err)
	}
}

func TestListRemoteDrivesAndSearchRemoteSites(t *testing.T) {
	var (
		mu          sync.Mutex
		gotDriveReq *ipc.RemoteListDrivesParams
		gotSiteReq  *ipc.RemoteSearchSitesParams
		failNext    bool
	)

	clientConn, serverConn := net.Pipe()
	srv := startMockConnServer(serverConn, func(req ipc.Request, _ *ipc.Codec) (any, *ipc.RPCError) {
		mu.Lock()
		defer mu.Unlock()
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
		case ipc.MethodRemoteListDrives:
			var p ipc.RemoteListDrivesParams
			_ = json.Unmarshal(req.Params, &p)
			cp := p
			gotDriveReq = &cp
			if failNext {
				return nil, &ipc.RPCError{Code: ipc.CodePermissionDenied, Message: "forbidden"}
			}
			return ipc.RemoteListDrivesResult{
				Drives: []ipc.RemoteDriveInfo{
					{
						ID:        "drv-1",
						DriveType: "documentLibrary",
						RootID:    "root-1",
						Name:      "Engineering Docs",
						WebURL:    "https://contoso.sharepoint.com/sites/eng/Docs",
						Owner:     "Engineering",
						ReadOnly:  true,
						IsShared:  true,
					},
					{
						ID:        "",
						DriveType: "shared_with_me",
						Name:      "Shared with me",
						IsShared:  true,
					},
				},
			}, nil
		case ipc.MethodRemoteSearchSites:
			var p ipc.RemoteSearchSitesParams
			_ = json.Unmarshal(req.Params, &p)
			cp := p
			gotSiteReq = &cp
			if failNext {
				return nil, &ipc.RPCError{Code: ipc.CodeInternalError, Message: "search failed"}
			}
			return ipc.RemoteSearchSitesResult{
				Sites: []ipc.RemoteSiteInfo{
					{ID: "site-eng", Name: "Engineering", WebURL: "https://contoso.sharepoint.com/sites/eng"},
				},
			}, nil
		default:
			return struct{}{}, nil
		}
	})
	defer srv.close()

	c := New(Options{
		Endpoint:    "remote-discovery-test",
		NoAutostart: true,
		Dial: func(context.Context, string) (*ipc.Client, error) {
			return ipc.NewClient(clientConn), nil
		},
	})
	ctx := context.Background()
	if err := c.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	drives, err := c.ListRemoteDrives(ctx, ipc.RemoteListDrivesParams{
		AccountID: "acc-od",
		SiteID:    "site-eng",
	})
	if err != nil {
		t.Fatalf("ListRemoteDrives: %v", err)
	}
	if len(drives) != 2 || drives[0].ID != "drv-1" || drives[0].DriveType != "documentLibrary" || drives[0].RootID != "root-1" || !drives[0].ReadOnly || drives[1].DriveType != "shared_with_me" {
		t.Fatalf("unexpected drives: %+v", drives)
	}
	mu.Lock()
	if gotDriveReq == nil || gotDriveReq.AccountID != "acc-od" || gotDriveReq.SiteID != "site-eng" {
		mu.Unlock()
		t.Fatalf("unexpected ListRemoteDrives params: %+v", gotDriveReq)
	}
	mu.Unlock()

	sites, err := c.SearchRemoteSites(ctx, ipc.RemoteSearchSitesParams{
		AccountID: "acc-od",
		Query:     "eng",
	})
	if err != nil {
		t.Fatalf("SearchRemoteSites: %v", err)
	}
	if len(sites) != 1 || sites[0].ID != "site-eng" || sites[0].Name != "Engineering" {
		t.Fatalf("unexpected sites: %+v", sites)
	}
	mu.Lock()
	if gotSiteReq == nil || gotSiteReq.AccountID != "acc-od" || gotSiteReq.Query != "eng" {
		mu.Unlock()
		t.Fatalf("unexpected SearchRemoteSites params: %+v", gotSiteReq)
	}
	failNext = true
	mu.Unlock()

	if _, err := c.ListRemoteDrives(ctx, ipc.RemoteListDrivesParams{AccountID: "acc-od"}); err == nil {
		t.Fatal("expected error from ListRemoteDrives")
	}
	if _, err := c.SearchRemoteSites(ctx, ipc.RemoteSearchSitesParams{AccountID: "acc-od", Query: "eng"}); err == nil {
		t.Fatal("expected error from SearchRemoteSites")
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := c.ListRemoteDrives(ctx, ipc.RemoteListDrivesParams{AccountID: "acc-od"}); !errors.Is(err, ErrDisconnected) {
		t.Fatalf("expected ErrDisconnected from ListRemoteDrives after Close, got %v", err)
	}
	if _, err := c.SearchRemoteSites(ctx, ipc.RemoteSearchSitesParams{AccountID: "acc-od", Query: "eng"}); !errors.Is(err, ErrDisconnected) {
		t.Fatalf("expected ErrDisconnected from SearchRemoteSites after Close, got %v", err)
	}
}
