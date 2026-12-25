package engine_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/engine"
	"insync-alt/internal/state"
)

type listFaultRemote struct {
	backend.RemoteStore
	mu      sync.Mutex
	listErr error
}

func (f *listFaultRemote) setListErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listErr = err
}

func (f *listFaultRemote) List(ctx context.Context, remoteRoot string) ([]backend.RemoteEntry, error) {
	f.mu.Lock()
	err := f.listErr
	f.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return f.RemoteStore.List(ctx, remoteRoot)
}

func TestCoordinator_DynamicAddReloadRemoveMapping(t *testing.T) {
	h := newTestHarness(t)
	coord := h.newCoordinator()
	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start with zero mappings: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := coord.Stop(stopCtx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()

	if got := coord.States(); len(got) != 0 {
		t.Fatalf("initial States() = %v, want empty", got)
	}
	if coord.ProgressBus() != h.bus {
		t.Fatalf("ProgressBus() did not return configured bus")
	}

	_, mp, drv := h.createAccountAndMapping(
		"acc-dyn",
		"map-dyn",
		state.ModeTwoWay,
		state.PolicyQueue,
		false,
		defaultCaps(),
	)

	writeLocalFile(t, mp.LocalRoot, "hello.txt", "hello dynamic")

	if err := coord.AddMapping(h.ctx, mp.ID); err != nil {
		t.Fatalf("AddMapping: %v", err)
	}
	waitForState(t, coord, mp.ID, engine.StateIdle, 5*time.Second)

	if states := coord.States(); states[mp.ID] != engine.StateIdle {
		t.Fatalf("States()[%q] = %q, want %q", mp.ID, states[mp.ID], engine.StateIdle)
	}
	if data, ok := readRemoteBytes(t, drv, "hello.txt"); !ok || string(data) != "hello dynamic" {
		t.Fatalf("remote hello.txt = (%q, %v), want (%q, true)", string(data), ok, "hello dynamic")
	}

	// Update ignore rules and reload mapping; newly ignored file must not upload.
	if err := h.store.SetIgnoreRules(h.ctx, mp.ID, []state.IgnoreRule{
		{Pattern: "*.tmpignore"},
	}); err != nil {
		t.Fatalf("SetIgnoreRules: %v", err)
	}
	if err := coord.ReloadMapping(h.ctx, mp.ID); err != nil {
		t.Fatalf("ReloadMapping: %v", err)
	}
	waitForState(t, coord, mp.ID, engine.StateIdle, 5*time.Second)

	writeLocalFile(t, mp.LocalRoot, "scratch.tmpignore", "do not upload")
	writeLocalFile(t, mp.LocalRoot, "kept.txt", "should upload")

	if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
		t.Fatalf("TriggerScan after reload: %v", err)
	}
	if data, ok := readRemoteBytes(t, drv, "kept.txt"); !ok || string(data) != "should upload" {
		t.Fatalf("remote kept.txt = (%q, %v), want (%q, true)", string(data), ok, "should upload")
	}
	if _, ok := readRemoteBytes(t, drv, "scratch.tmpignore"); ok {
		t.Fatalf("expected scratch.tmpignore to be ignored and not uploaded")
	}

	// Remove mapping: watcher stops, removal is idempotent, and DeleteMapping succeeds cleanly.
	if err := coord.RemoveMapping(h.ctx, mp.ID); err != nil {
		t.Fatalf("RemoveMapping: %v", err)
	}
	if err := coord.RemoveMapping(h.ctx, mp.ID); err != nil {
		t.Fatalf("RemoveMapping second call (idempotent): %v", err)
	}
	if states := coord.States(); len(states) != 0 {
		t.Fatalf("States() after RemoveMapping = %v, want empty", states)
	}
	if err := h.store.DeleteMapping(h.ctx, mp.ID); err != nil {
		t.Fatalf("DeleteMapping after RemoveMapping: %v", err)
	}

	// Write a file after removal to verify watcher is stopped and remote is untouched.
	afterRemoveFile := filepath.Join(mp.LocalRoot, "after-remove.txt")
	if err := os.WriteFile(afterRemoveFile, []byte("post removal"), 0o644); err != nil {
		t.Fatalf("WriteFile after-remove.txt: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	if _, ok := readRemoteBytes(t, drv, "after-remove.txt"); ok {
		t.Fatalf("expected watcher to stop after RemoveMapping; after-remove.txt was uploaded")
	}
	coord.NotifyMappingChanged(mp.ID) // must be a safe no-op for removed mapping
}

func TestCoordinator_TolerateStartupErrorsAndOfflineRecovery(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping(
		"acc-off",
		"map-off",
		state.ModeTwoWay,
		state.PolicyQueue,
		false,
		defaultCaps(),
	)

	faultDrv := &listFaultRemote{RemoteStore: drv}
	writeLocalFile(t, mp.LocalRoot, "pending.txt", "sync when back online")

	dialErr := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	var factoryMu sync.Mutex
	factoryErr := error(dialErr)

	coord := h.newCoordinator(func(opts *engine.Options) {
		opts.TolerateStartupErrors = true
		opts.Backoff = engine.BackoffPolicy{
			BaseDelay:   5 * time.Millisecond,
			MaxDelay:    10 * time.Millisecond,
			Multiplier:  2,
			JitterRatio: 0,
			MaxRetries:  1,
		}
		opts.StoreFactory = func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
			factoryMu.Lock()
			err := factoryErr
			factoryMu.Unlock()
			if err != nil {
				return nil, err
			}
			return faultDrv, nil
		}
	})

	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start with TolerateStartupErrors=true: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := coord.Stop(stopCtx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()

	if got := coord.MappingState(mp.ID); got != engine.StateOffline {
		t.Fatalf("startup MappingState = %q, want %q", got, engine.StateOffline)
	}
	mss, err := h.store.GetMappingSyncState(h.ctx, mp.ID)
	if err != nil {
		t.Fatalf("GetMappingSyncState after offline startup: %v", err)
	}
	if mss.LastError == "" {
		t.Fatalf("expected non-empty last_error after tolerated startup failure")
	}

	// Switch StoreFactory to succeed and call RetryAll -> syncs pending file and transitions to StateIdle.
	factoryMu.Lock()
	factoryErr = nil
	factoryMu.Unlock()

	if err := coord.RetryAll(h.ctx); err != nil {
		t.Fatalf("RetryAll after recovery: %v", err)
	}
	if got := coord.MappingState(mp.ID); got != engine.StateIdle {
		t.Fatalf("MappingState after RetryAll = %q, want %q", got, engine.StateIdle)
	}
	if data, ok := readRemoteBytes(t, drv, "pending.txt"); !ok || string(data) != "sync when back online" {
		t.Fatalf("remote pending.txt = (%q, %v), want (%q, true)", string(data), ok, "sync when back online")
	}

	// failPass classifies *net.OpError{Op: "dial"} -> StateOffline.
	faultDrv.setListErr(&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("network unreachable")})
	if err := coord.TriggerScan(h.ctx, mp.ID); err == nil {
		t.Fatalf("expected TriggerScan to fail on dial error")
	}
	if got := coord.MappingState(mp.ID); got != engine.StateOffline {
		t.Fatalf("MappingState after dial error = %q, want %q", got, engine.StateOffline)
	}

	// failPass classifies *net.DNSError -> StateOffline.
	faultDrv.setListErr(&net.DNSError{Err: "no such host", Name: "example.invalid"})
	if err := coord.TriggerScan(h.ctx, mp.ID); err == nil {
		t.Fatalf("expected TriggerScan to fail on DNS error")
	}
	if got := coord.MappingState(mp.ID); got != engine.StateOffline {
		t.Fatalf("MappingState after DNS error = %q, want %q", got, engine.StateOffline)
	}

	// failPass classifies backend.ErrTransient -> StateDegraded.
	faultDrv.setListErr(backend.ErrTransient)
	if err := coord.TriggerScan(h.ctx, mp.ID); err == nil {
		t.Fatalf("expected TriggerScan to fail on ErrTransient")
	}
	if got := coord.MappingState(mp.ID); got != engine.StateDegraded {
		t.Fatalf("MappingState after ErrTransient = %q, want %q", got, engine.StateDegraded)
	}
}

type blockingListRemote struct {
	backend.RemoteStore
	blockOnce   atomic.Bool
	entered     chan struct{}
	release     chan struct{}
	listErr     error
	activeCount *atomic.Int64
	maxActive   *atomic.Int64
}

func (b *blockingListRemote) List(ctx context.Context, remoteRoot string) ([]backend.RemoteEntry, error) {
	if b.activeCount != nil && b.maxActive != nil {
		cur := b.activeCount.Add(1)
		for {
			prev := b.maxActive.Load()
			if cur <= prev || b.maxActive.CompareAndSwap(prev, cur) {
				break
			}
		}
		defer b.activeCount.Add(-1)
	}
	if b.blockOnce.CompareAndSwap(true, false) {
		close(b.entered)
		<-b.release
		if b.listErr != nil {
			return nil, b.listErr
		}
	}
	return b.RemoteStore.List(ctx, remoteRoot)
}

func assertChannelPending[T any](t *testing.T, ch <-chan T, wait time.Duration, label string) {
	t.Helper()
	select {
	case v := <-ch:
		t.Fatalf("%s returned early with %v", label, v)
	case <-time.After(wait):
	}
}

func TestCoordinator_RemoveMappingDuringBlockedPassDoesNotResurrectState(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping(
		"acc-drain",
		"map-drain",
		state.ModeTwoWay,
		state.PolicyQueue,
		false,
		defaultCaps(),
	)

	entered := make(chan struct{})
	release := make(chan struct{})
	blocker := &blockingListRemote{
		RemoteStore: drv,
		entered:     entered,
		release:     release,
		listErr:     errors.New("non-cancel remote error after cancellation"),
	}
	blocker.blockOnce.Store(true)
	h.setRemoteStore(mp.ID, blocker)

	coord := h.newCoordinator()
	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := coord.Stop(stopCtx); err != nil {
			t.Errorf("Stop: %v", err)
		}
	}()

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for blocked List pass")
	}

	evCh, unsub := coord.ProgressBus().Subscribe()
	defer unsub()

	removeDone := make(chan error, 1)
	go func() {
		removeDone <- coord.RemoveMapping(h.ctx, mp.ID)
	}()

	assertChannelPending(t, removeDone, 80*time.Millisecond, "RemoveMapping during blocked List")
	close(release)

	select {
	case err := <-removeDone:
		if err != nil {
			t.Fatalf("RemoveMapping: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for RemoveMapping to finish")
	}

	if got := coord.MappingState(mp.ID); got != "" {
		t.Fatalf("MappingState after RemoveMapping = %q, want empty", got)
	}
	if _, exists := coord.States()[mp.ID]; exists {
		t.Fatalf("States() still contains removed mapping %q: %v", mp.ID, coord.States())
	}

	time.Sleep(50 * time.Millisecond)
	if got := coord.MappingState(mp.ID); got != "" {
		t.Fatalf("MappingState resurrected to %q after drain", got)
	}

drainEvents:
	for {
		select {
		case ev := <-evCh:
			if ev.MappingID == mp.ID && ev.Type == engine.EventStateChanged {
				t.Fatalf("unexpected stale EventStateChanged after removal began: %+v", ev)
			}
			if ev.MappingID == mp.ID && ev.Type == engine.EventActivityAdded && ev.Activity != nil && ev.Activity.Kind == "error" {
				t.Fatalf("unexpected error activity after removal began: %+v", ev.Activity)
			}
		default:
			break drainEvents
		}
	}

	acts, err := h.store.ListActivities(h.ctx, mp.ID, 0)
	if err != nil {
		t.Fatalf("ListActivities: %v", err)
	}
	for _, a := range acts {
		if a.Kind == "error" {
			t.Fatalf("unexpected persisted error activity for cancelled actor: %+v", a)
		}
	}
	if err := h.store.DeleteMapping(h.ctx, mp.ID); err != nil {
		t.Fatalf("DeleteMapping after RemoveMapping: %v", err)
	}
}

func TestCoordinator_ConcurrentMappingLifecycleSerialization(t *testing.T) {
	t.Run("concurrent RemoveMapping waits for first drain", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping(
			"acc-rm2",
			"map-rm2",
			state.ModeTwoWay,
			state.PolicyQueue,
			false,
			defaultCaps(),
		)

		entered := make(chan struct{})
		release := make(chan struct{})
		blocker := &blockingListRemote{
			RemoteStore: drv,
			entered:     entered,
			release:     release,
			listErr:     errors.New("unblocked"),
		}
		blocker.blockOnce.Store(true)
		h.setRemoteStore(mp.ID, blocker)

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() {
			stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := coord.Stop(stopCtx); err != nil {
				t.Errorf("Stop: %v", err)
			}
		}()

		<-entered

		rm1 := make(chan error, 1)
		rm2 := make(chan error, 1)
		go func() { rm1 <- coord.RemoveMapping(h.ctx, mp.ID) }()
		time.Sleep(30 * time.Millisecond)
		go func() { rm2 <- coord.RemoveMapping(h.ctx, mp.ID) }()

		assertChannelPending(t, rm2, 80*time.Millisecond, "second concurrent RemoveMapping")
		assertChannelPending(t, rm1, 10*time.Millisecond, "first RemoveMapping")

		close(release)
		for i, ch := range []chan error{rm1, rm2} {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("rm%d error: %v", i+1, err)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for rm%d", i+1)
			}
		}
		if len(coord.States()) != 0 {
			t.Fatalf("expected empty States(), got %v", coord.States())
		}
	})

	for _, opName := range []string{"AddMapping", "ReloadMapping"} {
		t.Run("concurrent RemoveMapping and "+opName+" never overlap actors", func(t *testing.T) {
			h := newTestHarness(t)
			_, mp, drv := h.createAccountAndMapping(
				"acc-ser",
				"map-ser",
				state.ModeTwoWay,
				state.PolicyQueue,
				false,
				defaultCaps(),
			)
			writeLocalFile(t, mp.LocalRoot, "synced.txt", "after readd")

			entered := make(chan struct{})
			release := make(chan struct{})
			var activeCount, maxActive, factoryCalls atomic.Int64
			blocker := &blockingListRemote{
				RemoteStore: drv,
				entered:     entered,
				release:     release,
				listErr:     errors.New("unblocked"),
				activeCount: &activeCount,
				maxActive:   &maxActive,
			}
			blocker.blockOnce.Store(true)

			coord := h.newCoordinator(func(opts *engine.Options) {
				opts.StoreFactory = func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
					factoryCalls.Add(1)
					return blocker, nil
				}
			})
			if err := coord.Start(h.ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer func() {
				stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				if err := coord.Stop(stopCtx); err != nil {
					t.Errorf("Stop: %v", err)
				}
			}()

			<-entered
			if got := factoryCalls.Load(); got != 1 {
				t.Fatalf("initial factoryCalls = %d, want 1", got)
			}

			rmDone := make(chan error, 1)
			opDone := make(chan error, 1)
			go func() { rmDone <- coord.RemoveMapping(h.ctx, mp.ID) }()
			time.Sleep(30 * time.Millisecond)
			go func() {
				if opName == "AddMapping" {
					opDone <- coord.AddMapping(h.ctx, mp.ID)
				} else {
					opDone <- coord.ReloadMapping(h.ctx, mp.ID)
				}
			}()

			assertChannelPending(t, opDone, 80*time.Millisecond, opName+" during RemoveMapping drain")
			if got := factoryCalls.Load(); got != 1 {
				t.Fatalf("%s invoked StoreFactory (%d) while old actor was still draining", opName, got)
			}

			close(release)
			if err := <-rmDone; err != nil {
				t.Fatalf("RemoveMapping: %v", err)
			}
			if err := <-opDone; err != nil {
				t.Fatalf("%s: %v", opName, err)
			}
			if got := maxActive.Load(); got != 1 {
				t.Fatalf("max concurrent List calls = %d, want 1", got)
			}
			waitForState(t, coord, mp.ID, engine.StateIdle, 5*time.Second)
			if data, ok := readRemoteBytes(t, drv, "synced.txt"); !ok || string(data) != "after readd" {
				t.Fatalf("remote synced.txt = (%q, %v), want (%q, true)", string(data), ok, "after readd")
			}
		})
	}
}

func TestCoordinator_StartFailureClearsActorsAndStates(t *testing.T) {
	h := newTestHarness(t)
	h.createAccountAndMapping("acc-1", "map-ok", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
	h.createAccountAndMapping("acc-2", "map-fail", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

	coord := h.newCoordinator(func(opts *engine.Options) {
		opts.TolerateStartupErrors = false
		baseFactory := opts.StoreFactory
		opts.StoreFactory = func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
			if mapping.ID == "map-fail" {
				return nil, errors.New("simulated second mapping startup failure")
			}
			return baseFactory(ctx, account, mapping)
		}
	})

	if err := coord.Start(h.ctx); err == nil {
		_ = coord.Stop(context.Background())
		t.Fatalf("expected Start to fail on map-fail")
	}
	if states := coord.States(); len(states) != 0 {
		t.Fatalf("expected empty States() after failed Start, got %v", states)
	}
	if got := coord.MappingState("map-ok"); got != "" {
		t.Fatalf("expected empty MappingState(map-ok) after failed Start, got %q", got)
	}
}

func TestCoordinator_StatusUpdatePreservesConflictPolicyAndActivityCarriesID(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-1", "map-policy-race", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
	writeLocalFile(t, mp.LocalRoot, "hello.txt", "local version")
	if _, err := drv.Upload(h.ctx, "hello.txt", strings.NewReader("remote version"), int64(len("remote version")), time.Now().UTC(), nil); err != nil {
		t.Fatalf("drv.Upload: %v", err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var activeCount, maxActive atomic.Int64
	blocker := &blockingListRemote{
		RemoteStore: drv,
		entered:     entered,
		release:     release,
		activeCount: &activeCount,
		maxActive:   &maxActive,
	}
	blocker.blockOnce.Store(true)

	coord := h.newCoordinator(func(opts *engine.Options) {
		opts.StoreFactory = func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
			return blocker, nil
		}
	})
	evCh, unsub := coord.ProgressBus().Subscribe()
	defer unsub()

	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = coord.Stop(stopCtx)
	}()

	<-entered

	// Concurrent config update while pass is mid-flight (changing ConflictPolicy from queue -> auto_rename
	// and Status is still scanning -> resting transition to conflict must NOT revert ConflictPolicy!).
	cur, err := h.store.GetMapping(h.ctx, mp.ID)
	if err != nil {
		t.Fatalf("GetMapping: %v", err)
	}
	cur.ConflictPolicy = state.PolicyAutoRename
	if _, err := h.store.UpdateMapping(h.ctx, cur); err != nil {
		t.Fatalf("UpdateMapping: %v", err)
	}

	close(release)
	waitForState(t, coord, mp.ID, engine.StateConflict, 5*time.Second)

	got, err := h.store.GetMapping(h.ctx, mp.ID)
	if err != nil {
		t.Fatalf("GetMapping after pass: %v", err)
	}
	if got.ConflictPolicy != state.PolicyAutoRename {
		t.Fatalf("ConflictPolicy reverted to %q, want %q", got.ConflictPolicy, state.PolicyAutoRename)
	}
	if got.Status != engine.StateConflict {
		t.Fatalf("Status = %q, want %q", got.Status, engine.StateConflict)
	}

	// Verify live EventActivityAdded carries Activity.ID > 0 matching persisted ActivityEvents.
	var liveActs []state.ActivityEvent
	deadline := time.After(2 * time.Second)
	for len(liveActs) == 0 {
		select {
		case ev := <-evCh:
			if ev.Type == engine.EventActivityAdded && ev.Activity != nil {
				liveActs = append(liveActs, *ev.Activity)
			}
		case <-deadline:
			t.Fatalf("timed out waiting for EventActivityAdded")
		}
	}
	persisted, err := h.store.ListActivities(h.ctx, mp.ID, 10)
	if err != nil || len(persisted) == 0 {
		t.Fatalf("ListActivities = (%d, %v), want >= 1", len(persisted), err)
	}
	for _, act := range liveActs {
		if act.ID <= 0 {
			t.Fatalf("live EventActivityAdded has ID=%d, want > 0 (%+v)", act.ID, act)
		}
		if act.ID != persisted[0].ID {
			t.Fatalf("live Activity.ID=%d != persisted ID=%d", act.ID, persisted[0].ID)
		}
	}
}
