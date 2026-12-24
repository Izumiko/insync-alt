package engine_test

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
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
