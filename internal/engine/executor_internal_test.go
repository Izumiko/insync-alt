package engine

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/planner"
	"insync-alt/internal/state"
	"insync-alt/internal/watcher"
	"insync-alt/tests/mockdrive"
)

func TestMigrateMovedDirBase_WithoutRootEntry(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	defer func() { _ = res.Store.Close() }()

	localRoot := filepath.Join(dir, "sync")
	for _, rel := range []string{"dirA/a.txt", "dirA/b.txt"} {
		full := filepath.Join(localRoot, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(full, []byte(rel), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
	}

	acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a1", Provider: "mockdrive", CredentialKey: "k"})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	mp, err := res.Store.CreateMapping(ctx, state.Mapping{
		ID:        "m1",
		AccountID: acct.ID,
		LocalRoot: localRoot,
		Mode:      state.ModeTwoWay,
	})
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}

	// Base intentionally omits "dirA" itself and only contains child entries.
	baseEntries := []state.Entry{
		{MappingID: mp.ID, RelPath: "dirA/a.txt", Kind: state.EntryKindFile, RemoteID: "r-a", SyncState: "synced"},
		{MappingID: mp.ID, RelPath: "dirA/b.txt", Kind: state.EntryKindFile, RemoteID: "r-b", SyncState: "synced"},
	}
	for _, e := range baseEntries {
		if err := res.Store.UpsertEntry(ctx, e); err != nil {
			t.Fatalf("UpsertEntry(%s): %v", e.RelPath, err)
		}
	}

	bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
	defer func() { _ = bw.Close() }()

	drv := mockdrive.New(backend.Capabilities{SupportsServerMove: true, SupportsHash: true})
	sess := newExecutionSession(executorDeps{
		store:   res.Store,
		batch:   bw,
		bus:     NewProgressBus(),
		backoff: DefaultBackoffPolicy(),
		now:     time.Now,
	}, mp, drv, baseEntries, nil)

	actions := []planner.Action{
		{Kind: planner.MoveLocal, RelPath: "dirA", TargetRelPath: ".insync-alt.tmp.swap-1", IsDir: true},
		{Kind: planner.MoveLocal, RelPath: ".insync-alt.tmp.swap-1", TargetRelPath: "dirB", IsDir: true},
	}
	if _, err := sess.execute(ctx, actions); err != nil {
		t.Fatalf("sess.execute: %v", err)
	}

	entries, err := res.Store.ListEntries(ctx, mp.ID)
	if err != nil {
		t.Fatalf("ListEntries: %v", err)
	}
	got := make(map[string]state.Entry, len(entries))
	for _, e := range entries {
		got[e.RelPath] = e
	}
	for _, want := range []string{"dirB", "dirB/a.txt", "dirB/b.txt"} {
		if _, ok := got[want]; !ok {
			t.Fatalf("missing migrated entry %q in %+v", want, got)
		}
	}
	for bad := range got {
		if bad == "dirB/dirA/b.txt" || bad == "dirA/a.txt" || bad == "dirA/b.txt" {
			t.Fatalf("corrupted/stale Base entry %q present: %+v", bad, got)
		}
	}
}

func TestExecutionSession_LocalSwapRollback_And_FlushErrorPropagation(t *testing.T) {
	t.Run("local mid-swap failure rolls back moves and preserves Base", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("state.Open: %v", err)
		}
		defer func() { _ = res.Store.Close() }()

		localRoot := filepath.Join(dir, "sync")
		for _, rel := range []string{"dirA/f.txt", "dirB/g.txt"} {
			full := filepath.Join(localRoot, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			if err := os.WriteFile(full, []byte(rel), 0o644); err != nil {
				t.Fatalf("WriteFile: %v", err)
			}
		}
		// Regular file blocking parent creation for the forced step-3 failure target.
		if err := os.WriteFile(filepath.Join(localRoot, "blocker"), []byte("x"), 0o644); err != nil {
			t.Fatalf("WriteFile(blocker): %v", err)
		}

		acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a2", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp, err := res.Store.CreateMapping(ctx, state.Mapping{
			ID:        "m2",
			AccountID: acct.ID,
			LocalRoot: localRoot,
			Mode:      state.ModeTwoWay,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}
		baseEntries := []state.Entry{
			{MappingID: mp.ID, RelPath: "dirA", Kind: state.EntryKindDir, SyncState: "synced"},
			{MappingID: mp.ID, RelPath: "dirA/f.txt", Kind: state.EntryKindFile, SyncState: "synced"},
			{MappingID: mp.ID, RelPath: "dirB", Kind: state.EntryKindDir, SyncState: "synced"},
			{MappingID: mp.ID, RelPath: "dirB/g.txt", Kind: state.EntryKindFile, SyncState: "synced"},
		}
		for _, e := range baseEntries {
			if err := res.Store.UpsertEntry(ctx, e); err != nil {
				t.Fatalf("UpsertEntry: %v", err)
			}
		}

		bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
		defer func() { _ = bw.Close() }()

		sess := newExecutionSession(executorDeps{
			store:   res.Store,
			batch:   bw,
			bus:     NewProgressBus(),
			backoff: DefaultBackoffPolicy(),
			now:     time.Now,
		}, mp, mockdrive.New(backend.Capabilities{}), baseEntries, nil)

		actions := []planner.Action{
			{Kind: planner.MoveLocal, RelPath: "dirA", TargetRelPath: ".insync-alt.tmp.swap-1", IsDir: true},
			{Kind: planner.MoveLocal, RelPath: "dirB", TargetRelPath: "dirA", IsDir: true},
			{Kind: planner.MoveLocal, RelPath: ".insync-alt.tmp.swap-1", TargetRelPath: "blocker/dirB", IsDir: true},
		}
		if _, err := sess.execute(ctx, actions); err == nil {
			t.Fatal("expected step-3 MoveLocal to fail")
		}

		if _, err := os.Lstat(filepath.Join(localRoot, ".insync-alt.tmp.swap-1")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected staging temp rolled back, lstat err=%v", err)
		}
		if b, err := os.ReadFile(filepath.Join(localRoot, "dirA", "f.txt")); err != nil || string(b) != "dirA/f.txt" {
			t.Fatalf("expected dirA/f.txt restored locally, got %q (err=%v)", string(b), err)
		}
		if b, err := os.ReadFile(filepath.Join(localRoot, "dirB", "g.txt")); err != nil || string(b) != "dirB/g.txt" {
			t.Fatalf("expected dirB/g.txt restored locally, got %q (err=%v)", string(b), err)
		}

		for _, want := range []string{"dirA", "dirA/f.txt", "dirB", "dirB/g.txt"} {
			if _, err := res.Store.GetEntry(ctx, mp.ID, want); err != nil {
				t.Fatalf("expected Base entry %q preserved after rollback, err=%v", want, err)
			}
		}
	})

	t.Run("execute propagates BatchWriter.Flush errors even when actions succeed", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("state.Open: %v", err)
		}

		bw := state.NewBatchWriter(res.Store, 1000, time.Hour)
		defer func() { _ = bw.Close() }()

		// Close underlying SQLite store so EnqueueUpsert succeeds into buffer while Flush fails on commit.
		if err := res.Store.Close(); err != nil {
			t.Fatalf("Store.Close: %v", err)
		}

		sess := newExecutionSession(executorDeps{
			store:   res.Store,
			batch:   bw,
			bus:     NewProgressBus(),
			backoff: DefaultBackoffPolicy(),
			now:     time.Now,
		}, state.Mapping{ID: "m-flush", LocalRoot: dir}, mockdrive.New(backend.Capabilities{}), nil, nil)

		_, execErr := sess.execute(ctx, []planner.Action{{
			Kind:    planner.MarkSynced,
			RelPath: "dir",
			IsDir:   true,
			Remote:  &backend.RemoteEntry{RelPath: "dir", IsDir: true, RemoteID: "r1"},
		}})
		if execErr == nil {
			t.Fatal("expected execute to propagate BatchWriter.Flush error")
		}
	})
}

type rollbackFaultMoveStore struct {
	*mockdrive.MockDrive
	mu        sync.Mutex
	moves     [][2]string
	failMoves map[[2]string]error
}

func (s *rollbackFaultMoveStore) Move(ctx context.Context, fromRelPath, toRelPath string) (backend.RemoteEntry, error) {
	key := [2]string{fromRelPath, toRelPath}
	s.mu.Lock()
	s.moves = append(s.moves, key)
	err := s.failMoves[key]
	s.mu.Unlock()
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return s.MockDrive.Move(ctx, fromRelPath, toRelPath)
}

func TestRollbackSwap_StopsOnFirstRollbackFailure(t *testing.T) {
	t.Run("local failed rollback preserves staged tmp and target bytes", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("state.Open: %v", err)
		}
		defer func() { _ = res.Store.Close() }()

		localRoot := filepath.Join(dir, "sync")
		if err := os.MkdirAll(localRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(localRoot, "a.txt"), []byte("alpha"), 0o644); err != nil {
			t.Fatalf("WriteFile(a.txt): %v", err)
		}
		if err := os.WriteFile(filepath.Join(localRoot, "b.txt"), []byte("beta"), 0o644); err != nil {
			t.Fatalf("WriteFile(b.txt): %v", err)
		}

		acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-rb-loc", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp, err := res.Store.CreateMapping(ctx, state.Mapping{
			ID:        "m-rb-loc",
			AccountID: acct.ID,
			LocalRoot: localRoot,
			Mode:      state.ModeTwoWay,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}

		baseA := state.Entry{MappingID: mp.ID, RelPath: "a.txt", Kind: state.EntryKindFile, RemoteID: "r-a", ContentHash: "h-a", SyncState: "synced"}
		baseB := state.Entry{MappingID: mp.ID, RelPath: "b.txt", Kind: state.EntryKindFile, RemoteID: "r-b", ContentHash: "h-b", SyncState: "synced"}
		baseEntries := []state.Entry{baseA, baseB}
		for _, e := range baseEntries {
			if err := res.Store.UpsertEntry(ctx, e); err != nil {
				t.Fatalf("UpsertEntry(%s): %v", e.RelPath, err)
			}
		}

		bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
		defer func() { _ = bw.Close() }()

		sess := newExecutionSession(executorDeps{
			store:   res.Store,
			batch:   bw,
			bus:     NewProgressBus(),
			backoff: DefaultBackoffPolicy(),
			now:     time.Now,
		}, mp, mockdrive.New(backend.Capabilities{}), baseEntries, nil)

		// Step 1: a.txt -> .insync-alt.tmp.swap-1 ("alpha")
		// Step 2: b.txt -> a.txt ("beta")
		// Blocker dir created at b.txt/blocker so both step 3 and rollback a.txt -> b.txt fail.
		actions := []planner.Action{
			{Kind: planner.MoveLocal, RelPath: "a.txt", TargetRelPath: ".insync-alt.tmp.swap-1", IsDir: false, Base: &baseA},
			{Kind: planner.MoveLocal, RelPath: "b.txt", TargetRelPath: "a.txt", IsDir: false, Base: &baseB},
			{Kind: planner.MkdirLocal, RelPath: "b.txt/blocker", IsDir: true},
			{Kind: planner.MoveLocal, RelPath: ".insync-alt.tmp.swap-1", TargetRelPath: "b.txt", IsDir: false, Base: &baseA},
		}
		if _, err := sess.execute(ctx, actions); err == nil {
			t.Fatal("expected swap step 3 to fail")
		}

		tmpBytes, err := os.ReadFile(filepath.Join(localRoot, ".insync-alt.tmp.swap-1"))
		if err != nil || string(tmpBytes) != "alpha" {
			t.Fatalf("expected .insync-alt.tmp.swap-1 preserved with alpha, got %q (err=%v)", string(tmpBytes), err)
		}
		aBytes, err := os.ReadFile(filepath.Join(localRoot, "a.txt"))
		if err != nil || string(aBytes) != "beta" {
			t.Fatalf("expected a.txt preserved with beta (not overwritten by swap-1), got %q (err=%v)", string(aBytes), err)
		}

		entA, err := res.Store.GetEntry(ctx, mp.ID, "a.txt")
		if err != nil || entA.RemoteID != "r-b" {
			t.Fatalf("expected un-rolled-back Base[a.txt] to stay consistent with moved b.txt (r-b), got %+v (err=%v)", entA, err)
		}
		if _, err := res.Store.GetEntry(ctx, mp.ID, "b.txt"); err != nil {
			t.Fatalf("expected Base[b.txt] preserved when rollback stopped, err=%v", err)
		}
	})

	t.Run("remote failed rollback stops without overwriting target", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("state.Open: %v", err)
		}
		defer func() { _ = res.Store.Close() }()

		localRoot := filepath.Join(dir, "sync")
		if err := os.MkdirAll(localRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}

		acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-rb-rem", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp, err := res.Store.CreateMapping(ctx, state.Mapping{
			ID:        "m-rb-rem",
			AccountID: acct.ID,
			LocalRoot: localRoot,
			Mode:      state.ModeTwoWay,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}

		drv := mockdrive.New(backend.Capabilities{SupportsServerMove: true, SupportsHash: true})
		remA, err := drv.Upload(ctx, "a.txt", bytes.NewReader([]byte("alpha")), 5, time.Now().UTC(), nil)
		if err != nil {
			t.Fatalf("Upload(a.txt): %v", err)
		}
		remB, err := drv.Upload(ctx, "b.txt", bytes.NewReader([]byte("beta")), 4, time.Now().UTC(), nil)
		if err != nil {
			t.Fatalf("Upload(b.txt): %v", err)
		}

		baseA := state.Entry{MappingID: mp.ID, RelPath: "a.txt", Kind: state.EntryKindFile, LocalFileID: "fid-a", RemoteID: remA.RemoteID, ContentHash: remA.ContentHash, SyncState: "synced"}
		baseB := state.Entry{MappingID: mp.ID, RelPath: "b.txt", Kind: state.EntryKindFile, LocalFileID: "fid-b", RemoteID: remB.RemoteID, ContentHash: remB.ContentHash, SyncState: "synced"}
		baseEntries := []state.Entry{baseA, baseB}
		for _, e := range baseEntries {
			if err := res.Store.UpsertEntry(ctx, e); err != nil {
				t.Fatalf("UpsertEntry(%s): %v", e.RelPath, err)
			}
		}

		wrapped := &rollbackFaultMoveStore{
			MockDrive: drv,
			failMoves: map[[2]string]error{
				{".insync-alt.tmp.swap-1", "b.txt"}: backend.ErrPermissionDenied,
				{"a.txt", "b.txt"}:                  backend.ErrPermissionDenied,
			},
		}

		bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
		defer func() { _ = bw.Close() }()

		sess := newExecutionSession(executorDeps{
			store:   res.Store,
			batch:   bw,
			bus:     NewProgressBus(),
			backoff: DefaultBackoffPolicy(),
			now:     time.Now,
		}, mp, wrapped, baseEntries, nil)

		actions := []planner.Action{
			{Kind: planner.MoveRemote, RelPath: "a.txt", TargetRelPath: ".insync-alt.tmp.swap-1", IsDir: false, Base: &baseA},
			{Kind: planner.MoveRemote, RelPath: "b.txt", TargetRelPath: "a.txt", IsDir: false, Base: &baseB},
			{Kind: planner.MoveRemote, RelPath: ".insync-alt.tmp.swap-1", TargetRelPath: "b.txt", IsDir: false, Base: &baseA},
		}
		if _, err := sess.execute(ctx, actions); err == nil {
			t.Fatal("expected remote swap step 3 to fail")
		}

		wrapped.mu.Lock()
		moves := append([][2]string(nil), wrapped.moves...)
		wrapped.mu.Unlock()
		for _, mv := range moves {
			if mv[0] == ".insync-alt.tmp.swap-1" && mv[1] == "a.txt" {
				t.Fatalf("rollbackSwap must stop on failed a.txt -> b.txt and never move .insync-alt.tmp.swap-1 -> a.txt; moves=%v", moves)
			}
		}

		var tmpBuf bytes.Buffer
		if _, err := drv.Download(ctx, ".insync-alt.tmp.swap-1", &tmpBuf, nil); err != nil || tmpBuf.String() != "alpha" {
			t.Fatalf("expected remote .insync-alt.tmp.swap-1 preserved with alpha, got %q (err=%v)", tmpBuf.String(), err)
		}
		var aBuf bytes.Buffer
		if _, err := drv.Download(ctx, "a.txt", &aBuf, nil); err != nil || aBuf.String() != "beta" {
			t.Fatalf("expected remote a.txt preserved with beta, got %q (err=%v)", aBuf.String(), err)
		}

		entA, err := res.Store.GetEntry(ctx, mp.ID, "a.txt")
		if err != nil || entA.RemoteID != remB.RemoteID || entA.LocalFileID != "fid-b" {
			t.Fatalf("expected un-rolled-back Base[a.txt] consistent with b.txt (%s), got %+v (err=%v)", remB.RemoteID, entA, err)
		}
		if _, err := res.Store.GetEntry(ctx, mp.ID, "b.txt"); err != nil {
			t.Fatalf("expected Base[b.txt] preserved when rollback stopped, err=%v", err)
		}
	})
}

type statFaultStore struct {
	*mockdrive.MockDrive
	statHook func(relPath string) error
}

func (s *statFaultStore) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	if s.statHook != nil {
		if err := s.statHook(remoteRelPath); err != nil {
			return backend.RemoteEntry{}, err
		}
	}
	return s.MockDrive.Stat(ctx, remoteRelPath)
}

func TestExecuteMoveRemote_StagingExistsGuard(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	defer func() { _ = res.Store.Close() }()

	bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
	defer func() { _ = bw.Close() }()

	drv := mockdrive.New(backend.Capabilities{SupportsServerMove: true, SupportsHash: true})
	if _, err := drv.Upload(ctx, "a.txt", bytes.NewReader([]byte("alpha")), 5, time.Now().UTC(), nil); err != nil {
		t.Fatalf("Upload(a.txt): %v", err)
	}
	if _, err := drv.Upload(ctx, ".insync-alt.tmp.swap-1", bytes.NewReader([]byte("stranded-remote")), 15, time.Now().UTC(), nil); err != nil {
		t.Fatalf("Upload(swap-1): %v", err)
	}

	sess := newExecutionSession(executorDeps{
		store:   res.Store,
		batch:   bw,
		bus:     NewProgressBus(),
		backoff: DefaultBackoffPolicy(),
		now:     time.Now,
	}, state.Mapping{ID: "m-rem-guard", LocalRoot: dir}, drv, nil, nil)

	err = sess.executeMoveRemote(ctx, planner.Action{
		Kind:          planner.MoveRemote,
		RelPath:       "a.txt",
		TargetRelPath: ".insync-alt.tmp.swap-1",
	})
	if err == nil || !bytes.Contains([]byte(err.Error()), []byte("already exists")) {
		t.Fatalf("executeMoveRemote err = %v, want already exists error", err)
	}

	var buf bytes.Buffer
	if _, err := drv.Download(ctx, ".insync-alt.tmp.swap-1", &buf, nil); err != nil || buf.String() != "stranded-remote" {
		t.Fatalf("remote swap-1 = %q (err=%v), want stranded-remote", buf.String(), err)
	}
	buf.Reset()
	if _, err := drv.Download(ctx, "a.txt", &buf, nil); err != nil || buf.String() != "alpha" {
		t.Fatalf("remote a.txt = %q (err=%v), want alpha", buf.String(), err)
	}

	// Non-ErrNotFound Stat errors propagate without calling Move.
	wrapped := &statFaultStore{
		MockDrive: drv,
		statHook: func(relPath string) error {
			if relPath == ".insync-alt.tmp.swap-2" {
				return backend.ErrPermissionDenied
			}
			return nil
		},
	}
	sessErr := newExecutionSession(executorDeps{
		store:   res.Store,
		batch:   bw,
		bus:     NewProgressBus(),
		backoff: DefaultBackoffPolicy(),
		now:     time.Now,
	}, state.Mapping{ID: "m-rem-guard", LocalRoot: dir}, wrapped, nil, nil)

	err = sessErr.executeMoveRemote(ctx, planner.Action{
		Kind:          planner.MoveRemote,
		RelPath:       "a.txt",
		TargetRelPath: ".insync-alt.tmp.swap-2",
	})
	if !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("executeMoveRemote stat error = %v, want ErrPermissionDenied", err)
	}
}

func TestProgressBus_CompleteAndClearEmitImmediately(t *testing.T) {
	bus := NewProgressBus()
	ch, unsub := bus.Subscribe()
	defer unsub()

	bus.PublishProgress(TransferItemProgress{
		MappingID:        "map-1",
		RelPath:          "file.txt",
		Direction:        "upload",
		BytesTransferred: 10,
		TotalBytes:       100,
	})
	select {
	case ev := <-ch:
		if ev.Type != EventTransferProgress || len(ev.Transfers) != 1 {
			t.Fatalf("initial event = %+v, want 1 active transfer", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial progress event")
	}

	// CompleteTransfer (<100ms after publish) must still deliver the final empty snapshot.
	bus.CompleteTransfer("map-1", "file.txt")
	select {
	case ev := <-ch:
		if ev.Type != EventTransferProgress || len(ev.Transfers) != 0 {
			t.Fatalf("completion clear event = %+v, want empty Transfers", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for CompleteTransfer trailing-edge clearing event")
	}

	// ClearMappingTransfers must emit an update when entries are removed, and not when none match.
	bus.mu.Lock()
	bus.lastProgressEmit = time.Time{}
	bus.mu.Unlock()
	bus.PublishProgress(TransferItemProgress{MappingID: "map-1", RelPath: "a.txt", BytesTransferred: 1, TotalBytes: 2})
	bus.PublishProgress(TransferItemProgress{MappingID: "map-2", RelPath: "b.txt", BytesTransferred: 1, TotalBytes: 2})
	// Drain initial publish event.
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial ClearMappingTransfers setup event")
	}

	bus.ClearMappingTransfers("map-1")
	select {
	case ev := <-ch:
		if ev.Type != EventTransferProgress || ev.MappingID != "map-1" || len(ev.Transfers) != 1 || ev.Transfers[0].MappingID != "map-2" {
			t.Fatalf("ClearMappingTransfers(map-1) event = %+v, want only map-2 remaining", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ClearMappingTransfers(map-1) event")
	}

	// Clearing an already-empty mapping emits nothing.
	bus.ClearMappingTransfers("map-1")
	select {
	case ev := <-ch:
		t.Fatalf("unexpected spurious event after no-op ClearMappingTransfers: %+v", ev)
	case <-time.After(20 * time.Millisecond):
	}

	bus.ClearMappingTransfers("map-2")
	select {
	case ev := <-ch:
		if ev.Type != EventTransferProgress || ev.MappingID != "map-2" || len(ev.Transfers) != 0 {
			t.Fatalf("ClearMappingTransfers(map-2) event = %+v, want empty Transfers", ev)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ClearMappingTransfers(map-2) event")
	}
}

func TestRemoteChangeAffectsRoot(t *testing.T) {
	cases := []struct {
		name          string
		remoteRoot    string
		evPath        string
		caseSensitive bool
		want          bool
	}{
		{name: "empty root always matches", remoteRoot: "", evPath: "anything/file.txt", caseSensitive: true, want: true},
		{name: "empty event path triggers", remoteRoot: "scripts", evPath: "", caseSensitive: true, want: true},
		{name: "dot event path triggers", remoteRoot: "scripts", evPath: ".", caseSensitive: true, want: true},
		{name: "exact root matches", remoteRoot: "scripts", evPath: "scripts", caseSensitive: true, want: true},
		{name: "descendant matches", remoteRoot: "scripts", evPath: "/scripts/sub/a.txt", caseSensitive: true, want: true},
		{name: "sibling prefix does not match", remoteRoot: "scripts", evPath: "scripts2/a.txt", caseSensitive: true, want: false},
		{name: "unrelated path does not match", remoteRoot: "scripts", evPath: "other/a.txt", caseSensitive: true, want: false},
		{name: "ancestor change matches", remoteRoot: "work/scripts", evPath: "work", caseSensitive: true, want: true},
		{name: "case insensitive match", remoteRoot: "work/scripts", evPath: "WORK/SCRIPTS/file.txt", caseSensitive: false, want: true},
		{name: "case sensitive mismatch", remoteRoot: "work/scripts", evPath: "WORK/SCRIPTS/file.txt", caseSensitive: true, want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := remoteChangeAffectsRoot(tc.remoteRoot, backend.ChangeEvent{RelPath: tc.evPath}, tc.caseSensitive)
			if got != tc.want {
				t.Fatalf("remoteChangeAffectsRoot(%q, %q, %v) = %v, want %v", tc.remoteRoot, tc.evPath, tc.caseSensitive, got, tc.want)
			}
		})
	}
}

func TestActor_WatchDedupAndDirModifySelfEvent(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	defer func() { _ = res.Store.Close() }()

	localRoot := filepath.Join(dir, "sync")
	subDir := filepath.Join(localRoot, "sub")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	fid, err := watcher.FileID(subDir)
	if err != nil {
		t.Fatalf("FileID: %v", err)
	}

	acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a1", Provider: "mockdrive", CredentialKey: "k"})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	mp, err := res.Store.CreateMapping(ctx, state.Mapping{
		ID:        "m-dedup",
		AccountID: acct.ID,
		LocalRoot: localRoot,
		Mode:      state.ModeTwoWay,
	})
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}
	if err := res.Store.UpsertEntry(ctx, state.Entry{
		MappingID:   mp.ID,
		RelPath:     "sub",
		Kind:        state.EntryKindDir,
		LocalFileID: fid,
		SyncState:   "synced",
	}); err != nil {
		t.Fatalf("UpsertEntry: %v", err)
	}

	coord := &Coordinator{store: res.Store}
	actor := &mappingActor{
		coord:     coord,
		mappingID: mp.ID,
		localRoot: localRoot,
		triggerCh: make(chan struct{}, 1),
	}

	if !actor.isAlreadySyncedWatchEvent(ctx, watcher.Event{RelPath: "sub", Kind: watcher.EventCreate, IsDir: true}) {
		t.Fatal("expected EventCreate for synced dir to be treated as already synced")
	}
	if !actor.isAlreadySyncedWatchEvent(ctx, watcher.Event{RelPath: "sub", Kind: watcher.EventModify, IsDir: true}) {
		t.Fatal("expected EventModify for synced dir to be treated as already synced")
	}

	// Duplicate events for the same path overwrite map entry; >128 unique paths remain non-forced up to 4096.
	for i := 0; i < 200; i++ {
		rel := filepath.ToSlash(filepath.Join("dir", string(rune('a'+i%26)), string(rune('a'+(i/26)%26))+".txt"))
		actor.enqueueWatchTrigger(watcher.Event{RelPath: rel, Kind: watcher.EventCreate})
		actor.enqueueWatchTrigger(watcher.Event{RelPath: rel, Kind: watcher.EventModify})
	}
	actor.triggerMu.Lock()
	forced := actor.pendingForceTrigger
	pendingCount := len(actor.pendingWatchEvents)
	actor.triggerMu.Unlock()
	if forced {
		t.Fatal("expected 200 unique watch events NOT to trigger pendingForceTrigger")
	}
	if pendingCount != 200 {
		t.Fatalf("pendingWatchEvents len = %d, want 200 (deduplicated per path)", pendingCount)
	}

	// Exceeding maxPendingWatchEvents switches to pendingForceTrigger.
	for i := 0; i < maxPendingWatchEvents+1; i++ {
		actor.enqueueWatchTrigger(watcher.Event{RelPath: filepath.ToSlash(filepath.Join("many", string(rune('a'+i%26)), string(rune('a'+(i/26)%26)), string(rune('a'+(i/676)%26))+".txt")), Kind: watcher.EventCreate})
	}
	actor.triggerMu.Lock()
	forcedAfterCap := actor.pendingForceTrigger
	actor.triggerMu.Unlock()
	if !forcedAfterCap {
		t.Fatal("expected exceeding maxPendingWatchEvents to set pendingForceTrigger")
	}
}

func scanSingleLocalEntry(t *testing.T, localRoot, relPath string) watcher.LocalEntry {
	t.Helper()
	diskPath := localAbsPath(localRoot, relPath)
	info, err := os.Lstat(diskPath)
	if err != nil {
		t.Fatalf("Lstat(%s): %v", relPath, err)
	}
	fid, err := watcher.FileID(diskPath)
	if err != nil {
		t.Fatalf("FileID(%s): %v", relPath, err)
	}
	sum, err := watcher.ComputeSHA256(diskPath)
	if err != nil {
		t.Fatalf("ComputeSHA256(%s): %v", relPath, err)
	}
	return watcher.LocalEntry{
		RelPath:     relPath,
		LocalFileID: fid,
		Size:        info.Size(),
		ModTime:     info.ModTime(),
		ContentHash: sum,
	}
}

func TestExecuteDeleteLocal_AbortsOnConcurrentLocalEdit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	defer func() { _ = res.Store.Close() }()

	localRoot := filepath.Join(dir, "sync")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	target := filepath.Join(localRoot, "note.txt")
	if err := os.WriteFile(target, []byte("v1"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	localSnap := scanSingleLocalEntry(t, localRoot, "note.txt")

	acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-del", Provider: "mockdrive", CredentialKey: "k"})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	mp, err := res.Store.CreateMapping(ctx, state.Mapping{
		ID:        "m-del",
		AccountID: acct.ID,
		LocalRoot: localRoot,
		Mode:      state.ModeTwoWay,
	})
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}
	baseEntry := state.Entry{
		MappingID:    mp.ID,
		RelPath:      "note.txt",
		Kind:         state.EntryKindFile,
		LocalFileID:  localSnap.LocalFileID,
		RemoteID:     "r-note",
		Size:         localSnap.Size,
		LocalMtimeNS: toUnixNano(localSnap.ModTime),
		ContentHash:  localSnap.ContentHash,
		SyncState:    "synced",
	}
	if err := res.Store.UpsertEntry(ctx, baseEntry); err != nil {
		t.Fatalf("UpsertEntry: %v", err)
	}

	// Simulate user editing note.txt concurrently after ScanLocalTree returned localSnap.
	if err := os.WriteFile(target, []byte("v2-user-concurrent-edit"), 0o644); err != nil {
		t.Fatalf("WriteFile edit: %v", err)
	}

	bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
	defer func() { _ = bw.Close() }()

	sess := newExecutionSession(executorDeps{
		store:   res.Store,
		batch:   bw,
		bus:     NewProgressBus(),
		backoff: DefaultBackoffPolicy(),
		now:     time.Now,
	}, mp, mockdrive.New(backend.Capabilities{}), []state.Entry{baseEntry}, nil)

	needsRescan, execErr := sess.execute(ctx, []planner.Action{{
		Kind:    planner.DeleteLocal,
		RelPath: "note.txt",
		Local:   &localSnap,
		Base:    &baseEntry,
	}})
	if execErr != nil {
		t.Fatalf("sess.execute: %v", execErr)
	}
	if !needsRescan {
		t.Fatal("expected needsRescan=true when local file changed before DeleteLocal")
	}

	gotBytes, err := os.ReadFile(target)
	if err != nil || string(gotBytes) != "v2-user-concurrent-edit" {
		t.Fatalf("local file lost or modified: got %q (err=%v)", string(gotBytes), err)
	}
	if _, err := res.Store.GetEntry(ctx, mp.ID, "note.txt"); err != nil {
		t.Fatalf("expected Base entry retained for next-pass conflict detection, err=%v", err)
	}
}

func TestExecuteDownloadGuarded_AbortsOnConcurrentLocalCreateAndEdit(t *testing.T) {
	t.Run("aborts overwrite when local file created concurrently", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("state.Open: %v", err)
		}
		defer func() { _ = res.Store.Close() }()

		localRoot := filepath.Join(dir, "sync")
		if err := os.MkdirAll(localRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-dl1", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp, err := res.Store.CreateMapping(ctx, state.Mapping{
			ID:        "m-dl1",
			AccountID: acct.ID,
			LocalRoot: localRoot,
			Mode:      state.ModeTwoWay,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}

		drv := mockdrive.New(backend.Capabilities{SupportsHash: true})
		remEntry, err := drv.Upload(ctx, "fresh.txt", strings.NewReader("remote-v1"), int64(len("remote-v1")), time.Now(), nil)
		if err != nil {
			t.Fatalf("mockdrive Upload: %v", err)
		}

		// User creates fresh.txt locally after planning saw Local==nil.
		localTarget := filepath.Join(localRoot, "fresh.txt")
		if err := os.WriteFile(localTarget, []byte("local-created"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}

		bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
		defer func() { _ = bw.Close() }()

		sess := newExecutionSession(executorDeps{
			store:   res.Store,
			batch:   bw,
			bus:     NewProgressBus(),
			backoff: DefaultBackoffPolicy(),
			now:     time.Now,
		}, mp, drv, nil, nil)

		needsRescan, execErr := sess.execute(ctx, []planner.Action{{
			Kind:    planner.Download,
			RelPath: "fresh.txt",
			Remote:  &remEntry,
			Local:   nil,
		}})
		if execErr != nil {
			t.Fatalf("sess.execute: %v", execErr)
		}
		if !needsRescan {
			t.Fatal("expected needsRescan=true on concurrent local create before download commit")
		}
		got, err := os.ReadFile(localTarget)
		if err != nil || string(got) != "local-created" {
			t.Fatalf("local file overwritten: got %q (err=%v)", string(got), err)
		}
		entries, err := os.ReadDir(localRoot)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		for _, de := range entries {
			if strings.HasPrefix(de.Name(), ".insync-alt.tmp.") {
				t.Fatalf("leftover staging temp file not cleaned: %s", de.Name())
			}
		}
	})

	t.Run("aborts overwrite when existing local file modified concurrently", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("state.Open: %v", err)
		}
		defer func() { _ = res.Store.Close() }()

		localRoot := filepath.Join(dir, "sync")
		if err := os.MkdirAll(localRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		localTarget := filepath.Join(localRoot, "shared.txt")
		if err := os.WriteFile(localTarget, []byte("v1"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		localSnap := scanSingleLocalEntry(t, localRoot, "shared.txt")

		acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-dl2", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp, err := res.Store.CreateMapping(ctx, state.Mapping{
			ID:        "m-dl2",
			AccountID: acct.ID,
			LocalRoot: localRoot,
			Mode:      state.ModeTwoWay,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}
		baseEntry := state.Entry{
			MappingID:    mp.ID,
			RelPath:      "shared.txt",
			Kind:         state.EntryKindFile,
			LocalFileID:  localSnap.LocalFileID,
			Size:         localSnap.Size,
			LocalMtimeNS: toUnixNano(localSnap.ModTime),
			ContentHash:  localSnap.ContentHash,
			SyncState:    "synced",
		}
		if err := res.Store.UpsertEntry(ctx, baseEntry); err != nil {
			t.Fatalf("UpsertEntry: %v", err)
		}

		drv := mockdrive.New(backend.Capabilities{SupportsHash: true})
		remV2, err := drv.Upload(ctx, "shared.txt", strings.NewReader("remote-v2-body"), int64(len("remote-v2-body")), time.Now(), nil)
		if err != nil {
			t.Fatalf("mockdrive Upload: %v", err)
		}

		// User edits shared.txt locally concurrently while Download of remote-v2 is planned/running.
		if err := os.WriteFile(localTarget, []byte("local-v2-precious-edit"), 0o644); err != nil {
			t.Fatalf("WriteFile concurrent edit: %v", err)
		}

		bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
		defer func() { _ = bw.Close() }()

		sess := newExecutionSession(executorDeps{
			store:   res.Store,
			batch:   bw,
			bus:     NewProgressBus(),
			backoff: DefaultBackoffPolicy(),
			now:     time.Now,
		}, mp, drv, []state.Entry{baseEntry}, nil)

		needsRescan, execErr := sess.execute(ctx, []planner.Action{{
			Kind:    planner.Download,
			RelPath: "shared.txt",
			Remote:  &remV2,
			Local:   &localSnap,
			Base:    &baseEntry,
		}})
		if execErr != nil {
			t.Fatalf("sess.execute: %v", execErr)
		}
		if !needsRescan {
			t.Fatal("expected needsRescan=true on concurrent local edit before download commit")
		}
		got, err := os.ReadFile(localTarget)
		if err != nil || string(got) != "local-v2-precious-edit" {
			t.Fatalf("local edit overwritten: got %q (err=%v)", string(got), err)
		}
		gotBase, err := res.Store.GetEntry(ctx, mp.ID, "shared.txt")
		if err != nil {
			t.Fatalf("GetEntry: %v", err)
		}
		if gotBase.Size != baseEntry.Size {
			t.Fatalf("Base size unexpectedly updated to %d (want %d)", gotBase.Size, baseEntry.Size)
		}
	})
}

func TestExecuteMoveLocal_AbortsOnDestCollisionAndPreservesCaseOnlyRename(t *testing.T) {
	t.Run("aborts move when unrelated file occupies destination", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("state.Open: %v", err)
		}
		defer func() { _ = res.Store.Close() }()

		localRoot := filepath.Join(dir, "sync")
		if err := os.MkdirAll(localRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		srcPath := filepath.Join(localRoot, "src.txt")
		dstPath := filepath.Join(localRoot, "dst.txt")
		if err := os.WriteFile(srcPath, []byte("from-src"), 0o644); err != nil {
			t.Fatalf("WriteFile src: %v", err)
		}
		srcSnap := scanSingleLocalEntry(t, localRoot, "src.txt")
		// Concurrent user creation at dst.txt after planning.
		if err := os.WriteFile(dstPath, []byte("user-dst"), 0o644); err != nil {
			t.Fatalf("WriteFile dst: %v", err)
		}

		acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-mv1", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp, err := res.Store.CreateMapping(ctx, state.Mapping{
			ID:        "m-mv1",
			AccountID: acct.ID,
			LocalRoot: localRoot,
			Mode:      state.ModeTwoWay,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}
		baseEntry := state.Entry{MappingID: mp.ID, RelPath: "src.txt", Kind: state.EntryKindFile, LocalFileID: srcSnap.LocalFileID, Size: srcSnap.Size, LocalMtimeNS: toUnixNano(srcSnap.ModTime), ContentHash: srcSnap.ContentHash, SyncState: "synced"}
		if err := res.Store.UpsertEntry(ctx, baseEntry); err != nil {
			t.Fatalf("UpsertEntry: %v", err)
		}

		bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
		defer func() { _ = bw.Close() }()

		sess := newExecutionSession(executorDeps{
			store:   res.Store,
			batch:   bw,
			bus:     NewProgressBus(),
			backoff: DefaultBackoffPolicy(),
			now:     time.Now,
		}, mp, mockdrive.New(backend.Capabilities{}), []state.Entry{baseEntry}, nil)

		needsRescan, execErr := sess.execute(ctx, []planner.Action{{
			Kind:          planner.MoveLocal,
			RelPath:       "src.txt",
			TargetRelPath: "dst.txt",
			Local:         &srcSnap,
			Base:          &baseEntry,
		}})
		if execErr != nil {
			t.Fatalf("sess.execute: %v", execErr)
		}
		if !needsRescan {
			t.Fatal("expected needsRescan=true on destination collision")
		}
		if gotDst, err := os.ReadFile(dstPath); err != nil || string(gotDst) != "user-dst" {
			t.Fatalf("destination overwritten: got %q (err=%v)", string(gotDst), err)
		}
		if gotSrc, err := os.ReadFile(srcPath); err != nil || string(gotSrc) != "from-src" {
			t.Fatalf("source unexpectedly changed: got %q (err=%v)", string(gotSrc), err)
		}
	})

	t.Run("preserves case-only rename on same file", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("state.Open: %v", err)
		}
		defer func() { _ = res.Store.Close() }()

		localRoot := filepath.Join(dir, "sync")
		if err := os.MkdirAll(localRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(localRoot, "note.txt"), []byte("case-body"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		srcSnap := scanSingleLocalEntry(t, localRoot, "note.txt")

		acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-mv2", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp, err := res.Store.CreateMapping(ctx, state.Mapping{
			ID:        "m-mv2",
			AccountID: acct.ID,
			LocalRoot: localRoot,
			Mode:      state.ModeTwoWay,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}
		baseEntry := state.Entry{MappingID: mp.ID, RelPath: "note.txt", Kind: state.EntryKindFile, LocalFileID: srcSnap.LocalFileID, RemoteID: "r-note", Size: srcSnap.Size, LocalMtimeNS: toUnixNano(srcSnap.ModTime), ContentHash: srcSnap.ContentHash, SyncState: "synced"}
		if err := res.Store.UpsertEntry(ctx, baseEntry); err != nil {
			t.Fatalf("UpsertEntry: %v", err)
		}

		bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
		defer func() { _ = bw.Close() }()

		sess := newExecutionSession(executorDeps{
			store:   res.Store,
			batch:   bw,
			bus:     NewProgressBus(),
			backoff: DefaultBackoffPolicy(),
			now:     time.Now,
		}, mp, mockdrive.New(backend.Capabilities{}), []state.Entry{baseEntry}, nil)

		needsRescan, execErr := sess.execute(ctx, []planner.Action{{
			Kind:          planner.MoveLocal,
			RelPath:       "note.txt",
			TargetRelPath: "NOTE.txt",
			Local:         &srcSnap,
			Base:          &baseEntry,
			Remote:        &backend.RemoteEntry{RelPath: "NOTE.txt", RemoteID: "r-note", Size: srcSnap.Size, ContentHash: srcSnap.ContentHash},
		}})
		if execErr != nil {
			t.Fatalf("sess.execute: %v", execErr)
		}
		if needsRescan {
			t.Fatal("expected case-only rename not to abort")
		}
		entries, err := os.ReadDir(localRoot)
		if err != nil || len(entries) != 1 || entries[0].Name() != "NOTE.txt" {
			t.Fatalf("expected renamed entry NOTE.txt, got %+v (err=%v)", entries, err)
		}
	})
}

func TestExecuteMoveLocal_PreservesBaseOnConcurrentLocalEditBeforeCrash(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	defer func() { _ = res.Store.Close() }()

	localRoot := filepath.Join(dir, "sync")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	oldPath := filepath.Join(localRoot, "old.txt")
	if err := os.WriteFile(oldPath, []byte("v1"), 0o644); err != nil {
		t.Fatalf("WriteFile v1: %v", err)
	}
	snapV1 := scanSingleLocalEntry(t, localRoot, "old.txt")
	remTime := time.Now().Add(-time.Minute).UTC().Truncate(time.Second)

	acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-bmv", Provider: "mockdrive", CredentialKey: "k"})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	mp, err := res.Store.CreateMapping(ctx, state.Mapping{
		ID:        "m-bmv",
		AccountID: acct.ID,
		LocalRoot: localRoot,
		Mode:      state.ModeTwoWay,
	})
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}
	oldBase := state.Entry{
		MappingID:     mp.ID,
		RelPath:       "old.txt",
		Kind:          state.EntryKindFile,
		LocalFileID:   snapV1.LocalFileID,
		RemoteID:      "r-1",
		Size:          snapV1.Size,
		LocalMtimeNS:  toUnixNano(snapV1.ModTime),
		RemoteMtimeNS: toUnixNano(remTime),
		RemoteETag:    "etag-v1",
		ContentHash:   snapV1.ContentHash,
		SyncState:     "synced",
	}
	if err := res.Store.UpsertEntry(ctx, oldBase); err != nil {
		t.Fatalf("UpsertEntry: %v", err)
	}

	// Local edit occurred on old.txt before remote moved old.txt -> new.txt.
	if err := os.WriteFile(oldPath, []byte("v2-unsynced-local-edit"), 0o644); err != nil {
		t.Fatalf("WriteFile v2: %v", err)
	}
	snapV2 := scanSingleLocalEntry(t, localRoot, "old.txt")

	bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
	defer func() { _ = bw.Close() }()

	sess := newExecutionSession(executorDeps{
		store:   res.Store,
		batch:   bw,
		bus:     NewProgressBus(),
		backoff: DefaultBackoffPolicy(),
		now:     time.Now,
	}, mp, mockdrive.New(backend.Capabilities{}), []state.Entry{oldBase}, nil)

	// Execute MoveLocal alone (models daemon crash before follow-up Upload runs).
	moveAct := planner.Action{
		Kind:          planner.MoveLocal,
		RelPath:       "old.txt",
		TargetRelPath: "new.txt",
		Local:         &snapV2,
		Base:          &oldBase,
		Remote: &backend.RemoteEntry{
			RelPath:     "new.txt",
			RemoteID:    "r-1",
			Size:        oldBase.Size,
			ModTime:     remTime,
			ETag:        "etag-v1",
			ContentHash: oldBase.ContentHash,
		},
	}
	if _, err := sess.execute(ctx, []planner.Action{moveAct}); err != nil {
		t.Fatalf("sess.execute: %v", err)
	}

	got, err := res.Store.GetEntry(ctx, mp.ID, "new.txt")
	if err != nil {
		t.Fatalf("GetEntry(new.txt): %v", err)
	}
	if got.Size != oldBase.Size || got.LocalMtimeNS != oldBase.LocalMtimeNS || got.ContentHash != oldBase.ContentHash {
		t.Fatalf("Base clobbered dirty local metadata on MoveLocal: got size=%d mtime=%d hash=%s, want size=%d mtime=%d hash=%s",
			got.Size, got.LocalMtimeNS, got.ContentHash, oldBase.Size, oldBase.LocalMtimeNS, oldBase.ContentHash)
	}
	if _, err := res.Store.GetEntry(ctx, mp.ID, "old.txt"); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("expected old Base path removed, err=%v", err)
	}
	if body, err := os.ReadFile(filepath.Join(localRoot, "new.txt")); err != nil || string(body) != "v2-unsynced-local-edit" {
		t.Fatalf("moved file content mismatch: got %q (err=%v)", string(body), err)
	}
}

func TestRollbackSwap_AbortsWithoutOverwritingConcurrentLocalFile(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	defer func() { _ = res.Store.Close() }()

	localRoot := filepath.Join(dir, "sync")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localRoot, "a.txt"), []byte("orig-a"), 0o644); err != nil {
		t.Fatalf("WriteFile a: %v", err)
	}
	if err := os.WriteFile(filepath.Join(localRoot, "b.txt"), []byte("orig-b"), 0o644); err != nil {
		t.Fatalf("WriteFile b: %v", err)
	}
	snapA := scanSingleLocalEntry(t, localRoot, "a.txt")
	snapB := scanSingleLocalEntry(t, localRoot, "b.txt")

	acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-swp", Provider: "mockdrive", CredentialKey: "k"})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	mp, err := res.Store.CreateMapping(ctx, state.Mapping{
		ID:        "m-swp",
		AccountID: acct.ID,
		LocalRoot: localRoot,
		Mode:      state.ModeTwoWay,
	})
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}
	baseA := state.Entry{MappingID: mp.ID, RelPath: "a.txt", Kind: state.EntryKindFile, LocalFileID: snapA.LocalFileID, RemoteID: "r-a", Size: snapA.Size, LocalMtimeNS: toUnixNano(snapA.ModTime), ContentHash: snapA.ContentHash, SyncState: "synced"}
	baseB := state.Entry{MappingID: mp.ID, RelPath: "b.txt", Kind: state.EntryKindFile, LocalFileID: snapB.LocalFileID, RemoteID: "r-b", Size: snapB.Size, LocalMtimeNS: toUnixNano(snapB.ModTime), ContentHash: snapB.ContentHash, SyncState: "synced"}
	for _, e := range []state.Entry{baseA, baseB} {
		if err := res.Store.UpsertEntry(ctx, e); err != nil {
			t.Fatalf("UpsertEntry: %v", err)
		}
	}

	bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
	defer func() { _ = bw.Close() }()

	sess := newExecutionSession(executorDeps{
		store:   res.Store,
		batch:   bw,
		bus:     NewProgressBus(),
		backoff: DefaultBackoffPolicy(),
		now:     time.Now,
	}, mp, mockdrive.New(backend.Capabilities{}), []state.Entry{baseA, baseB}, nil)

	step1 := planner.Action{Kind: planner.MoveLocal, RelPath: "a.txt", TargetRelPath: ".insync-alt.tmp.swap-1", Local: &snapA, Base: &baseA}
	step2 := planner.Action{Kind: planner.MoveLocal, RelPath: "b.txt", TargetRelPath: "a.txt", Local: &snapB, Base: &baseB}
	step3 := planner.Action{Kind: planner.MoveLocal, RelPath: ".insync-alt.tmp.swap-1", TargetRelPath: "b.txt", Local: &snapA, Base: &baseA}

	if err := sess.executeMoveLocal(ctx, step1); err != nil {
		t.Fatalf("step1: %v", err)
	}
	if err := sess.executeMoveLocal(ctx, step2); err != nil {
		t.Fatalf("step2: %v", err)
	}

	// User creates a brand-new b.txt before step3 finishes; both step3 and rollbackSwap must abort without overwriting it.
	if err := os.WriteFile(filepath.Join(localRoot, "b.txt"), []byte("concurrent-user-b"), 0o644); err != nil {
		t.Fatalf("WriteFile concurrent b: %v", err)
	}

	if _, execErr := sess.execute(ctx, []planner.Action{step3}); execErr == nil {
		t.Fatal("expected step3 + rollback to report collision error")
	}
	if gotB, err := os.ReadFile(filepath.Join(localRoot, "b.txt")); err != nil || string(gotB) != "concurrent-user-b" {
		t.Fatalf("concurrent b.txt was overwritten during swap rollback: got %q (err=%v)", string(gotB), err)
	}
	if gotA, err := os.ReadFile(filepath.Join(localRoot, "a.txt")); err != nil || string(gotA) != "orig-b" {
		t.Fatalf("expected a.txt to retain orig-b, got %q (err=%v)", string(gotA), err)
	}
	if gotSwap, err := os.ReadFile(filepath.Join(localRoot, ".insync-alt.tmp.swap-1")); err != nil || string(gotSwap) != "orig-a" {
		t.Fatalf("expected swap staging file to remain intact, got %q (err=%v)", string(gotSwap), err)
	}
}

type rescanCapRaceStore struct {
	*mockdrive.MockDrive
	localRoot string
	pass      atomic.Int32
}

func (s *rescanCapRaceStore) List(ctx context.Context, rootRel string) ([]backend.RemoteEntry, error) {
	k := s.pass.Add(1)
	if int(k) <= maxFollowupRescans {
		name := fmt.Sprintf("item-%d.txt", k)
		_, _ = s.MockDrive.Upload(ctx, name, strings.NewReader("remote-"+name), int64(len("remote-"+name)), time.Now(), nil)
	}
	return s.MockDrive.List(ctx, rootRel)
}

func (s *rescanCapRaceStore) Download(ctx context.Context, remPath string, dst io.Writer, onProgress backend.ProgressFunc) (backend.RemoteEntry, error) {
	// Write a colliding local file right before returning so guarded Download commit triggers errLocalVanished.
	localPath := filepath.Join(s.localRoot, filepath.FromSlash(path.Base(remPath)))
	_ = os.WriteFile(localPath, []byte("concurrent-local-"+remPath), 0o644)
	return s.MockDrive.Download(ctx, remPath, dst, onProgress)
}

func TestActor_RunReconcile_ReenqueuesTriggerWhenRescanCapReached(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	defer func() { _ = res.Store.Close() }()

	localRoot := filepath.Join(dir, "sync")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-cap", Provider: "mockdrive", CredentialKey: "k"})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	mp, err := res.Store.CreateMapping(ctx, state.Mapping{
		ID:             "m-cap",
		AccountID:      acct.ID,
		LocalRoot:      localRoot,
		Mode:           state.ModeTwoWay,
		ConflictPolicy: state.PolicyQueue,
	})
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}

	bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
	defer func() { _ = bw.Close() }()

	raceStore := &rescanCapRaceStore{
		MockDrive: mockdrive.New(backend.Capabilities{SupportsHash: true}),
		localRoot: localRoot,
	}
	coord := &Coordinator{
		store:       res.Store,
		batchWriter: bw,
		bus:         NewProgressBus(),
		backoff:     DefaultBackoffPolicy(),
		workerCount: 1,
		now:         time.Now,
		states:      make(map[string]string),
	}
	actor := &mappingActor{
		coord:          coord,
		mappingID:      mp.ID,
		localRoot:      localRoot,
		remote:         raceStore,
		triggerCh:      make(chan struct{}, 1),
		unsyncWarnings: make(map[string]string),
		actorCtx:       ctx,
	}

	if err := actor.runReconcile(ctx, "full_reconcile"); err != nil {
		t.Fatalf("runReconcile: %v", err)
	}
	if got := int(raceStore.pass.Load()); got != maxFollowupRescans {
		t.Fatalf("expected %d followup passes, got %d", maxFollowupRescans, got)
	}
	select {
	case <-actor.triggerCh:
	default:
		t.Fatal("expected runReconcile to re-enqueue triggerCh when maxFollowupRescans exits with needsRescan=true")
	}
	actor.triggerMu.Lock()
	forced := actor.pendingForceTrigger
	actor.triggerMu.Unlock()
	if !forced {
		t.Fatal("expected pendingForceTrigger=true when trigger re-enqueued after rescan cap")
	}
}

type uploadMidMutationStore struct {
	*mockdrive.MockDrive
	mu       sync.Mutex
	fired    bool
	onUpload func(relPath string)
}

func (s *uploadMidMutationStore) Upload(ctx context.Context, remoteRelPath string, r io.Reader, size int64, modTime time.Time, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	entry, err := s.MockDrive.Upload(ctx, remoteRelPath, r, size, modTime, progress)
	if err != nil {
		return entry, err
	}
	s.mu.Lock()
	cb := s.onUpload
	shouldRun := cb != nil && !s.fired
	if shouldRun {
		s.fired = true
	}
	s.mu.Unlock()
	if shouldRun {
		cb(remoteRelPath)
	}
	return entry, nil
}

func TestExecuteUpload_ConcurrentLocalMutation_PersistsBaseAndConverges(t *testing.T) {
	t.Run("backup_mode_new_file_grows_mid_upload", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("state.Open: %v", err)
		}
		defer func() { _ = res.Store.Close() }()

		localRoot := filepath.Join(dir, "sync")
		if err := os.MkdirAll(localRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		localPath := filepath.Join(localRoot, "keep-local.txt")
		if err := os.WriteFile(localPath, nil, 0o644); err != nil {
			t.Fatalf("WriteFile(initial empty): %v", err)
		}

		acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-up-bak", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp, err := res.Store.CreateMapping(ctx, state.Mapping{
			ID:             "m-up-bak",
			AccountID:      acct.ID,
			LocalRoot:      localRoot,
			Mode:           state.ModeBackup,
			ConflictPolicy: state.PolicyQueue,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}

		bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
		defer func() { _ = bw.Close() }()

		drv := &uploadMidMutationStore{
			MockDrive: mockdrive.New(backend.Capabilities{SupportsHash: true}),
			onUpload: func(relPath string) {
				if relPath == "keep-local.txt" {
					_ = os.WriteFile(localPath, []byte("original-keep-v1"), 0o644)
				}
			},
		}
		coord := &Coordinator{
			store:       res.Store,
			batchWriter: bw,
			bus:         NewProgressBus(),
			backoff:     DefaultBackoffPolicy(),
			workerCount: 1,
			now:         time.Now,
			states:      make(map[string]string),
		}
		actor := &mappingActor{
			coord:          coord,
			mappingID:      mp.ID,
			localRoot:      localRoot,
			remote:         drv,
			triggerCh:      make(chan struct{}, 1),
			unsyncWarnings: make(map[string]string),
			actorCtx:       ctx,
		}

		if err := actor.runReconcile(ctx, "full_reconcile"); err != nil {
			t.Fatalf("runReconcile: %v", err)
		}

		var remoteBuf bytes.Buffer
		if _, err := drv.Download(ctx, "keep-local.txt", &remoteBuf, nil); err != nil {
			t.Fatalf("Download(keep-local.txt): %v", err)
		}
		if remoteBuf.String() != "original-keep-v1" {
			t.Fatalf("remote keep-local.txt = %q, want %q", remoteBuf.String(), "original-keep-v1")
		}
		conflicts, err := res.Store.ListConflicts(ctx, mp.ID, state.ConflictPending)
		if err != nil {
			t.Fatalf("ListConflicts: %v", err)
		}
		if len(conflicts) != 0 {
			t.Fatalf("expected 0 pending conflicts, got %+v", conflicts)
		}
		ent, err := res.Store.GetEntry(ctx, mp.ID, "keep-local.txt")
		if err != nil {
			t.Fatalf("GetEntry(keep-local.txt): %v", err)
		}
		if ent.Size != int64(len("original-keep-v1")) {
			t.Fatalf("base entry Size = %d, want %d", ent.Size, len("original-keep-v1"))
		}
	})

	t.Run("two_way_new_file_deleted_mid_upload", func(t *testing.T) {
		ctx := context.Background()
		dir := t.TempDir()
		res, err := state.Open(ctx, filepath.Join(dir, "state.db"))
		if err != nil {
			t.Fatalf("state.Open: %v", err)
		}
		defer func() { _ = res.Store.Close() }()

		localRoot := filepath.Join(dir, "sync")
		if err := os.MkdirAll(localRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		localPath := filepath.Join(localRoot, "ephemeral.txt")
		if err := os.WriteFile(localPath, []byte("temp-data"), 0o644); err != nil {
			t.Fatalf("WriteFile(ephemeral.txt): %v", err)
		}

		acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "a-up-del", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp, err := res.Store.CreateMapping(ctx, state.Mapping{
			ID:             "m-up-del",
			AccountID:      acct.ID,
			LocalRoot:      localRoot,
			Mode:           state.ModeTwoWay,
			ConflictPolicy: state.PolicyQueue,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}

		bw := state.NewBatchWriter(res.Store, 100, 10*time.Millisecond)
		defer func() { _ = bw.Close() }()

		var removeErr error
		drv := &uploadMidMutationStore{
			MockDrive: mockdrive.New(backend.Capabilities{SupportsHash: true}),
			onUpload: func(relPath string) {
				if relPath == "ephemeral.txt" {
					removeErr = os.Remove(localPath)
				}
			},
		}
		coord := &Coordinator{
			store:       res.Store,
			batchWriter: bw,
			bus:         NewProgressBus(),
			backoff:     DefaultBackoffPolicy(),
			workerCount: 1,
			now:         time.Now,
			states:      make(map[string]string),
		}
		actor := &mappingActor{
			coord:          coord,
			mappingID:      mp.ID,
			localRoot:      localRoot,
			remote:         drv,
			triggerCh:      make(chan struct{}, 1),
			unsyncWarnings: make(map[string]string),
			actorCtx:       ctx,
		}

		if err := actor.runReconcile(ctx, "full_reconcile"); err != nil {
			t.Fatalf("runReconcile: %v", err)
		}
		if removeErr != nil {
			t.Fatalf("os.Remove mid-upload: %v", removeErr)
		}

		if _, err := os.Lstat(localPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected local ephemeral.txt to remain deleted, stat err=%v", err)
		}
		if _, err := drv.Stat(ctx, "ephemeral.txt"); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("expected remote ephemeral.txt to be deleted, stat err=%v", err)
		}
		if _, err := res.Store.GetEntry(ctx, mp.ID, "ephemeral.txt"); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("expected Base entry ephemeral.txt to be deleted, err=%v", err)
		}
		conflicts, err := res.Store.ListConflicts(ctx, mp.ID, state.ConflictPending)
		if err != nil {
			t.Fatalf("ListConflicts: %v", err)
		}
		if len(conflicts) != 0 {
			t.Fatalf("expected 0 pending conflicts, got %+v", conflicts)
		}
	})
}
