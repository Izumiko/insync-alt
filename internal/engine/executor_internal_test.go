package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/planner"
	"insync-alt/internal/state"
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
