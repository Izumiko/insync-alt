package engine_test

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/engine"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/planner"
	"insync-alt/internal/state"
	"insync-alt/tests/mockdrive"
)

type listTargetCall struct {
	Root         string
	IncludePaths []string
}

type spyRemoteDrive struct {
	inner *mockdrive.MockDrive

	mu          sync.Mutex
	uploads     []string
	mkdirs      []string
	moves       []string
	deletes     []string
	lists       []string
	stats       []string
	downloads   []string
	listTargets []listTargetCall
}

func newSpyRemoteDrive(inner *mockdrive.MockDrive) *spyRemoteDrive {
	return &spyRemoteDrive{inner: inner}
}

func (s *spyRemoteDrive) Capabilities() backend.Capabilities {
	return s.inner.Capabilities()
}

func (s *spyRemoteDrive) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	s.mu.Lock()
	s.lists = append(s.lists, remoteRelRoot)
	s.mu.Unlock()
	return s.inner.List(ctx, remoteRelRoot)
}

func (s *spyRemoteDrive) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	s.mu.Lock()
	s.stats = append(s.stats, remoteRelPath)
	s.mu.Unlock()
	return s.inner.Stat(ctx, remoteRelPath)
}

func (s *spyRemoteDrive) Upload(ctx context.Context, remoteRelPath string, r io.Reader, size int64, modTime time.Time, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	s.mu.Lock()
	s.uploads = append(s.uploads, remoteRelPath)
	s.mu.Unlock()
	return s.inner.Upload(ctx, remoteRelPath, r, size, modTime, progress)
}

func (s *spyRemoteDrive) Download(ctx context.Context, remoteRelPath string, w io.Writer, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	s.mu.Lock()
	s.downloads = append(s.downloads, remoteRelPath)
	s.mu.Unlock()
	return s.inner.Download(ctx, remoteRelPath, w, progress)
}

func (s *spyRemoteDrive) Move(ctx context.Context, fromRelPath, toRelPath string) (backend.RemoteEntry, error) {
	s.mu.Lock()
	s.moves = append(s.moves, fromRelPath+"->"+toRelPath)
	s.mu.Unlock()
	return s.inner.Move(ctx, fromRelPath, toRelPath)
}

func (s *spyRemoteDrive) Mkdir(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	s.mu.Lock()
	s.mkdirs = append(s.mkdirs, remoteRelPath)
	s.mu.Unlock()
	return s.inner.Mkdir(ctx, remoteRelPath)
}

func (s *spyRemoteDrive) Delete(ctx context.Context, remoteRelPath string) error {
	s.mu.Lock()
	s.deletes = append(s.deletes, remoteRelPath)
	s.mu.Unlock()
	return s.inner.Delete(ctx, remoteRelPath)
}

func (s *spyRemoteDrive) WatchChanges(ctx context.Context) (<-chan backend.ChangeEvent, error) {
	return s.inner.WatchChanges(ctx)
}

func (s *spyRemoteDrive) assertZeroMutations(t *testing.T) {
	t.Helper()
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.uploads)+len(s.mkdirs)+len(s.moves)+len(s.deletes) != 0 {
		t.Fatalf("expected 0 remote mutations, got uploads=%v mkdirs=%v moves=%v deletes=%v",
			s.uploads, s.mkdirs, s.moves, s.deletes)
	}
}

func (s *spyRemoteDrive) snapshotCounts() (lists, stats, downloads int, listTargets []listTargetCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.lists), len(s.stats), len(s.downloads), slices.Clone(s.listTargets)
}

func (s *spyRemoteDrive) snapshotCalls() (lists, stats []string, listTargets []listTargetCall) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.lists), slices.Clone(s.stats), slices.Clone(s.listTargets)
}

type spyTargetedDrive struct {
	*spyRemoteDrive
}

func (s *spyTargetedDrive) ListTargets(ctx context.Context, remoteRelRoot string, includePaths []string) ([]backend.RemoteEntry, error) {
	s.mu.Lock()
	s.listTargets = append(s.listTargets, listTargetCall{
		Root:         remoteRelRoot,
		IncludePaths: slices.Clone(includePaths),
	})
	s.mu.Unlock()

	seen := make(map[string]struct{})
	var out []backend.RemoteEntry
	add := func(e backend.RemoteEntry) {
		if _, ok := seen[e.RelPath]; ok {
			return
		}
		seen[e.RelPath] = struct{}{}
		out = append(out, e)
	}

	for _, inc := range includePaths {
		full := inc
		if remoteRelRoot != "" {
			full = remoteRelRoot + "/" + inc
		}
		st, err := s.inner.Stat(ctx, full)
		if errors.Is(err, backend.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		add(st)
		if st.IsDir {
			sub, err := s.inner.List(ctx, full)
			if err != nil && !errors.Is(err, backend.ErrNotFound) {
				return nil, err
			}
			for _, item := range sub {
				add(item)
			}
		}
		parts := strings.Split(inc, "/")
		for i := 1; i < len(parts); i++ {
			ancRel := strings.Join(parts[:i], "/")
			fullAnc := ancRel
			if remoteRelRoot != "" {
				fullAnc = remoteRelRoot + "/" + ancRel
			}
			if _, ok := seen[fullAnc]; ok {
				continue
			}
			ancSt, err := s.inner.Stat(ctx, fullAnc)
			if errors.Is(err, backend.ErrNotFound) {
				add(backend.RemoteEntry{
					RelPath: fullAnc,
					NormKey: pathutil.NormKey(fullAnc),
					IsDir:   true,
				})
				continue
			}
			if err != nil {
				return nil, err
			}
			add(ancSt)
		}
	}
	slices.SortFunc(out, func(a, b backend.RemoteEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out, nil
}

func TestEngineDownloadMode_ZeroRemoteMutationsAndSafety(t *testing.T) {
	noNotifyCaps := func() backend.Capabilities {
		c := defaultCaps()
		c.SupportsChangeNotify = false
		return c
	}

	t.Run("remote create edit move delete with DownloadDeleteLocal false and true", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-dl-crud", "map-dl-crud", state.ModeDownload, state.PolicyQueue, false, noNotifyCaps())
		spy := newSpyRemoteDrive(drv)
		h.setRemoteStore(mp.ID, spy)

		t0 := time.Now().UTC().Add(-10 * time.Second)
		if _, err := drv.SimulateEdit("a.txt", []byte("v1"), t0); err != nil {
			t.Fatalf("SimulateEdit a.txt: %v", err)
		}
		if _, err := drv.SimulateEdit("dir/b.txt", []byte("b1"), t0); err != nil {
			t.Fatalf("SimulateEdit dir/b.txt: %v", err)
		}

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if got, ok := readLocalFile(t, mp.LocalRoot, "a.txt"); !ok || got != "v1" {
			t.Fatalf("local a.txt = %q (ok=%v), want v1", got, ok)
		}
		if got, ok := readLocalFile(t, mp.LocalRoot, "dir/b.txt"); !ok || got != "b1" {
			t.Fatalf("local dir/b.txt = %q (ok=%v), want b1", got, ok)
		}

		// Remote edit and remote move.
		if _, err := drv.SimulateEdit("a.txt", []byte("v2"), t0.Add(2*time.Second)); err != nil {
			t.Fatalf("SimulateEdit a.txt v2: %v", err)
		}
		if _, err := drv.SimulateRename("dir/b.txt", "dir/b_moved.txt"); err != nil {
			t.Fatalf("SimulateRename dir/b.txt: %v", err)
		}
		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("TriggerScan edit+move: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if got, ok := readLocalFile(t, mp.LocalRoot, "a.txt"); !ok || got != "v2" {
			t.Fatalf("local a.txt after remote edit = %q (ok=%v), want v2", got, ok)
		}
		if _, ok := readLocalFile(t, mp.LocalRoot, "dir/b.txt"); ok {
			t.Fatal("expected local dir/b.txt moved away")
		}
		if got, ok := readLocalFile(t, mp.LocalRoot, "dir/b_moved.txt"); !ok || got != "b1" {
			t.Fatalf("local dir/b_moved.txt = %q (ok=%v), want b1", got, ok)
		}

		// Remote delete with DownloadDeleteLocal=false: local file retained, Base row removed.
		if err := drv.SimulateDelete("a.txt"); err != nil {
			t.Fatalf("SimulateDelete a.txt: %v", err)
		}
		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("TriggerScan delete: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if got, ok := readLocalFile(t, mp.LocalRoot, "a.txt"); !ok || got != "v2" {
			t.Fatalf("expected local a.txt retained when DownloadDeleteLocal=false, got %q (ok=%v)", got, ok)
		}
		if _, err := h.store.GetEntry(h.ctx, mp.ID, "a.txt"); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("expected Base row a.txt deleted, got err=%v", err)
		}

		// Switch mapping to DownloadDeleteLocal=true and sync two more files.
		mp.DownloadDeleteLocal = true
		if _, err := h.store.UpdateMapping(h.ctx, mp); err != nil {
			t.Fatalf("UpdateMapping: %v", err)
		}
		if err := coord.ReloadMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ReloadMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if _, err := drv.SimulateEdit("clean.txt", []byte("clean-v1"), t0); err != nil {
			t.Fatalf("SimulateEdit clean.txt: %v", err)
		}
		if _, err := drv.SimulateEdit("dirty.txt", []byte("dirty-v1"), t0); err != nil {
			t.Fatalf("SimulateEdit dirty.txt: %v", err)
		}
		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("TriggerScan sync clean+dirty: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if err := coord.PauseMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("PauseMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StatePaused, 5*time.Second)

		writeLocalFile(t, mp.LocalRoot, "dirty.txt", "dirty-local-edit")
		if err := drv.SimulateDelete("clean.txt"); err != nil {
			t.Fatalf("SimulateDelete clean.txt: %v", err)
		}
		if err := drv.SimulateDelete("dirty.txt"); err != nil {
			t.Fatalf("SimulateDelete dirty.txt: %v", err)
		}

		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateConflict, 10*time.Second)

		if _, ok := readLocalFile(t, mp.LocalRoot, "clean.txt"); ok {
			t.Fatal("expected clean.txt deleted locally when DownloadDeleteLocal=true")
		}
		if _, err := h.store.GetEntry(h.ctx, mp.ID, "clean.txt"); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("expected Base row clean.txt deleted, err=%v", err)
		}
		if got, ok := readLocalFile(t, mp.LocalRoot, "dirty.txt"); !ok || got != "dirty-local-edit" {
			t.Fatalf("expected modified dirty.txt preserved locally, got %q (ok=%v)", got, ok)
		}
		conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending)
		if err != nil || len(conflicts) != 1 || conflicts[0].RelPath != "dirty.txt" || conflicts[0].Kind != planner.ConflictLocalEditRemoteDelete {
			t.Fatalf("expected 1 local_edit_remote_delete conflict for dirty.txt, got %+v (err=%v)", conflicts, err)
		}
		spy.assertZeroMutations(t)
	})

	t.Run("local edits and local moves never upload or move on remote", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-dl-local", "map-dl-local", state.ModeDownload, state.PolicyQueue, false, noNotifyCaps())
		spy := newSpyRemoteDrive(drv)
		h.setRemoteStore(mp.ID, spy)

		t0 := time.Now().UTC().Add(-5 * time.Second)
		if _, err := drv.SimulateEdit("keep.txt", []byte("remote-v1"), t0); err != nil {
			t.Fatalf("SimulateEdit keep.txt: %v", err)
		}
		if _, err := drv.SimulateEdit("moveme.txt", []byte("orig"), t0); err != nil {
			t.Fatalf("SimulateEdit moveme.txt: %v", err)
		}

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if err := coord.PauseMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("PauseMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StatePaused, 5*time.Second)

		writeLocalFile(t, mp.LocalRoot, "keep.txt", "local-edit")
		if err := os.Rename(filepath.Join(mp.LocalRoot, "moveme.txt"), filepath.Join(mp.LocalRoot, "moved-locally.txt")); err != nil {
			t.Fatalf("os.Rename: %v", err)
		}
		writeLocalFile(t, mp.LocalRoot, "notes.txt", "local-only")

		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if got, ok := readLocalFile(t, mp.LocalRoot, "keep.txt"); !ok || got != "local-edit" {
			t.Fatalf("local keep.txt = %q (ok=%v), want local-edit", got, ok)
		}
		if b, ok := readRemoteBytes(t, drv, "keep.txt"); !ok || string(b) != "remote-v1" {
			t.Fatalf("remote keep.txt = %q (ok=%v), want remote-v1", string(b), ok)
		}
		if got, ok := readLocalFile(t, mp.LocalRoot, "moveme.txt"); !ok || got != "orig" {
			t.Fatalf("expected moveme.txt re-downloaded locally, got %q (ok=%v)", got, ok)
		}
		if got, ok := readLocalFile(t, mp.LocalRoot, "moved-locally.txt"); !ok || got != "orig" {
			t.Fatalf("expected moved-locally.txt retained locally, got %q (ok=%v)", got, ok)
		}
		if _, ok := readRemoteBytes(t, drv, "moved-locally.txt"); ok {
			t.Fatal("moved-locally.txt must never appear on remote")
		}
		if _, ok := readRemoteBytes(t, drv, "notes.txt"); ok {
			t.Fatal("notes.txt must never be uploaded to remote")
		}
		spy.assertZeroMutations(t)
	})

	t.Run("PolicyAutoRename local conflict renames local copy without uploading", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-dl-auto", "map-dl-auto", state.ModeDownload, state.PolicyAutoRename, false, noNotifyCaps())
		mp.DownloadDeleteLocal = true
		if _, err := h.store.UpdateMapping(h.ctx, mp); err != nil {
			t.Fatalf("UpdateMapping: %v", err)
		}
		spy := newSpyRemoteDrive(drv)
		h.setRemoteStore(mp.ID, spy)

		t0 := time.Now().UTC().Add(-5 * time.Second)
		if _, err := drv.SimulateEdit("edit.txt", []byte("base"), t0); err != nil {
			t.Fatalf("SimulateEdit edit.txt: %v", err)
		}
		if _, err := drv.SimulateEdit("del.txt", []byte("base-del"), t0); err != nil {
			t.Fatalf("SimulateEdit del.txt: %v", err)
		}

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if err := coord.PauseMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("PauseMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StatePaused, 5*time.Second)

		writeLocalFile(t, mp.LocalRoot, "edit.txt", "local-v2")
		if _, err := drv.SimulateEdit("edit.txt", []byte("remote-v2"), t0.Add(2*time.Second)); err != nil {
			t.Fatalf("SimulateEdit edit.txt v2: %v", err)
		}
		writeLocalFile(t, mp.LocalRoot, "del.txt", "local-del-edit")
		if err := drv.SimulateDelete("del.txt"); err != nil {
			t.Fatalf("SimulateDelete del.txt: %v", err)
		}

		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if got, ok := readLocalFile(t, mp.LocalRoot, "edit.txt"); !ok || got != "remote-v2" {
			t.Fatalf("local edit.txt = %q (ok=%v), want remote-v2", got, ok)
		}
		if _, ok := readLocalFile(t, mp.LocalRoot, "del.txt"); ok {
			t.Fatal("expected del.txt renamed away from original path")
		}
		if _, err := h.store.GetEntry(h.ctx, mp.ID, "del.txt"); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("expected Base row del.txt deleted after auto-rename, err=%v", err)
		}

		var foundEditCopy, foundDelCopy bool
		entries, err := os.ReadDir(mp.LocalRoot)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		for _, de := range entries {
			name := de.Name()
			if strings.HasPrefix(name, "edit (conflict testhost ") {
				b, _ := readLocalFile(t, mp.LocalRoot, name)
				if b == "local-v2" {
					foundEditCopy = true
				}
			}
			if strings.HasPrefix(name, "del (conflict testhost ") {
				b, _ := readLocalFile(t, mp.LocalRoot, name)
				if b == "local-del-edit" {
					foundDelCopy = true
				}
			}
		}
		if !foundEditCopy || !foundDelCopy {
			t.Fatalf("missing local conflict copies: edit=%v del=%v", foundEditCopy, foundDelCopy)
		}
		if snap := drv.Snapshot(); len(snap) != 1 || snap[0].RelPath != "edit.txt" {
			t.Fatalf("remote must only contain edit.txt, got %+v", snap)
		}

		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("second TriggerScan: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)
		spy.assertZeroMutations(t)
	})

	t.Run("ResolveConflict allows keep_remote and keep_both without remote writes and rejects keep_local", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-dl-res", "map-dl-res", state.ModeDownload, state.PolicyQueue, false, noNotifyCaps())
		mp.DownloadDeleteLocal = true
		if _, err := h.store.UpdateMapping(h.ctx, mp); err != nil {
			t.Fatalf("UpdateMapping: %v", err)
		}
		spy := newSpyRemoteDrive(drv)
		h.setRemoteStore(mp.ID, spy)

		t0 := time.Now().UTC().Add(-5 * time.Second)
		for _, name := range []string{"r.txt", "b.txt", "l.txt", "d_rem.txt", "d_both.txt"} {
			if _, err := drv.SimulateEdit(name, []byte("v1"), t0); err != nil {
				t.Fatalf("SimulateEdit(%s): %v", name, err)
			}
		}

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if err := coord.PauseMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("PauseMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StatePaused, 5*time.Second)

		for _, name := range []string{"r.txt", "b.txt", "l.txt"} {
			writeLocalFile(t, mp.LocalRoot, name, "local-v2")
			if _, err := drv.SimulateEdit(name, []byte("remote-v2"), t0.Add(2*time.Second)); err != nil {
				t.Fatalf("SimulateEdit(%s): %v", name, err)
			}
		}
		for _, name := range []string{"d_rem.txt", "d_both.txt"} {
			writeLocalFile(t, mp.LocalRoot, name, "local-v2")
			if err := drv.SimulateDelete(name); err != nil {
				t.Fatalf("SimulateDelete(%s): %v", name, err)
			}
		}

		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateConflict, 10*time.Second)

		conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending)
		if err != nil || len(conflicts) != 5 {
			t.Fatalf("expected 5 pending conflicts, got %+v (err=%v)", conflicts, err)
		}
		byPath := make(map[string]state.Conflict, len(conflicts))
		for _, c := range conflicts {
			byPath[c.RelPath] = c
		}

		if err := coord.ResolveConflict(h.ctx, byPath["l.txt"].ID, "keep_local"); err == nil {
			t.Fatal("expected error calling ResolveConflict(..., keep_local) in download mode")
		}
		if gotC, err := h.store.GetConflict(h.ctx, byPath["l.txt"].ID); err != nil || gotC.Status != state.ConflictPending {
			t.Fatalf("expected l.txt conflict to remain pending, got %+v (err=%v)", gotC, err)
		}
		if gotL, ok := readLocalFile(t, mp.LocalRoot, "l.txt"); !ok || gotL != "local-v2" {
			t.Fatalf("expected local l.txt unchanged after rejected keep_local, got %q (ok=%v)", gotL, ok)
		}
		if gotR, ok := readRemoteBytes(t, drv, "l.txt"); !ok || string(gotR) != "remote-v2" {
			t.Fatalf("expected remote l.txt unchanged after rejected keep_local, got %q (ok=%v)", string(gotR), ok)
		}

		if err := coord.ResolveConflict(h.ctx, byPath["l.txt"].ID, "keep_remote"); err != nil {
			t.Fatalf("ResolveConflict(l.txt, keep_remote): %v", err)
		}
		if err := coord.ResolveConflict(h.ctx, byPath["r.txt"].ID, "keep_remote"); err != nil {
			t.Fatalf("ResolveConflict(r.txt, keep_remote): %v", err)
		}
		if err := coord.ResolveConflict(h.ctx, byPath["b.txt"].ID, "keep_both"); err != nil {
			t.Fatalf("ResolveConflict(b.txt, keep_both): %v", err)
		}
		if err := coord.ResolveConflict(h.ctx, byPath["d_rem.txt"].ID, "keep_remote"); err != nil {
			t.Fatalf("ResolveConflict(d_rem.txt, keep_remote): %v", err)
		}
		if err := coord.ResolveConflict(h.ctx, byPath["d_both.txt"].ID, "keep_both"); err != nil {
			t.Fatalf("ResolveConflict(d_both.txt, keep_both): %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if got, ok := readLocalFile(t, mp.LocalRoot, "r.txt"); !ok || got != "remote-v2" {
			t.Fatalf("local r.txt = %q (ok=%v), want remote-v2", got, ok)
		}
		if got, ok := readLocalFile(t, mp.LocalRoot, "b.txt"); !ok || got != "remote-v2" {
			t.Fatalf("local b.txt = %q (ok=%v), want remote-v2", got, ok)
		}
		if _, ok := readLocalFile(t, mp.LocalRoot, "d_rem.txt"); ok {
			t.Fatal("expected d_rem.txt deleted locally by keep_remote")
		}
		if _, ok := readLocalFile(t, mp.LocalRoot, "d_both.txt"); ok {
			t.Fatal("expected d_both.txt renamed away by keep_both")
		}

		var foundBCopy, foundDBothCopy bool
		entries, err := os.ReadDir(mp.LocalRoot)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		for _, de := range entries {
			if strings.HasPrefix(de.Name(), "b (conflict testhost ") {
				if c, _ := readLocalFile(t, mp.LocalRoot, de.Name()); c == "local-v2" {
					foundBCopy = true
				}
			}
			if strings.HasPrefix(de.Name(), "d_both (conflict testhost ") {
				if c, _ := readLocalFile(t, mp.LocalRoot, de.Name()); c == "local-v2" {
					foundDBothCopy = true
				}
			}
		}
		if !foundBCopy || !foundDBothCopy {
			t.Fatalf("expected conflict copies for b.txt (%v) and d_both.txt (%v)", foundBCopy, foundDBothCopy)
		}
		if snap := drv.Snapshot(); len(snap) != 3 {
			t.Fatalf("expected 3 remote files untouched without conflict copies, got %+v", snap)
		}
		spy.assertZeroMutations(t)
	})

	t.Run("CaseInsensitiveFS path_case_collision under PolicyQueue", func(t *testing.T) {
		h := newTestHarness(t)
		caps := noNotifyCaps()
		caps.CaseSensitive = true
		_, mp, drv := h.createAccountAndMapping("acc-dl-cc-q", "map-dl-cc-q", state.ModeDownload, state.PolicyQueue, false, caps)
		spy := newSpyRemoteDrive(drv)
		h.setRemoteStore(mp.ID, spy)

		if _, _, err := drv.SimulateCaseCollision("Alpha.txt", "alpha.txt", []byte("primary-a"), []byte("secondary-a")); err != nil {
			t.Fatalf("SimulateCaseCollision Alpha: %v", err)
		}
		if _, _, err := drv.SimulateCaseCollision("Beta.txt", "beta.txt", []byte("primary-b"), []byte("secondary-b")); err != nil {
			t.Fatalf("SimulateCaseCollision Beta: %v", err)
		}
		if _, _, err := drv.SimulateCaseCollision("Gamma.txt", "gamma.txt", []byte("primary-g"), []byte("secondary-g")); err != nil {
			t.Fatalf("SimulateCaseCollision Gamma: %v", err)
		}

		coord := h.newCoordinator(func(o *engine.Options) {
			o.CaseInsensitiveFS = boolPtr(true)
		})
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateConflict, 10*time.Second)

		conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending)
		if err != nil || len(conflicts) != 3 {
			t.Fatalf("expected 3 case-collision conflicts, got %+v (err=%v)", conflicts, err)
		}
		byPath := make(map[string]state.Conflict, len(conflicts))
		for _, c := range conflicts {
			if c.Kind != planner.ConflictPathCaseCollision {
				t.Fatalf("unexpected conflict kind %q for %s", c.Kind, c.RelPath)
			}
			byPath[c.RelPath] = c
		}

		// Pause mapping before removing Gamma.txt so watcher does not race with keep_remote restoration.
		if err := coord.PauseMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("PauseMapping: %v", err)
		}
		// Delete local Gamma.txt before resolving gamma.txt with keep_remote to verify primary is re-downloaded if missing.
		if err := os.Remove(filepath.Join(mp.LocalRoot, "Gamma.txt")); err != nil {
			t.Fatalf("Remove Gamma.txt: %v", err)
		}

		if err := coord.ResolveConflict(h.ctx, byPath["alpha.txt"].ID, "keep_remote"); err != nil {
			t.Fatalf("ResolveConflict(alpha.txt, keep_remote): %v", err)
		}
		if err := coord.ResolveConflict(h.ctx, byPath["gamma.txt"].ID, "keep_remote"); err != nil {
			t.Fatalf("ResolveConflict(gamma.txt, keep_remote): %v", err)
		}
		if err := coord.ResolveConflict(h.ctx, byPath["beta.txt"].ID, "keep_both"); err != nil {
			t.Fatalf("ResolveConflict(beta.txt, keep_both): %v", err)
		}
		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if got, ok := readLocalFile(t, mp.LocalRoot, "Alpha.txt"); !ok || got != "primary-a" {
			t.Fatalf("expected Alpha.txt intact locally, got %q (ok=%v)", got, ok)
		}
		if got, ok := readLocalFile(t, mp.LocalRoot, "Gamma.txt"); !ok || got != "primary-g" {
			t.Fatalf("expected missing primary Gamma.txt restored locally, got %q (ok=%v)", got, ok)
		}
		if got, ok := readLocalFile(t, mp.LocalRoot, "Beta.txt"); !ok || got != "primary-b" {
			t.Fatalf("expected Beta.txt intact locally, got %q (ok=%v)", got, ok)
		}
		var foundBetaCopy bool
		entries, err := os.ReadDir(mp.LocalRoot)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		for _, de := range entries {
			if strings.HasPrefix(de.Name(), "beta (conflict testhost ") {
				if c, _ := readLocalFile(t, mp.LocalRoot, de.Name()); c == "secondary-b" {
					foundBetaCopy = true
				}
			}
		}
		if !foundBetaCopy {
			t.Fatal("expected secondary beta.txt downloaded to LocalConflictName")
		}

		alphaBase, err := h.store.GetEntry(h.ctx, mp.ID, "alpha.txt")
		if err != nil || alphaBase.SyncState != "case_collision_ignored" {
			t.Fatalf("alpha.txt Base = %+v (err=%v), want SyncState=case_collision_ignored", alphaBase, err)
		}
		gammaBase, err := h.store.GetEntry(h.ctx, mp.ID, "gamma.txt")
		if err != nil || gammaBase.SyncState != "case_collision_ignored" {
			t.Fatalf("gamma.txt Base = %+v (err=%v), want SyncState=case_collision_ignored", gammaBase, err)
		}
		betaBase, err := h.store.GetEntry(h.ctx, mp.ID, "beta.txt")
		if err != nil || betaBase.SyncState != "case_collision_resolved" {
			t.Fatalf("beta.txt Base = %+v (err=%v), want SyncState=case_collision_resolved", betaBase, err)
		}
		if snap := drv.Snapshot(); len(snap) != 6 {
			t.Fatalf("expected all 6 remote files untouched, got %+v", snap)
		}

		// Second scan must produce 0 new conflicts.
		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("second TriggerScan: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)
		if pending, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending); err != nil || len(pending) != 0 {
			t.Fatalf("expected 0 pending conflicts on second scan, got %+v (err=%v)", pending, err)
		}
		spy.assertZeroMutations(t)
	})

	t.Run("CaseInsensitiveFS path_case_collision under PolicyAutoRename", func(t *testing.T) {
		h := newTestHarness(t)
		caps := noNotifyCaps()
		caps.CaseSensitive = true
		_, mp, drv := h.createAccountAndMapping("acc-dl-cc-a", "map-dl-cc-a", state.ModeDownload, state.PolicyAutoRename, false, caps)
		spy := newSpyRemoteDrive(drv)
		h.setRemoteStore(mp.ID, spy)

		t0 := time.Now().UTC().Add(-5 * time.Second)
		if _, _, err := drv.SimulateCaseCollision("Doc.txt", "doc.txt", []byte("primary-doc"), []byte("secondary-doc")); err != nil {
			t.Fatalf("SimulateCaseCollision Doc: %v", err)
		}
		if _, err := drv.SimulateEdit("Dir/p.txt", []byte("dir-primary"), t0); err != nil {
			t.Fatalf("SimulateEdit Dir/p.txt: %v", err)
		}
		if _, err := drv.SimulateEdit("dir/s.txt", []byte("dir-secondary"), t0); err != nil {
			t.Fatalf("SimulateEdit dir/s.txt: %v", err)
		}

		coord := h.newCoordinator(func(o *engine.Options) {
			o.CaseInsensitiveFS = boolPtr(true)
		})
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if got, ok := readLocalFile(t, mp.LocalRoot, "Doc.txt"); !ok || got != "primary-doc" {
			t.Fatalf("Doc.txt = %q (ok=%v), want primary-doc", got, ok)
		}
		if got, ok := readLocalFile(t, mp.LocalRoot, "Dir/p.txt"); !ok || got != "dir-primary" {
			t.Fatalf("Dir/p.txt = %q (ok=%v), want dir-primary", got, ok)
		}

		var docCopyCount int
		entries, err := os.ReadDir(mp.LocalRoot)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		for _, de := range entries {
			if strings.HasPrefix(de.Name(), "doc (conflict testhost ") {
				docCopyCount++
				if c, _ := readLocalFile(t, mp.LocalRoot, de.Name()); c != "secondary-doc" {
					t.Fatalf("secondary doc copy = %q, want secondary-doc", c)
				}
			}
		}
		if docCopyCount != 1 {
			t.Fatalf("expected 1 auto-renamed doc conflict copy, got %d", docCopyCount)
		}

		docBase, err := h.store.GetEntry(h.ctx, mp.ID, "doc.txt")
		if err != nil || docBase.SyncState != "case_collision_auto_renamed" {
			t.Fatalf("doc.txt Base = %+v (err=%v), want SyncState=case_collision_auto_renamed", docBase, err)
		}
		dirBase, err := h.store.GetEntry(h.ctx, mp.ID, "dir")
		if err != nil || dirBase.SyncState != "case_collision_auto_renamed" {
			t.Fatalf("dir Base = %+v (err=%v), want SyncState=case_collision_auto_renamed", dirBase, err)
		}

		acts, err := h.store.ListActivities(h.ctx, mp.ID, 50)
		if err != nil {
			t.Fatalf("ListActivities: %v", err)
		}
		var sawDirWarn, sawAutoRenameAct bool
		var initialWarnings int
		for _, a := range acts {
			if a.Kind == "warning" {
				initialWarnings++
				if a.RelPath == "dir" {
					sawDirWarn = true
				}
			}
			if a.Kind == "conflict_auto_renamed" {
				sawAutoRenameAct = true
			}
		}
		if !sawDirWarn || !sawAutoRenameAct {
			t.Fatalf("expected dir warning (%v) and conflict_auto_renamed (%v), acts=%+v", sawDirWarn, sawAutoRenameAct, acts)
		}

		_, _, dlBefore, _ := spy.snapshotCounts()

		// Second scan must produce 0 new downloads and 0 new warnings.
		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("second TriggerScan: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		_, _, dlAfter, _ := spy.snapshotCounts()
		if dlAfter != dlBefore {
			t.Fatalf("expected 0 new downloads on second scan, before=%d after=%d", dlBefore, dlAfter)
		}
		actsAfter, err := h.store.ListActivities(h.ctx, mp.ID, 50)
		if err != nil {
			t.Fatalf("ListActivities after: %v", err)
		}
		var afterWarnings int
		for _, a := range actsAfter {
			if a.Kind == "warning" {
				afterWarnings++
			}
		}
		if afterWarnings != initialWarnings {
			t.Fatalf("expected 0 new warnings on second scan, before=%d after=%d", initialWarnings, afterWarnings)
		}
		spy.assertZeroMutations(t)
	})
}

func TestEngineOptInTargetedScan_PrunesAndPreservesLocal(t *testing.T) {
	noNotifyCaps := func() backend.Capabilities {
		c := defaultCaps()
		c.SupportsChangeNotify = false
		return c
	}

	t.Run("empty rules make zero remote List ListTargets or Stat calls", func(t *testing.T) {
		for _, useTargeted := range []bool{true, false} {
			name := "fallback"
			if useTargeted {
				name = "targeted"
			}
			t.Run(name, func(t *testing.T) {
				h := newTestHarness(t)
				acct, err := h.store.CreateAccount(h.ctx, state.Account{
					ID:            "acc-empty-" + name,
					Provider:      "mockdrive",
					DisplayName:   "Empty",
					CredentialKey: "cred-empty-" + name,
				})
				if err != nil {
					t.Fatalf("CreateAccount: %v", err)
				}
				localRoot := filepath.Join(h.t.TempDir(), "local")
				writeLocalFile(t, localRoot, "local-only.txt", "keep-me")

				mp, err := h.store.CreateMapping(h.ctx, state.Mapping{
					ID:               "map-empty-" + name,
					AccountID:        acct.ID,
					LocalRoot:        localRoot,
					Mode:             state.ModeDownload,
					SelectiveDefault: state.SelectiveDefaultExclude,
					ConflictPolicy:   state.PolicyQueue,
				})
				if err != nil {
					t.Fatalf("CreateMapping: %v", err)
				}

				drv := mockdrive.New(noNotifyCaps())
				_, _ = drv.SimulateEdit("Shared/doc.pdf", []byte("pdf"), time.Now().UTC())
				spy := newSpyRemoteDrive(drv)
				if useTargeted {
					h.setRemoteStore(mp.ID, &spyTargetedDrive{spyRemoteDrive: spy})
				} else {
					h.setRemoteStore(mp.ID, spy)
				}

				coord := h.newCoordinator()
				if err := coord.Start(h.ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
				defer func() { _ = coord.Stop(context.Background()) }()
				waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

				lists, stats, _, targets := spy.snapshotCounts()
				if lists != 0 || stats != 0 || len(targets) != 0 {
					t.Fatalf("expected 0 remote list/stat/target calls on empty opt-in rules, got lists=%d stats=%d targets=%d",
						lists, stats, len(targets))
				}
				if got, ok := readLocalFile(t, mp.LocalRoot, "local-only.txt"); !ok || got != "keep-me" {
					t.Fatalf("local-only.txt = %q (ok=%v), want keep-me", got, ok)
				}
				if _, ok := readLocalFile(t, mp.LocalRoot, "Shared/doc.pdf"); ok {
					t.Fatal("Shared/doc.pdf must not be downloaded when rules are empty")
				}
				acts, err := h.store.ListActivities(h.ctx, mp.ID, 50)
				if err != nil {
					t.Fatalf("ListActivities: %v", err)
				}
				for _, a := range acts {
					if a.Kind == "warning" {
						t.Fatalf("unexpected warning activity: %+v", a)
					}
				}
			})
		}
	})

	t.Run("include rules prune nested targets and preserve pre-existing local files", func(t *testing.T) {
		for _, useTargeted := range []bool{true, false} {
			name := "fallback"
			if useTargeted {
				name = "targeted"
			}
			t.Run(name, func(t *testing.T) {
				h := newTestHarness(t)
				acct, err := h.store.CreateAccount(h.ctx, state.Account{
					ID:            "acc-optin-" + name,
					Provider:      "mockdrive",
					DisplayName:   "OptIn",
					CredentialKey: "cred-optin-" + name,
				})
				if err != nil {
					t.Fatalf("CreateAccount: %v", err)
				}
				localRoot := filepath.Join(h.t.TempDir(), "local")
				writeLocalFile(t, localRoot, "local-only.txt", "keep-me")

				mp, err := h.store.CreateMappingWithRules(h.ctx, state.Mapping{
					ID:               "map-optin-" + name,
					AccountID:        acct.ID,
					LocalRoot:        localRoot,
					Mode:             state.ModeDownload,
					SelectiveDefault: state.SelectiveDefaultExclude,
					ConflictPolicy:   state.PolicyQueue,
				}, []state.SelectiveRule{
					{RelPath: "Shared/Sub", Rule: state.SelectiveInclude},
					{RelPath: "Shared/Sub/nested.txt", Rule: state.SelectiveInclude},
					{RelPath: "Shared/doc.pdf", Rule: state.SelectiveInclude},
				})
				if err != nil {
					t.Fatalf("CreateMappingWithRules: %v", err)
				}

				drv := mockdrive.New(noNotifyCaps())
				t0 := time.Now().UTC()
				_, _ = drv.SimulateEdit("Shared/Sub/nested.txt", []byte("nested-data"), t0)
				_, _ = drv.SimulateEdit("Shared/Sub/extra.txt", []byte("extra-data"), t0)
				_, _ = drv.SimulateEdit("Shared/doc.pdf", []byte("pdf-data"), t0)
				_, _ = drv.SimulateEdit("Shared/unselected.txt", []byte("skip-me"), t0)
				_, _ = drv.SimulateEdit("OtherDir/secret.txt", []byte("skip-dir"), t0)

				spy := newSpyRemoteDrive(drv)
				if useTargeted {
					h.setRemoteStore(mp.ID, &spyTargetedDrive{spyRemoteDrive: spy})
				} else {
					h.setRemoteStore(mp.ID, spy)
				}

				coord := h.newCoordinator()
				if err := coord.Start(h.ctx); err != nil {
					t.Fatalf("Start: %v", err)
				}
				defer func() { _ = coord.Stop(context.Background()) }()
				waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

				lists, stats, targets := spy.snapshotCalls()
				if useTargeted {
					if len(targets) == 0 {
						t.Fatal("expected ListTargets to be called")
					}
					if len(lists) != 0 || len(stats) != 0 {
						t.Fatalf("expected ListTargets without fallback List/Stat, got lists=%v stats=%v", lists, stats)
					}
					wantTargets := []string{"Shared/Sub", "Shared/doc.pdf"}
					if !slices.Equal(targets[0].IncludePaths, wantTargets) {
						t.Fatalf("ListTargets IncludePaths = %v, want %v", targets[0].IncludePaths, wantTargets)
					}
				} else {
					if slices.Contains(lists, "") {
						t.Fatalf("fallback must NEVER call List(\"\"), got lists=%v", lists)
					}
					if !slices.Contains(lists, "Shared/Sub") {
						t.Fatalf("expected fallback List(\"Shared/Sub\"), got lists=%v", lists)
					}
					if !slices.Contains(stats, "Shared/doc.pdf") {
						t.Fatalf("expected fallback Stat(\"Shared/doc.pdf\"), got stats=%v", stats)
					}
					if slices.Contains(lists, "OtherDir") || slices.Contains(stats, "OtherDir") {
						t.Fatalf("must not probe unselected OtherDir, lists=%v stats=%v", lists, stats)
					}
				}

				if got, ok := readLocalFile(t, mp.LocalRoot, "Shared/Sub/nested.txt"); !ok || got != "nested-data" {
					t.Fatalf("Shared/Sub/nested.txt = %q (ok=%v), want nested-data", got, ok)
				}
				if got, ok := readLocalFile(t, mp.LocalRoot, "Shared/Sub/extra.txt"); !ok || got != "extra-data" {
					t.Fatalf("Shared/Sub/extra.txt = %q (ok=%v), want extra-data", got, ok)
				}
				if got, ok := readLocalFile(t, mp.LocalRoot, "Shared/doc.pdf"); !ok || got != "pdf-data" {
					t.Fatalf("Shared/doc.pdf = %q (ok=%v), want pdf-data", got, ok)
				}
				if _, ok := readLocalFile(t, mp.LocalRoot, "Shared/unselected.txt"); ok {
					t.Fatal("Shared/unselected.txt must not be downloaded")
				}
				if _, ok := readLocalFile(t, mp.LocalRoot, "OtherDir/secret.txt"); ok {
					t.Fatal("OtherDir/secret.txt must not be downloaded")
				}
				if got, ok := readLocalFile(t, mp.LocalRoot, "local-only.txt"); !ok || got != "keep-me" {
					t.Fatalf("local-only.txt = %q (ok=%v), want keep-me", got, ok)
				}

				acts, err := h.store.ListActivities(h.ctx, mp.ID, 50)
				if err != nil {
					t.Fatalf("ListActivities: %v", err)
				}
				for _, a := range acts {
					if a.Kind == "warning" {
						t.Fatalf("expected 0 SkipUnsyncProtected warning activities, got %+v", a)
					}
				}
				spy.assertZeroMutations(t)
			})
		}
	})
}

func TestEngineTwoWayReadOnlyPermissionDeniedHint(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-ro", "map-ro", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
	writeLocalFile(t, mp.LocalRoot, "upload.txt", "blocked")
	drv.InjectError("upload", "*", backend.ErrPermissionDenied)

	coord := h.newCoordinator()
	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = coord.Stop(context.Background()) }()

	waitForState(t, coord, mp.ID, engine.StateDegraded, 10*time.Second)

	acts, err := h.store.ListActivities(h.ctx, mp.ID, 50)
	if err != nil {
		t.Fatalf("ListActivities: %v", err)
	}
	var sawHint bool
	for _, a := range acts {
		msg := strings.ToLower(a.Message)
		if a.Kind == "warning" && strings.Contains(msg, "download") {
			sawHint = true
			break
		}
	}
	if !sawHint {
		t.Fatalf("expected warning activity suggesting switching mode to download, got %+v", acts)
	}
}

func TestSelectiveOptIn_MixedCaseAndNonEmptyRemoteRoot(t *testing.T) {
	for _, useTargeted := range []bool{false, true} {
		name := "fallback"
		if useTargeted {
			name = "targeted"
		}
		t.Run(name, func(t *testing.T) {
			h := newTestHarness(t)
			caps := defaultCaps()
			caps.SupportsChangeNotify = false
			caps.CaseSensitive = false
			acct, mp, drv := h.createAccountAndMapping("acc-ci-"+name, "map-ci-"+name, state.ModeDownload, state.PolicyQueue, false, caps)
			mp.RemoteRoot = "RootSub"
			mp.SelectiveDefault = state.SelectiveDefaultExclude
			if _, err := h.store.UpdateMapping(h.ctx, mp); err != nil {
				t.Fatalf("UpdateMapping: %v", err)
			}
			_ = acct
			if err := h.store.SetSelectiveRules(h.ctx, mp.ID, []state.SelectiveRule{
				{MappingID: mp.ID, RelPath: "Docs/Sub", Rule: state.SelectiveInclude},
				{MappingID: mp.ID, RelPath: "docs/sub/extra.txt", Rule: state.SelectiveInclude},
				{MappingID: mp.ID, RelPath: "DOCS/File.txt", Rule: state.SelectiveInclude},
			}); err != nil {
				t.Fatalf("SetSelectiveRules: %v", err)
			}

			spy := newSpyRemoteDrive(drv)
			if useTargeted {
				h.setRemoteStore(mp.ID, &spyTargetedDrive{spyRemoteDrive: spy})
			} else {
				h.setRemoteStore(mp.ID, spy)
			}

			now := time.Now().UTC()
			if _, err := drv.SimulateEdit("RootSub/Docs/Sub/extra.txt", []byte("extra"), now); err != nil {
				t.Fatalf("SimulateEdit extra: %v", err)
			}
			if _, err := drv.SimulateEdit("RootSub/Docs/File.txt", []byte("doc-file"), now); err != nil {
				t.Fatalf("SimulateEdit file: %v", err)
			}
			if _, err := drv.SimulateEdit("RootSub/Other/skip.txt", []byte("skip"), now); err != nil {
				t.Fatalf("SimulateEdit skip: %v", err)
			}

			// Verify direct fallback deduplicates mixed-case entries under non-empty RemoteRoot.
			// Use a coordinator with CaseInsensitiveFS=true.
			coord := h.newCoordinator(func(o *engine.Options) {
				o.CaseInsensitiveFS = boolPtr(true)
			})
			if err := coord.Start(h.ctx); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer func() { _ = coord.Stop(context.Background()) }()
			waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

			if got, ok := readLocalFile(t, mp.LocalRoot, "Docs/Sub/extra.txt"); !ok || got != "extra" {
				t.Fatalf("Docs/Sub/extra.txt = %q (ok=%v), want extra", got, ok)
			}
			if got, ok := readLocalFile(t, mp.LocalRoot, "Docs/File.txt"); !ok || got != "doc-file" {
				t.Fatalf("Docs/File.txt = %q (ok=%v), want doc-file", got, ok)
			}
			if _, ok := readLocalFile(t, mp.LocalRoot, "Other/skip.txt"); ok {
				t.Fatal("Other/skip.txt must not be downloaded")
			}

			lists, stats, _ := spy.snapshotCalls()
			if !useTargeted {
				// Ancestor "RootSub/Docs" must only be Stat'd once across mixed-case include paths.
				docsStats := 0
				for _, s := range stats {
					if strings.EqualFold(s, "RootSub/Docs") {
						docsStats++
					}
				}
				if docsStats > 1 {
					t.Fatalf("expected RootSub/Docs Stat at most once with case-insensitive dedup, got stats=%v lists=%v", stats, lists)
				}
				if slices.Contains(lists, "RootSub/Other") || slices.Contains(stats, "RootSub/Other") {
					t.Fatalf("must not probe unselected RootSub/Other, lists=%v stats=%v", lists, stats)
				}
			}
			spy.assertZeroMutations(t)
		})
	}
}
