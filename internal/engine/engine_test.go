package engine_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/engine"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/planner"
	"insync-alt/internal/state"
	"insync-alt/tests/mockdrive"
)

type testHarness struct {
	t      *testing.T
	ctx    context.Context
	cancel context.CancelFunc
	store  *state.Store
	dbPath string
	bus    *engine.ProgressBus
	drives map[string]*mockdrive.MockDrive
	stores map[string]backend.RemoteStore
	mu     sync.Mutex
}

func newTestHarness(t *testing.T) *testHarness {
	t.Helper()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.db")
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)

	res, err := state.Open(ctx, dbPath)
	if err != nil {
		cancel()
		t.Fatalf("state.Open: %v", err)
	}

	h := &testHarness{
		t:      t,
		ctx:    ctx,
		cancel: cancel,
		store:  res.Store,
		dbPath: dbPath,
		bus:    engine.NewProgressBus(),
		drives: make(map[string]*mockdrive.MockDrive),
		stores: make(map[string]backend.RemoteStore),
	}

	t.Cleanup(func() {
		cancel()
		_ = res.Store.Close()
	})
	return h
}

func (h *testHarness) createAccountAndMapping(
	accountID string,
	mappingID string,
	mode string,
	conflictPolicy string,
	backupDeleteRemote bool,
	caps backend.Capabilities,
) (state.Account, state.Mapping, *mockdrive.MockDrive) {
	h.t.Helper()
	localRoot := filepath.Join(h.t.TempDir(), mappingID)
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		h.t.Fatalf("MkdirAll(%s): %v", localRoot, err)
	}

	acct, err := h.store.CreateAccount(h.ctx, state.Account{
		ID:            accountID,
		Provider:      "mockdrive",
		DisplayName:   "Test Account",
		CredentialKey: "cred-" + accountID,
	})
	if err != nil {
		h.t.Fatalf("CreateAccount: %v", err)
	}

	mp, err := h.store.CreateMapping(h.ctx, state.Mapping{
		ID:                 mappingID,
		AccountID:          acct.ID,
		LocalRoot:          localRoot,
		RemoteRoot:         "",
		Mode:               mode,
		BackupDeleteRemote: backupDeleteRemote,
		ConflictPolicy:     conflictPolicy,
	})
	if err != nil {
		h.t.Fatalf("CreateMapping: %v", err)
	}

	drv := mockdrive.New(caps)
	h.mu.Lock()
	h.drives[mp.ID] = drv
	h.stores[mp.ID] = drv
	h.mu.Unlock()

	return acct, mp, drv
}

func (h *testHarness) setRemoteStore(mappingID string, store backend.RemoteStore) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stores[mappingID] = store
}

func (h *testHarness) newCoordinator(opts ...func(*engine.Options)) *engine.Coordinator {
	h.t.Helper()
	cfg := engine.Options{
		Store: h.store,
		StoreFactory: func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error) {
			h.mu.Lock()
			defer h.mu.Unlock()
			st, ok := h.stores[mapping.ID]
			if !ok {
				return nil, fmt.Errorf("missing mock store for %s", mapping.ID)
			}
			return st, nil
		},
		ProgressBus:       h.bus,
		DebounceWindow:    40 * time.Millisecond,
		ReconcileInterval: 10 * time.Minute,
		WorkerCount:       4,
		Hostname:          "testhost",
		Backoff: engine.BackoffPolicy{
			BaseDelay:   15 * time.Millisecond,
			MaxDelay:    80 * time.Millisecond,
			Multiplier:  2,
			JitterRatio: 0.2,
			MaxRetries:  3,
		},
	}
	for _, fn := range opts {
		fn(&cfg)
	}
	coord, err := engine.NewCoordinator(cfg)
	if err != nil {
		h.t.Fatalf("NewCoordinator: %v", err)
	}
	return coord
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}

func waitForState(t *testing.T, coord *engine.Coordinator, mappingID, want string, timeout time.Duration) {
	t.Helper()
	waitUntil(t, timeout, fmt.Sprintf("mapping %s state == %q (got %q)", mappingID, want, coord.MappingState(mappingID)), func() bool {
		return coord.MappingState(mappingID) == want
	})
}

func readRemoteBytes(t *testing.T, drv *mockdrive.MockDrive, relPath string) ([]byte, bool) {
	t.Helper()
	var buf bytes.Buffer
	_, err := drv.Download(context.Background(), relPath, &buf, nil)
	if errors.Is(err, backend.ErrNotFound) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("Download(%q): %v", relPath, err)
	}
	return buf.Bytes(), true
}

func writeLocalFile(t *testing.T, root, rel, content string) {
	t.Helper()
	full := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("MkdirAll(%s): %v", full, err)
	}
	if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
		t.Fatalf("WriteFile(%s): %v", full, err)
	}
}

func readLocalFile(t *testing.T, root, rel string) (string, bool) {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(rel)))
	if errors.Is(err, os.ErrNotExist) {
		return "", false
	}
	if err != nil {
		t.Fatalf("ReadFile(%s): %v", rel, err)
	}
	return string(b), true
}

func defaultCaps() backend.Capabilities {
	return backend.Capabilities{
		SupportsChangeNotify: true,
		SupportsServerMove:   true,
		SupportsHash:         true,
		CaseSensitive:        true,
	}
}

func boolPtr(v bool) *bool { return &v }

func TestBackoffPolicy_And_ProgressBus(t *testing.T) {
	t.Run("exponential backoff with jitter and retryAfter override", func(t *testing.T) {
		p := engine.DefaultBackoffPolicy()
		p.RandFloat64 = func() float64 { return 0.5 } // zero jitter offset

		if got := p.NextDelay(0, 0); got != 1*time.Second {
			t.Fatalf("attempt 0 = %s, want 1s", got)
		}
		if got := p.NextDelay(1, 0); got != 2*time.Second {
			t.Fatalf("attempt 1 = %s, want 2s", got)
		}
		if got := p.NextDelay(10, 0); got != 5*time.Minute {
			t.Fatalf("attempt 10 = %s, want 5m cap", got)
		}
		if got := p.NextDelay(0, 7*time.Second); got != 7*time.Second {
			t.Fatalf("retryAfter override = %s, want 7s", got)
		}

		p.RandFloat64 = func() float64 { return 0.0 } // -20%
		if got := p.NextDelay(0, 0); got != 800*time.Millisecond {
			t.Fatalf("-20%% jitter = %s, want 800ms", got)
		}
		p.RandFloat64 = func() float64 { return 1.0 } // +20%
		if got := p.NextDelay(0, 0); got != 1200*time.Millisecond {
			t.Fatalf("+20%% jitter = %s, want 1200ms", got)
		}
	})

	t.Run("progress bus throttles transfer progress to ~10 Hz and snapshots active items", func(t *testing.T) {
		bus := engine.NewProgressBus()
		ch, unsub := bus.Subscribe()
		defer unsub()

		for i := 0; i < 50; i++ {
			bus.PublishProgress(engine.TransferItemProgress{
				MappingID:        "m1",
				RelPath:          "big.bin",
				Direction:        "upload",
				BytesTransferred: int64(i * 100),
				TotalBytes:       10000,
			})
		}

		snap := bus.SnapshotProgress()
		if len(snap) != 1 || snap[0].RelPath != "big.bin" || snap[0].BytesTransferred != 4900 {
			t.Fatalf("unexpected snapshot: %+v", snap)
		}

		var progressEvents int
	drain:
		for {
			select {
			case ev := <-ch:
				if ev.Type == engine.EventTransferProgress {
					progressEvents++
				}
			default:
				break drain
			}
		}
		if progressEvents != 1 {
			t.Fatalf("expected 1 throttled EventTransferProgress within burst, got %d", progressEvents)
		}

		bus.CompleteTransfer("m1", "big.bin")
		if snap := bus.SnapshotProgress(); len(snap) != 0 {
			t.Fatalf("expected empty snapshot after CompleteTransfer, got %+v", snap)
		}
	})
}

func TestEngine_10kFilesScanAndBatchSync(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-10k", "map-10k", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

	const totalFiles = 10000
	const numDirs = 100
	for i := 0; i < totalFiles; i++ {
		dir := fmt.Sprintf("dir_%03d", i%numDirs)
		file := fmt.Sprintf("%s/file_%05d.txt", dir, i)
		writeLocalFile(t, mp.LocalRoot, file, fmt.Sprintf("payload-%d", i))
	}

	coord := h.newCoordinator(func(o *engine.Options) {
		o.WorkerCount = 8
	})

	ch, unsub := h.bus.Subscribe()
	defer unsub()
	var transferEventCount atomic.Int64
	doneEv := make(chan struct{})
	go func() {
		defer close(doneEv)
		for ev := range ch {
			if ev.Type == engine.EventTransferProgress {
				transferEventCount.Add(1)
			}
		}
	}()

	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = coord.Stop(context.Background()) }()

	waitForState(t, coord, mp.ID, engine.StateIdle, 45*time.Second)

	snap := drv.Snapshot()
	var remoteFiles int
	for _, e := range snap {
		if !e.IsDir {
			remoteFiles++
		}
	}
	if remoteFiles != totalFiles {
		t.Fatalf("MockDrive file count = %d, want %d", remoteFiles, totalFiles)
	}

	entries, err := h.store.ListEntries(h.ctx, mp.ID)
	if err != nil {
		t.Fatalf("ListEntries: %v", err)
	}
	var dbFiles int
	for _, e := range entries {
		if e.Kind == state.EntryKindFile {
			dbFiles++
		}
	}
	if dbFiles != totalFiles {
		t.Fatalf("SQLite entries file count = %d, want %d", dbFiles, totalFiles)
	}

	// Verify ProgressBus never persisted progress rows to SQLite.
	var tableCount int
	if err := h.store.ReaderDB().QueryRowContext(h.ctx, `SELECT count(*) FROM sqlite_master WHERE type='table' AND name LIKE '%progress%';`).Scan(&tableCount); err != nil {
		t.Fatalf("query sqlite_master: %v", err)
	}
	if tableCount != 0 {
		t.Fatalf("unexpected progress tables in SQLite: %d", tableCount)
	}
	acts, err := h.store.ListActivities(h.ctx, mp.ID, 50)
	if err != nil {
		t.Fatalf("ListActivities: %v", err)
	}
	for _, a := range acts {
		if strings.Contains(a.Kind, "progress") {
			t.Fatalf("ProgressBus leaked progress row into activity_events: %+v", a)
		}
	}

	// Second scan over 10,000 unchanged files must do zero hashing and zero uploads cleanly.
	beforeETags := make(map[string]string, totalFiles)
	for _, e := range snap {
		if !e.IsDir {
			beforeETags[e.RelPath] = e.ETag
		}
	}
	if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
		t.Fatalf("second TriggerScan: %v", err)
	}
	waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)
	for _, e := range drv.Snapshot() {
		if !e.IsDir && beforeETags[e.RelPath] != e.ETag {
			t.Fatalf("unchanged file %q was modified/re-uploaded on second scan: ETag %q -> %q", e.RelPath, beforeETags[e.RelPath], e.ETag)
		}
	}

	unsub()
	<-doneEv
	if got := transferEventCount.Load(); got > 200 {
		t.Fatalf("expected throttled progress events, got %d", got)
	}
}

func TestEngine_WatcherRenamePlusEditRace(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-1", "map-rename-edit", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

	writeLocalFile(t, mp.LocalRoot, "notes.txt", "initial-v1")

	coord := h.newCoordinator()
	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = coord.Stop(context.Background()) }()

	waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)
	if _, ok := readRemoteBytes(t, drv, "notes.txt"); !ok {
		t.Fatal("expected initial notes.txt on MockDrive")
	}

	// Rename and immediately edit the file locally while Watcher is active.
	oldPath := filepath.Join(mp.LocalRoot, "notes.txt")
	newPath := filepath.Join(mp.LocalRoot, "notes-moved.txt")
	if err := os.Rename(oldPath, newPath); err != nil {
		t.Fatalf("os.Rename: %v", err)
	}
	if err := os.WriteFile(newPath, []byte("moved-and-edited-v2"), 0o644); err != nil {
		t.Fatalf("WriteFile(moved): %v", err)
	}

	waitUntil(t, 10*time.Second, "remote reflects moved+updated file without ghost", func() bool {
		if _, oldExists := readRemoteBytes(t, drv, "notes.txt"); oldExists {
			return false
		}
		got, newExists := readRemoteBytes(t, drv, "notes-moved.txt")
		return newExists && string(got) == "moved-and-edited-v2" && coord.MappingState(mp.ID) == engine.StateIdle
	})

	if conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending); err != nil || len(conflicts) != 0 {
		t.Fatalf("expected 0 conflicts, got %v (err=%v)", conflicts, err)
	}
}

func TestEngine_RemoteRenamePlusLocalEditRace(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-1", "map-remote-rename", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

	writeLocalFile(t, mp.LocalRoot, "report.txt", "base-content")

	coord := h.newCoordinator()
	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = coord.Stop(context.Background()) }()

	waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

	// Pause briefly or apply both concurrently: remote renames while local edits original path.
	if _, err := drv.SimulateRename("report.txt", "report-renamed.txt"); err != nil {
		t.Fatalf("SimulateRename: %v", err)
	}
	writeLocalFile(t, mp.LocalRoot, "report.txt", "local-updated-content")

	waitUntil(t, 10*time.Second, "convergent move+edit without duplicate ghost", func() bool {
		if _, oldRemote := readRemoteBytes(t, drv, "report.txt"); oldRemote {
			return false
		}
		if _, oldLocal := readLocalFile(t, mp.LocalRoot, "report.txt"); oldLocal {
			return false
		}
		rem, okR := readRemoteBytes(t, drv, "report-renamed.txt")
		loc, okL := readLocalFile(t, mp.LocalRoot, "report-renamed.txt")
		return okR && okL && string(rem) == "local-updated-content" && loc == "local-updated-content" && coord.MappingState(mp.ID) == engine.StateIdle
	})

	if conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending); err != nil || len(conflicts) != 0 {
		t.Fatalf("expected 0 conflicts, got %v (err=%v)", conflicts, err)
	}
}

func TestEngine_UnicodeNFCNFDAndCaseCollision(t *testing.T) {
	t.Run("NFD local + NFC remote converge cleanly", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-1", "map-unicode", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		nfdName := "Cafe\u0301.txt"
		nfcName := "Caf\u00e9.txt"
		writeLocalFile(t, mp.LocalRoot, nfdName, "same-espresso")
		if _, err := drv.SimulateEdit(nfcName, []byte("same-espresso"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit: %v", err)
		}

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending); err != nil || len(conflicts) != 0 {
			t.Fatalf("expected NFD+NFC identical content to converge with 0 conflicts, got %+v (err=%v)", conflicts, err)
		}
		snap := drv.Snapshot()
		if len(snap) != 1 || snap[0].RelPath != nfcName {
			t.Fatalf("expected single NFC entry %q on remote, got %+v", nfcName, snap)
		}

		// Also verify local edit on NFD path uploads cleanly to NFC remote entry.
		writeLocalFile(t, mp.LocalRoot, nfdName, "updated-latte")
		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}
		waitUntil(t, 10*time.Second, "remote NFC file updated from NFD local", func() bool {
			b, ok := readRemoteBytes(t, drv, nfcName)
			return ok && string(b) == "updated-latte"
		})
	})

	t.Run("case collision triggers path_case_collision and resolves cleanly", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-1", "map-case", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		if _, _, err := drv.SimulateCaseCollision("Report.txt", "report.txt", []byte("UPPER"), []byte("lower")); err != nil {
			t.Fatalf("SimulateCaseCollision: %v", err)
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
		if err != nil || len(conflicts) != 1 {
			t.Fatalf("expected 1 pending case collision conflict, got %+v (err=%v)", conflicts, err)
		}
		if conflicts[0].Kind != planner.ConflictPathCaseCollision {
			t.Fatalf("conflict kind = %q, want %q", conflicts[0].Kind, planner.ConflictPathCaseCollision)
		}

		// Resolve with keep_both and verify both files are preserved without losing either.
		if err := coord.ResolveConflict(h.ctx, conflicts[0].ID, "keep_both"); err != nil {
			t.Fatalf("ResolveConflict(keep_both): %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		upper, okU := readRemoteBytes(t, drv, "Report.txt")
		if !okU || string(upper) != "UPPER" {
			t.Fatalf("expected Report.txt preserved, got %q (ok=%v)", string(upper), okU)
		}
		var foundLowerCopy bool
		for _, e := range drv.Snapshot() {
			if strings.HasPrefix(e.RelPath, "report (conflict ") {
				b, ok := readRemoteBytes(t, drv, e.RelPath)
				if ok && string(b) == "lower" {
					foundLowerCopy = true
				}
			}
		}
		if !foundLowerCopy {
			t.Fatalf("expected renamed conflict copy of report.txt on remote, snapshot=%+v", drv.Snapshot())
		}
	})

	t.Run("auto_rename resolves path_case_collision automatically and stays idempotent", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-1", "map-case-auto", state.ModeTwoWay, state.PolicyAutoRename, false, defaultCaps())

		if _, _, err := drv.SimulateCaseCollision("Report.txt", "report.txt", []byte("UPPER"), []byte("lower")); err != nil {
			t.Fatalf("SimulateCaseCollision: %v", err)
		}

		coord := h.newCoordinator(func(o *engine.Options) {
			o.CaseInsensitiveFS = boolPtr(true)
		})
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		var conflictCopies int
		for _, e := range drv.Snapshot() {
			if strings.HasPrefix(e.RelPath, "report (conflict ") {
				conflictCopies++
				b, ok := readRemoteBytes(t, drv, e.RelPath)
				if !ok || string(b) != "lower" {
					t.Fatalf("unexpected conflict copy bytes: %q (ok=%v)", string(b), ok)
				}
			}
		}
		if conflictCopies != 1 {
			t.Fatalf("expected exactly 1 conflict copy after auto_rename + rescan, got %d (%+v)", conflictCopies, drv.Snapshot())
		}
	})
}

type transientThenClearStore struct {
	backend.RemoteStore
	rateLimitHits atomic.Int32
	maxRateLimits int32
	retryAfter    time.Duration
}

func (s *transientThenClearStore) Upload(ctx context.Context, remoteRelPath string, r io.Reader, size int64, modTime time.Time, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	if s.rateLimitHits.Add(1) <= s.maxRateLimits {
		return backend.RemoteEntry{}, &backend.ErrRateLimit{
			RetryAfter: s.retryAfter,
			Err:        errors.New("429 too many requests"),
		}
	}
	return s.RemoteStore.Upload(ctx, remoteRelPath, r, size, modTime, progress)
}

func TestEngine_RateLimit429AndDegraded503Recovery(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-1", "map-backoff", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

	wrapped := &transientThenClearStore{
		RemoteStore:   drv,
		maxRateLimits: 1,
		retryAfter:    70 * time.Millisecond,
	}
	h.setRemoteStore(mp.ID, wrapped)

	writeLocalFile(t, mp.LocalRoot, "first.txt", "hello-429")

	coord := h.newCoordinator(func(o *engine.Options) {
		o.Backoff = engine.BackoffPolicy{
			BaseDelay:   10 * time.Millisecond,
			MaxDelay:    40 * time.Millisecond,
			Multiplier:  2,
			JitterRatio: 0,
			MaxRetries:  2,
		}
	})

	startAt := time.Now()
	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = coord.Stop(context.Background()) }()

	waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)
	if elapsed := time.Since(startAt); elapsed < 65*time.Millisecond {
		t.Fatalf("expected 429 RetryAfter delay >= 70ms, elapsed=%s", elapsed)
	}
	if b, ok := readRemoteBytes(t, drv, "first.txt"); !ok || string(b) != "hello-429" {
		t.Fatalf("expected first.txt uploaded after 429 retry, got %q (ok=%v)", string(b), ok)
	}

	// Inject persistent 503 exceeding MaxRetries (2).
	drv.InjectError("upload", "*", fmt.Errorf("503 service unavailable: %w", backend.ErrTransient))
	writeLocalFile(t, mp.LocalRoot, "second.txt", "blocked-503")

	waitForState(t, coord, mp.ID, engine.StateDegraded, 10*time.Second)

	syncSt, err := h.store.GetMappingSyncState(h.ctx, mp.ID)
	if err != nil {
		t.Fatalf("GetMappingSyncState: %v", err)
	}
	if syncSt.ConsecutiveFailures == 0 || syncSt.LastError == "" {
		t.Fatalf("expected recorded failure in mapping_sync_state, got %+v", syncSt)
	}

	// Clear 503 and call RetryAll; mapping must recover to idle and upload second.txt.
	drv.ClearError("upload", "*")
	if err := coord.RetryAll(h.ctx); err != nil {
		t.Fatalf("RetryAll: %v", err)
	}
	waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

	if b, ok := readRemoteBytes(t, drv, "second.txt"); !ok || string(b) != "blocked-503" {
		t.Fatalf("expected second.txt uploaded after RetryAll recovery, got %q (ok=%v)", string(b), ok)
	}
}

func TestEngine_TwoWayConflicts_QueueAndAutoRename(t *testing.T) {
	t.Run("queue pauses only conflicted path while sibling keeps syncing and supports keep_local/keep_remote/keep_both", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-1", "map-queue", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		writeLocalFile(t, mp.LocalRoot, "c_local.txt", "base")
		writeLocalFile(t, mp.LocalRoot, "c_remote.txt", "base")
		writeLocalFile(t, mp.LocalRoot, "c_both.txt", "base")
		writeLocalFile(t, mp.LocalRoot, "sibling.txt", "sib-v1")

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		// Pause mapping so we can create deterministic concurrent edits on both sides.
		if err := coord.PauseMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("PauseMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StatePaused, 5*time.Second)

		writeLocalFile(t, mp.LocalRoot, "c_local.txt", "local-wins")
		_, _ = drv.SimulateEdit("c_local.txt", []byte("remote-loses"), time.Now().UTC().Add(time.Second))

		writeLocalFile(t, mp.LocalRoot, "c_remote.txt", "local-loses")
		_, _ = drv.SimulateEdit("c_remote.txt", []byte("remote-wins"), time.Now().UTC().Add(time.Second))

		writeLocalFile(t, mp.LocalRoot, "c_both.txt", "both-local")
		_, _ = drv.SimulateEdit("c_both.txt", []byte("both-remote"), time.Now().UTC().Add(time.Second))

		writeLocalFile(t, mp.LocalRoot, "sibling.txt", "sib-v2")

		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateConflict, 10*time.Second)

		// Unrelated sibling file synced despite pending conflicts.
		if b, ok := readRemoteBytes(t, drv, "sibling.txt"); !ok || string(b) != "sib-v2" {
			t.Fatalf("expected sibling.txt to sync while conflicts pending, got %q (ok=%v)", string(b), ok)
		}

		// Subsequent local edit to another sibling continues syncing.
		writeLocalFile(t, mp.LocalRoot, "sibling2.txt", "sib2")
		waitUntil(t, 10*time.Second, "sibling2.txt uploaded while conflicts still pending", func() bool {
			b, ok := readRemoteBytes(t, drv, "sibling2.txt")
			return ok && string(b) == "sib2"
		})

		conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending)
		if err != nil || len(conflicts) != 3 {
			t.Fatalf("expected 3 pending conflicts, got %+v (err=%v)", conflicts, err)
		}
		byPath := make(map[string]state.Conflict, 3)
		for _, c := range conflicts {
			byPath[c.RelPath] = c
		}

		if err := coord.ResolveConflict(h.ctx, byPath["c_local.txt"].ID, "keep_local"); err != nil {
			t.Fatalf("ResolveConflict(keep_local): %v", err)
		}
		if err := coord.ResolveConflict(h.ctx, byPath["c_remote.txt"].ID, "keep_remote"); err != nil {
			t.Fatalf("ResolveConflict(keep_remote): %v", err)
		}
		if err := coord.ResolveConflict(h.ctx, byPath["c_both.txt"].ID, "keep_both"); err != nil {
			t.Fatalf("ResolveConflict(keep_both): %v", err)
		}

		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if b, ok := readRemoteBytes(t, drv, "c_local.txt"); !ok || string(b) != "local-wins" {
			t.Fatalf("c_local.txt remote = %q, want local-wins", string(b))
		}
		if loc, ok := readLocalFile(t, mp.LocalRoot, "c_remote.txt"); !ok || loc != "remote-wins" {
			t.Fatalf("c_remote.txt local = %q, want remote-wins", loc)
		}
		if b, ok := readRemoteBytes(t, drv, "c_both.txt"); !ok || string(b) != "both-remote" {
			t.Fatalf("c_both.txt remote = %q, want both-remote", string(b))
		}
		if loc, ok := readLocalFile(t, mp.LocalRoot, "c_both.txt"); !ok || loc != "both-remote" {
			t.Fatalf("c_both.txt local = %q, want both-remote", loc)
		}

		var foundCopy bool
		for _, e := range drv.Snapshot() {
			if strings.HasPrefix(e.RelPath, "c_both (conflict testhost ") && !strings.Contains(e.RelPath, ":") {
				b, ok := readRemoteBytes(t, drv, e.RelPath)
				locCopy, okL := readLocalFile(t, mp.LocalRoot, e.RelPath)
				if ok && okL && string(b) == "both-local" && locCopy == "both-local" {
					foundCopy = true
				}
			}
		}
		if !foundCopy {
			t.Fatalf("expected conflict copy for c_both.txt on both local and remote, snapshot=%+v", drv.Snapshot())
		}
	})

	t.Run("auto_rename via default_conflict_policy setting creates conflict copy without blocking", func(t *testing.T) {
		h := newTestHarness(t)
		if err := h.store.SetSetting(h.ctx, "default_conflict_policy", state.PolicyAutoRename); err != nil {
			t.Fatalf("SetSetting: %v", err)
		}
		// Mapping uses PolicyInherit so it inherits default_conflict_policy from settings.
		_, mp, drv := h.createAccountAndMapping("acc-1", "map-auto", state.ModeTwoWay, state.PolicyInherit, false, defaultCaps())

		writeLocalFile(t, mp.LocalRoot, "memo.txt", "v1")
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

		writeLocalFile(t, mp.LocalRoot, "memo.txt", "local-v2")
		_, _ = drv.SimulateEdit("memo.txt", []byte("remote-v2"), time.Now().UTC().Add(time.Second))

		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if b, ok := readRemoteBytes(t, drv, "memo.txt"); !ok || string(b) != "remote-v2" {
			t.Fatalf("memo.txt remote = %q, want remote-v2", string(b))
		}
		if loc, ok := readLocalFile(t, mp.LocalRoot, "memo.txt"); !ok || loc != "remote-v2" {
			t.Fatalf("memo.txt local = %q, want remote-v2", loc)
		}
		var foundCopy bool
		for _, e := range drv.Snapshot() {
			if strings.HasPrefix(e.RelPath, "memo (conflict testhost ") && !strings.Contains(e.RelPath, ":") {
				b, ok := readRemoteBytes(t, drv, e.RelPath)
				if ok && string(b) == "local-v2" {
					foundCopy = true
				}
			}
		}
		if !foundCopy {
			t.Fatalf("expected auto_rename conflict copy on remote, snapshot=%+v", drv.Snapshot())
		}
	})
}

func TestEngine_BackupMode_EndToEnd(t *testing.T) {
	t.Run("queue rejects keep_remote, auto_rename renames cloud copy, remote delete re-uploads, BackupDeleteRemote=false preserves", func(t *testing.T) {
		h := newTestHarness(t)
		_, mpQ, drvQ := h.createAccountAndMapping("acc-q", "map-backup-q", state.ModeBackup, state.PolicyQueue, false, defaultCaps())
		writeLocalFile(t, mpQ.LocalRoot, "doc.txt", "local-initial")
		_, _ = drvQ.SimulateEdit("doc.txt", []byte("remote-initial"), time.Now().UTC().Add(time.Second))

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mpQ.ID, engine.StateConflict, 10*time.Second)

		conflicts, err := h.store.ListConflicts(h.ctx, mpQ.ID, state.ConflictPending)
		if err != nil || len(conflicts) != 1 {
			t.Fatalf("expected 1 backup conflict, got %+v (err=%v)", conflicts, err)
		}
		if err := coord.ResolveConflict(h.ctx, conflicts[0].ID, "keep_remote"); err == nil {
			t.Fatal("expected error calling ResolveConflict(..., keep_remote) on backup mapping")
		}
		if err := coord.ResolveConflict(h.ctx, conflicts[0].ID, "keep_local"); err != nil {
			t.Fatalf("ResolveConflict(keep_local): %v", err)
		}
		waitForState(t, coord, mpQ.ID, engine.StateIdle, 10*time.Second)

		// Local file must never be altered by backup mode.
		if loc, ok := readLocalFile(t, mpQ.LocalRoot, "doc.txt"); !ok || loc != "local-initial" {
			t.Fatalf("local doc.txt altered in backup mode: %q (ok=%v)", loc, ok)
		}

		// Remote deletion re-uploads local file.
		if err := drvQ.SimulateDelete("doc.txt"); err != nil {
			t.Fatalf("SimulateDelete: %v", err)
		}
		waitUntil(t, 10*time.Second, "remote deletion re-uploaded in backup mode", func() bool {
			b, ok := readRemoteBytes(t, drvQ, "doc.txt")
			return ok && string(b) == "local-initial" && coord.MappingState(mpQ.ID) == engine.StateIdle
		})

		// Local delete with BackupDeleteRemote=false preserves remote copy.
		if err := os.Remove(filepath.Join(mpQ.LocalRoot, "doc.txt")); err != nil {
			t.Fatalf("os.Remove: %v", err)
		}
		if err := coord.TriggerScan(h.ctx, mpQ.ID); err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}
		waitForState(t, coord, mpQ.ID, engine.StateIdle, 10*time.Second)
		if b, ok := readRemoteBytes(t, drvQ, "doc.txt"); !ok || string(b) != "local-initial" {
			t.Fatalf("expected remote doc.txt preserved when BackupDeleteRemote=false, got %q (ok=%v)", string(b), ok)
		}
	})

	t.Run("auto_rename renames remote cloud conflict and BackupDeleteRemote=true deletes remote", func(t *testing.T) {
		h := newTestHarness(t)
		_, mpA, drvA := h.createAccountAndMapping("acc-a", "map-backup-a", state.ModeBackup, state.PolicyAutoRename, true, defaultCaps())

		writeLocalFile(t, mpA.LocalRoot, "photo.jpg", "local-raw")
		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mpA.ID, engine.StateIdle, 10*time.Second)

		// External remote edit on backed-up file -> remote renamed to (cloud conflict ...), local untouched + uploaded.
		if _, err := drvA.SimulateEdit("photo.jpg", []byte("remote-edited"), time.Now().UTC().Add(time.Second)); err != nil {
			t.Fatalf("SimulateEdit: %v", err)
		}
		waitUntil(t, 10*time.Second, "cloud conflict copy created and local re-uploaded", func() bool {
			if coord.MappingState(mpA.ID) != engine.StateIdle {
				return false
			}
			b, ok := readRemoteBytes(t, drvA, "photo.jpg")
			if !ok || string(b) != "local-raw" {
				return false
			}
			for _, e := range drvA.Snapshot() {
				if strings.HasPrefix(e.RelPath, "photo (cloud conflict ") {
					cb, okC := readRemoteBytes(t, drvA, e.RelPath)
					if okC && string(cb) == "remote-edited" {
						return true
					}
				}
			}
			return false
		})
		if loc, ok := readLocalFile(t, mpA.LocalRoot, "photo.jpg"); !ok || loc != "local-raw" {
			t.Fatalf("local photo.jpg must remain untouched, got %q (ok=%v)", loc, ok)
		}
		// Local must NOT have the cloud conflict file downloaded.
		entries, err := os.ReadDir(mpA.LocalRoot)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		for _, de := range entries {
			if strings.Contains(de.Name(), "cloud conflict") {
				t.Fatalf("backup mode must never download cloud conflict copy %q locally", de.Name())
			}
		}

		// Local delete with BackupDeleteRemote=true deletes remote photo.jpg while keeping cloud conflict copy.
		if err := os.Remove(filepath.Join(mpA.LocalRoot, "photo.jpg")); err != nil {
			t.Fatalf("os.Remove: %v", err)
		}
		waitUntil(t, 10*time.Second, "BackupDeleteRemote=true deletes remote photo.jpg", func() bool {
			_, ok := readRemoteBytes(t, drvA, "photo.jpg")
			return !ok && coord.MappingState(mpA.ID) == engine.StateIdle
		})
		var cloudConflictCount int
		for _, e := range drvA.Snapshot() {
			if strings.HasPrefix(e.RelPath, "photo (cloud conflict ") {
				cloudConflictCount++
			}
		}
		if cloudConflictCount != 1 {
			t.Fatalf("expected cloud conflict copy preserved after local delete, snapshot=%+v", drvA.Snapshot())
		}
	})
}

func TestEngine_CrashLeftoverTempAndSelectiveUnsyncSafety(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-1", "map-safety", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

	// Drop leftover crash temp file before Start; must be swept without uploading.
	staleName := ".insync-alt.tmp.stale"
	if !pathutil.IsStagingTempName(staleName) {
		t.Fatalf("sanity check: %q should be staging temp name", staleName)
	}
	writeLocalFile(t, mp.LocalRoot, staleName, "partial-download-garbage")
	writeLocalFile(t, mp.LocalRoot, "work/tracked.txt", "important-work")
	writeLocalFile(t, mp.LocalRoot, "clean/item.txt", "safe-to-unsync")

	coord := h.newCoordinator()
	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = coord.Stop(context.Background()) }()

	waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

	if _, exists := readLocalFile(t, mp.LocalRoot, staleName); exists {
		t.Fatalf("expected %s to be swept on Coordinator.Start", staleName)
	}
	if _, uploaded := readRemoteBytes(t, drv, staleName); uploaded {
		t.Fatalf("stale temp file %s must never be uploaded", staleName)
	}

	// Add an ignored file (.DS_Store) inside work/ and exclude both work/ and clean/ via selective_rules.
	writeLocalFile(t, mp.LocalRoot, "work/.DS_Store", "finder-meta")
	if err := h.store.SetSelectiveRules(h.ctx, mp.ID, []state.SelectiveRule{
		{RelPath: "work", Rule: state.SelectiveExclude},
		{RelPath: "clean", Rule: state.SelectiveExclude},
	}); err != nil {
		t.Fatalf("SetSelectiveRules: %v", err)
	}

	if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
		t.Fatalf("TriggerScan: %v", err)
	}
	waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

	// Protected folder work/ must NOT be deleted locally, and remote must still hold both.
	if loc, ok := readLocalFile(t, mp.LocalRoot, "work/tracked.txt"); !ok || loc != "important-work" {
		t.Fatalf("expected work/tracked.txt preserved locally, got %q (ok=%v)", loc, ok)
	}
	if _, ok := readLocalFile(t, mp.LocalRoot, "work/.DS_Store"); !ok {
		t.Fatal("expected work/.DS_Store preserved locally")
	}
	if _, ok := readRemoteBytes(t, drv, "work/tracked.txt"); !ok {
		t.Fatal("expected work/tracked.txt preserved on remote")
	}

	// Clean folder clean/ without ignored/un-uploaded files IS removed locally while kept remotely.
	if _, ok := readLocalFile(t, mp.LocalRoot, "clean/item.txt"); ok {
		t.Fatal("expected clean/item.txt to be removed locally when excluded cleanly")
	}
	if _, ok := readRemoteBytes(t, drv, "clean/item.txt"); !ok {
		t.Fatal("expected clean/item.txt preserved on remote after local selective unsync")
	}

	// Verify activity warning emitted for unsync-protected folder.
	acts, err := h.store.ListActivities(h.ctx, mp.ID, 50)
	if err != nil {
		t.Fatalf("ListActivities: %v", err)
	}
	var sawWarn bool
	for _, a := range acts {
		if a.RelPath == "work" && strings.Contains(a.Message, "ignored") {
			sawWarn = true
			break
		}
	}
	if !sawWarn {
		t.Fatalf("expected activity warning for unsync-protected work/, got %+v", acts)
	}
}

func TestEngine_SwapStagingMoves_CorruptDBRebuild_And_PauseAllPoll(t *testing.T) {
	t.Run("file and directory swap staging moves converge without corruption", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-swap", "map-swap", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		writeLocalFile(t, mp.LocalRoot, "a.txt", "alpha")
		writeLocalFile(t, mp.LocalRoot, "b.txt", "beta")
		writeLocalFile(t, mp.LocalRoot, "dirA/f.txt", "dir-alpha")
		writeLocalFile(t, mp.LocalRoot, "dirB/g.txt", "dir-beta")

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

		// Swap a.txt <-> b.txt on remote while editing local a.txt (forces .insync-alt.tmp.swap-* local swap).
		if _, err := drv.SimulateRename("a.txt", ".insync-alt.tmp.testswap"); err != nil {
			t.Fatalf("SimulateRename a->tmp: %v", err)
		}
		if _, err := drv.SimulateRename("b.txt", "a.txt"); err != nil {
			t.Fatalf("SimulateRename b->a: %v", err)
		}
		if _, err := drv.SimulateRename(".insync-alt.tmp.testswap", "b.txt"); err != nil {
			t.Fatalf("SimulateRename tmp->b: %v", err)
		}
		writeLocalFile(t, mp.LocalRoot, "a.txt", "alpha-edited")

		// Swap dirA <-> dirB locally (forces .insync-alt.tmp.swap-* remote dir swap).
		tmpDir := filepath.Join(mp.LocalRoot, ".insync-alt.tmp.localdirswap")
		dirA := filepath.Join(mp.LocalRoot, "dirA")
		dirB := filepath.Join(mp.LocalRoot, "dirB")
		if err := os.Rename(dirA, tmpDir); err != nil {
			t.Fatalf("Rename dirA->tmp: %v", err)
		}
		if err := os.Rename(dirB, dirA); err != nil {
			t.Fatalf("Rename dirB->dirA: %v", err)
		}
		if err := os.Rename(tmpDir, dirB); err != nil {
			t.Fatalf("Rename tmp->dirB: %v", err)
		}

		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("TriggerScan after swaps: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if b, ok := readRemoteBytes(t, drv, "a.txt"); !ok || string(b) != "beta" {
			t.Fatalf("remote a.txt = %q, want beta", string(b))
		}
		if b, ok := readRemoteBytes(t, drv, "b.txt"); !ok || string(b) != "alpha-edited" {
			t.Fatalf("remote b.txt = %q, want alpha-edited", string(b))
		}
		if loc, ok := readLocalFile(t, mp.LocalRoot, "a.txt"); !ok || loc != "beta" {
			t.Fatalf("local a.txt = %q, want beta", loc)
		}
		if loc, ok := readLocalFile(t, mp.LocalRoot, "b.txt"); !ok || loc != "alpha-edited" {
			t.Fatalf("local b.txt = %q, want alpha-edited", loc)
		}
		if b, ok := readRemoteBytes(t, drv, "dirA/g.txt"); !ok || string(b) != "dir-beta" {
			t.Fatalf("remote dirA/g.txt = %q, want dir-beta", string(b))
		}
		if b, ok := readRemoteBytes(t, drv, "dirB/f.txt"); !ok || string(b) != "dir-alpha" {
			t.Fatalf("remote dirB/f.txt = %q, want dir-alpha", string(b))
		}
		if _, err := h.store.GetEntry(h.ctx, mp.ID, "dirA/f.txt"); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("expected stale Base dirA/f.txt deleted after swap, err=%v", err)
		}
	})

	t.Run("corrupt sqlite recovery rebuilds baseline without duplicating identical files", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		if err := os.WriteFile(dbPath, []byte("not-a-sqlite-database"), 0o644); err != nil {
			t.Fatalf("WriteFile corrupt db: %v", err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		res, err := state.Open(ctx, dbPath)
		if err != nil {
			t.Fatalf("state.Open corrupt recovery: %v", err)
		}
		defer func() { _ = res.Store.Close() }()
		if !res.RecoveredFromCorruption {
			t.Fatal("expected RecoveredFromCorruption=true")
		}

		localRoot := filepath.Join(dir, "sync")
		writeLocalFile(t, localRoot, "existing.txt", "identical-bytes")

		acct, err := res.Store.CreateAccount(ctx, state.Account{ID: "acc", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp, err := res.Store.CreateMapping(ctx, state.Mapping{
			ID:        "map-rebuild",
			AccountID: acct.ID,
			LocalRoot: localRoot,
			Mode:      state.ModeTwoWay,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}
		drv := mockdrive.New(defaultCaps())
		if _, err := drv.SimulateEdit("existing.txt", []byte("identical-bytes"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit: %v", err)
		}

		coord, err := engine.NewCoordinator(engine.Options{
			Store: res.Store,
			StoreFactory: func(context.Context, state.Account, state.Mapping) (backend.RemoteStore, error) {
				return drv, nil
			},
			DebounceWindow: 30 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewCoordinator: %v", err)
		}
		if err := coord.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)
		if snap := drv.Snapshot(); len(snap) != 1 {
			t.Fatalf("expected 1 converged file on remote after DB rebuild, got %+v", snap)
		}
		if entry, err := res.Store.GetEntry(ctx, mp.ID, "existing.txt"); err != nil || entry.RemoteID == "" {
			t.Fatalf("expected rebuilt Base entry for existing.txt, got %+v (err=%v)", entry, err)
		}
	})

	t.Run("multi-mapping PauseAll ResumeAll and fallback poll without ChangeNotify", func(t *testing.T) {
		h := newTestHarness(t)
		noNotifyCaps := defaultCaps()
		noNotifyCaps.SupportsChangeNotify = false

		local1 := filepath.Join(h.t.TempDir(), "m1")
		local2 := filepath.Join(h.t.TempDir(), "m2")
		_ = os.MkdirAll(local1, 0o755)
		_ = os.MkdirAll(local2, 0o755)

		acct, err := h.store.CreateAccount(h.ctx, state.Account{ID: "acc-multi", Provider: "mockdrive", CredentialKey: "k"})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		mp1, err := h.store.CreateMapping(h.ctx, state.Mapping{
			ID:              "m1",
			AccountID:       acct.ID,
			LocalRoot:       local1,
			RemoteRoot:      "sub/drive1",
			Mode:            state.ModeTwoWay,
			PollIntervalSec: 1,
		})
		if err != nil {
			t.Fatalf("CreateMapping m1: %v", err)
		}
		mp2, err := h.store.CreateMapping(h.ctx, state.Mapping{
			ID:        "m2",
			AccountID: acct.ID,
			LocalRoot: local2,
			Mode:      state.ModeBackup,
		})
		if err != nil {
			t.Fatalf("CreateMapping m2: %v", err)
		}
		drv1 := mockdrive.New(noNotifyCaps)
		drv2 := mockdrive.New(defaultCaps())
		h.setRemoteStore(mp1.ID, drv1)
		h.setRemoteStore(mp2.ID, drv2)

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp1.ID, engine.StateIdle, 10*time.Second)
		waitForState(t, coord, mp2.ID, engine.StateIdle, 10*time.Second)

		if err := coord.PauseAll(h.ctx); err != nil {
			t.Fatalf("PauseAll: %v", err)
		}
		waitForState(t, coord, mp1.ID, engine.StatePaused, 5*time.Second)
		waitForState(t, coord, mp2.ID, engine.StatePaused, 5*time.Second)

		if err := coord.ResumeAll(h.ctx); err != nil {
			t.Fatalf("ResumeAll: %v", err)
		}
		waitForState(t, coord, mp1.ID, engine.StateIdle, 5*time.Second)
		waitForState(t, coord, mp2.ID, engine.StateIdle, 5*time.Second)

		// Verify fallback polling picks up remote edit under RemoteRoot without WatchChanges.
		if _, err := drv1.SimulateEdit("sub/drive1/polled.txt", []byte("from-poll"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit: %v", err)
		}
		waitUntil(t, 5*time.Second, "fallback poll downloads sub/drive1/polled.txt", func() bool {
			loc, ok := readLocalFile(t, mp1.LocalRoot, "polled.txt")
			return ok && loc == "from-poll"
		})
	})
}

func TestEngine_PreservesLeftoverSwapStagingAndEmitsWarning(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-swap-preserve", "map-swap-preserve", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

	writeLocalFile(t, mp.LocalRoot, ".insync-alt.tmp.stale", "disposable-download")
	writeLocalFile(t, mp.LocalRoot, ".insync-alt.tmp.swap-1", "stranded-swap-file")
	writeLocalFile(t, mp.LocalRoot, ".insync-alt.tmp.swap-2/nested.txt", "stranded-swap-dir")
	writeLocalFile(t, mp.LocalRoot, "normal.txt", "ok")

	ch, unsub := h.bus.Subscribe()
	defer unsub()

	coord := h.newCoordinator()
	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = coord.Stop(context.Background()) }()

	waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

	if _, ok := readLocalFile(t, mp.LocalRoot, ".insync-alt.tmp.stale"); ok {
		t.Fatal("expected disposable .insync-alt.tmp.stale to be swept")
	}
	if got, ok := readLocalFile(t, mp.LocalRoot, ".insync-alt.tmp.swap-1"); !ok || got != "stranded-swap-file" {
		t.Fatalf("expected .insync-alt.tmp.swap-1 preserved, got %q (ok=%v)", got, ok)
	}
	if got, ok := readLocalFile(t, mp.LocalRoot, ".insync-alt.tmp.swap-2/nested.txt"); !ok || got != "stranded-swap-dir" {
		t.Fatalf("expected .insync-alt.tmp.swap-2/nested.txt preserved, got %q (ok=%v)", got, ok)
	}
	for _, e := range drv.Snapshot() {
		if strings.HasPrefix(e.RelPath, ".insync-alt.tmp.") {
			t.Fatalf("staging entry %q must never be uploaded", e.RelPath)
		}
	}

	acts, err := h.store.ListActivities(h.ctx, mp.ID, 50)
	if err != nil {
		t.Fatalf("ListActivities: %v", err)
	}
	sawSwap1, sawSwap2 := false, false
	for _, a := range acts {
		if a.Kind == "warning" && a.RelPath == ".insync-alt.tmp.swap-1" {
			sawSwap1 = true
		}
		if a.Kind == "warning" && a.RelPath == ".insync-alt.tmp.swap-2" {
			sawSwap2 = true
		}
	}
	if !sawSwap1 || !sawSwap2 {
		t.Fatalf("expected warning activities for both leftover swap entries, got: %+v", acts)
	}

	// Also confirm bus published the warnings.
	var busSwap1, busSwap2 bool
drainBus:
	for {
		select {
		case ev := <-ch:
			if ev.Type == engine.EventActivityAdded && ev.Activity != nil && ev.Activity.Kind == "warning" {
				if ev.Activity.RelPath == ".insync-alt.tmp.swap-1" {
					busSwap1 = true
				}
				if ev.Activity.RelPath == ".insync-alt.tmp.swap-2" {
					busSwap2 = true
				}
			}
		default:
			break drainBus
		}
	}
	if !busSwap1 || !busSwap2 {
		t.Fatalf("expected ProgressBus activity warnings for leftover swaps, got busSwap1=%v busSwap2=%v", busSwap1, busSwap2)
	}
}

func TestEngine_FailedDownloadPreservesCollidingAliases(t *testing.T) {
	t.Run("NFD alias preserved when download fails and empty NFD parent pruned on retry", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-nfd", "map-nfd-safe", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		nfdRel := "Cafe\u0301/doc.txt"
		nfcRel := "Caf\u00e9/doc.txt"
		writeLocalFile(t, mp.LocalRoot, nfdRel, "v1-local")
		if _, err := drv.SimulateEdit(nfcRel, []byte("v1-local"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit initial: %v", err)
		}

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		// Inject persistent download failure, then update NFC remote file.
		drv.InjectError("download", "*", backend.ErrPermissionDenied)
		if _, err := drv.SimulateEdit(nfcRel, []byte("v2-remote"), time.Now().UTC().Add(time.Second)); err != nil {
			t.Fatalf("SimulateEdit v2: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateDegraded, 10*time.Second)

		// Local NFD file must NOT be deleted when download fails.
		if got, ok := readLocalFile(t, mp.LocalRoot, nfdRel); !ok || got != "v1-local" {
			t.Fatalf("expected NFD file %q preserved on download failure, got %q (ok=%v)", nfdRel, got, ok)
		}

		// Clear error and retry: NFC replaces NFD and empty NFD parent dir is removed (when distinct from NFC).
		drv.ClearError("download", "*")
		if err := coord.RetryAll(h.ctx); err != nil {
			t.Fatalf("RetryAll: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if got, ok := readLocalFile(t, mp.LocalRoot, nfcRel); !ok || got != "v2-remote" {
			t.Fatalf("expected NFC file %q = v2-remote, got %q (ok=%v)", nfcRel, got, ok)
		}
		if _, err := os.Lstat(filepath.Join(mp.LocalRoot, "Cafe\u0301")); !errors.Is(err, os.ErrNotExist) {
			// Verify only if OS treats NFD and NFC dirs as distinct entries.
			if entries, rdErr := os.ReadDir(mp.LocalRoot); rdErr == nil {
				var nfdCount int
				for _, de := range entries {
					if de.Name() == "Cafe\u0301" {
						nfdCount++
					}
				}
				if nfdCount > 0 {
					t.Fatalf("expected empty NFD dir Cafe\\u0301 to be pruned, entries=%+v", entries)
				}
			}
		}
	})

	t.Run("keep_remote on path_case_collision preserves local colliding file when download fails", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-cc-safe", "map-cc-safe", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		writeLocalFile(t, mp.LocalRoot, "Report.txt", "upper-local")
		coord := h.newCoordinator(func(o *engine.Options) {
			o.CaseInsensitiveFS = boolPtr(true)
		})
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if err := coord.PauseMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("PauseMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StatePaused, 5*time.Second)

		if _, err := drv.SimulateEdit("report.txt", []byte("lower-remote"), time.Now().UTC().Add(time.Second)); err != nil {
			t.Fatalf("SimulateEdit(report.txt): %v", err)
		}
		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateConflict, 10*time.Second)

		conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending)
		if err != nil || len(conflicts) != 1 {
			t.Fatalf("expected 1 case-collision conflict, got %+v (err=%v)", conflicts, err)
		}

		// Fail Download: local Report.txt and remote casings must remain intact.
		drv.InjectError("download", "report.txt", backend.ErrPermissionDenied)
		if err := coord.ResolveConflict(h.ctx, conflicts[0].ID, "keep_remote"); err == nil {
			t.Fatal("expected ResolveConflict(keep_remote) to fail on download error")
		}
		if got, ok := readLocalFile(t, mp.LocalRoot, "Report.txt"); !ok || got != "upper-local" {
			t.Fatalf("expected Report.txt preserved on failed keep_remote, got %q (ok=%v)", got, ok)
		}
		if b, ok := readRemoteBytes(t, drv, "Report.txt"); !ok || string(b) != "upper-local" {
			t.Fatalf("expected remote Report.txt preserved on failed keep_remote, got %q (ok=%v)", string(b), ok)
		}

		// Clear error and retry ResolveConflict(keep_remote): succeeds cleanly.
		drv.ClearError("download", "report.txt")
		if err := coord.ResolveConflict(h.ctx, conflicts[0].ID, "keep_remote"); err != nil {
			t.Fatalf("ResolveConflict(keep_remote) retry: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)
		if got, ok := readLocalFile(t, mp.LocalRoot, "report.txt"); !ok || got != "lower-remote" {
			t.Fatalf("expected local report.txt = lower-remote, got %q (ok=%v)", got, ok)
		}
		if _, ok := readRemoteBytes(t, drv, "Report.txt"); ok {
			t.Fatal("expected colliding remote Report.txt removed after keep_remote succeeded")
		}
	})
}

type failNthMoveStore struct {
	backend.RemoteStore
	mu       sync.Mutex
	failAt   int
	moveCall int
	failErr  error
}

func (s *failNthMoveStore) Move(ctx context.Context, fromRelPath, toRelPath string) (backend.RemoteEntry, error) {
	s.mu.Lock()
	s.moveCall++
	shouldFail := s.failAt > 0 && s.moveCall == s.failAt
	err := s.failErr
	s.mu.Unlock()
	if shouldFail {
		return backend.RemoteEntry{}, err
	}
	return s.RemoteStore.Move(ctx, fromRelPath, toRelPath)
}

func TestEngine_FailedSwapRollback_And_AutoRenameDownloadFirst(t *testing.T) {
	t.Run("failed remote dir swap rolls back cleanly without stranding tmp or losing Base", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-swap-rb", "map-swap-rb", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
		wrapped := &failNthMoveStore{
			RemoteStore: drv,
			failAt:      3,
			failErr:     backend.ErrPermissionDenied,
		}
		h.setRemoteStore(mp.ID, wrapped)

		writeLocalFile(t, mp.LocalRoot, "dirA/f.txt", "alpha")
		writeLocalFile(t, mp.LocalRoot, "dirB/g.txt", "beta")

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

		// Local dirA <-> dirB swap triggers 3-step MoveRemote (step 3 fails).
		tmpDir := filepath.Join(mp.LocalRoot, ".insync-alt.tmp.swaptest")
		if err := os.Rename(filepath.Join(mp.LocalRoot, "dirA"), tmpDir); err != nil {
			t.Fatalf("Rename dirA->tmp: %v", err)
		}
		if err := os.Rename(filepath.Join(mp.LocalRoot, "dirB"), filepath.Join(mp.LocalRoot, "dirA")); err != nil {
			t.Fatalf("Rename dirB->dirA: %v", err)
		}
		if err := os.Rename(tmpDir, filepath.Join(mp.LocalRoot, "dirB")); err != nil {
			t.Fatalf("Rename tmp->dirB: %v", err)
		}

		if err := coord.ResumeMapping(h.ctx, mp.ID); err == nil {
			t.Fatal("expected ResumeMapping to return error when step 3 MoveRemote fails")
		}
		waitForState(t, coord, mp.ID, engine.StateDegraded, 10*time.Second)

		// Remote must be rolled back to original dirA/f.txt & dirB/g.txt with zero swap temps.
		for _, e := range drv.Snapshot() {
			if strings.HasPrefix(e.RelPath, ".insync-alt.tmp.") {
				t.Fatalf("stranded remote swap entry found after rollback: %+v", e)
			}
		}
		if b, ok := readRemoteBytes(t, drv, "dirA/f.txt"); !ok || string(b) != "alpha" {
			t.Fatalf("expected rolled-back remote dirA/f.txt = alpha, got %q (ok=%v)", string(b), ok)
		}
		if b, ok := readRemoteBytes(t, drv, "dirB/g.txt"); !ok || string(b) != "beta" {
			t.Fatalf("expected rolled-back remote dirB/g.txt = beta, got %q (ok=%v)", string(b), ok)
		}
		for _, wantBase := range []string{"dirA", "dirA/f.txt", "dirB", "dirB/g.txt"} {
			if _, err := h.store.GetEntry(h.ctx, mp.ID, wantBase); err != nil {
				t.Fatalf("expected Base entry %q preserved after swap rollback, err=%v", wantBase, err)
			}
		}

		// Disable fault and retry: swap now completes cleanly.
		wrapped.mu.Lock()
		wrapped.failAt = 0
		wrapped.mu.Unlock()
		if err := coord.RetryAll(h.ctx); err != nil {
			t.Fatalf("RetryAll: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)
		if b, ok := readRemoteBytes(t, drv, "dirA/g.txt"); !ok || string(b) != "beta" {
			t.Fatalf("expected remote dirA/g.txt = beta after recovery, got %q (ok=%v)", string(b), ok)
		}
		if b, ok := readRemoteBytes(t, drv, "dirB/f.txt"); !ok || string(b) != "alpha" {
			t.Fatalf("expected remote dirB/f.txt = alpha after recovery, got %q (ok=%v)", string(b), ok)
		}
	})

	t.Run("auto_rename local_edit_remote_edit downloads remote first when upload fails", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-ar", "map-ar-atomic", state.ModeTwoWay, state.PolicyAutoRename, false, defaultCaps())

		writeLocalFile(t, mp.LocalRoot, "doc.txt", "v1")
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

		writeLocalFile(t, mp.LocalRoot, "doc.txt", "local-v2")
		if _, err := drv.SimulateEdit("doc.txt", []byte("remote-v2"), time.Now().UTC().Add(time.Second)); err != nil {
			t.Fatalf("SimulateEdit: %v", err)
		}
		drv.InjectError("upload", "*", backend.ErrPermissionDenied)

		if err := coord.ResumeMapping(h.ctx, mp.ID); err == nil {
			t.Fatal("expected ResumeMapping to return error when conflict-copy upload fails")
		}
		waitForState(t, coord, mp.ID, engine.StateDegraded, 10*time.Second)

		// Even though conflict-copy upload failed, doc.txt MUST already hold remote-v2 and updated Base.
		if loc, ok := readLocalFile(t, mp.LocalRoot, "doc.txt"); !ok || loc != "remote-v2" {
			t.Fatalf("expected doc.txt locally updated to remote-v2, got %q (ok=%v)", loc, ok)
		}
		baseDoc, err := h.store.GetEntry(h.ctx, mp.ID, "doc.txt")
		if err != nil || baseDoc.Size != int64(len("remote-v2")) {
			t.Fatalf("expected Base[doc.txt] updated to remote-v2, got %+v (err=%v)", baseDoc, err)
		}

		// Clear upload error and retry: must converge with zero conflicts.
		drv.ClearError("upload", "*")
		if err := coord.RetryAll(h.ctx); err != nil {
			t.Fatalf("RetryAll: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, ""); err != nil || len(conflicts) != 0 {
			t.Fatalf("expected 0 spurious conflicts on retry, got %+v (err=%v)", conflicts, err)
		}
		var foundCopy bool
		for _, e := range drv.Snapshot() {
			if strings.HasPrefix(e.RelPath, "doc (conflict testhost ") {
				b, ok := readRemoteBytes(t, drv, e.RelPath)
				if ok && string(b) == "local-v2" {
					foundCopy = true
				}
			}
		}
		if !foundCopy {
			t.Fatalf("expected conflict copy uploaded on retry, snapshot=%+v", drv.Snapshot())
		}
	})
}

type closableWatchStore struct {
	*mockdrive.MockDrive
	mu         sync.Mutex
	calls      int
	watchCh    chan backend.ChangeEvent
	errOnRetry bool
}

func (s *closableWatchStore) WatchChanges(ctx context.Context) (<-chan backend.ChangeEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.calls == 1 {
		return s.watchCh, nil
	}
	if s.errOnRetry {
		return nil, errors.New("watch closed")
	}
	return s.MockDrive.WatchChanges(ctx)
}

func TestEngine_WatchChangesCloseFallsBackToPolling(t *testing.T) {
	h := newTestHarness(t)
	localRoot := filepath.Join(h.t.TempDir(), "poll-fb")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	acct, err := h.store.CreateAccount(h.ctx, state.Account{ID: "acc-fb", Provider: "mockdrive", CredentialKey: "k"})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	mp, err := h.store.CreateMapping(h.ctx, state.Mapping{
		ID:              "map-poll-fb",
		AccountID:       acct.ID,
		LocalRoot:       localRoot,
		Mode:            state.ModeTwoWay,
		PollIntervalSec: 1,
	})
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}

	drv := mockdrive.New(defaultCaps())
	watchCh := make(chan backend.ChangeEvent)
	wrapped := &closableWatchStore{
		MockDrive:  drv,
		watchCh:    watchCh,
		errOnRetry: true,
	}
	h.setRemoteStore(mp.ID, wrapped)

	coord := h.newCoordinator()
	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = coord.Stop(context.Background()) }()
	waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

	// Simulate remote WatchChanges stream dropping mid-session.
	close(watchCh)
	time.Sleep(150 * time.Millisecond)

	if _, err := drv.SimulateEdit("after-close.txt", []byte("from-fallback-poll"), time.Now().UTC()); err != nil {
		t.Fatalf("SimulateEdit: %v", err)
	}

	waitUntil(t, 5*time.Second, "fallback polling downloads remote edit after WatchChanges closed", func() bool {
		loc, ok := readLocalFile(t, mp.LocalRoot, "after-close.txt")
		return ok && loc == "from-fallback-poll"
	})
}

type blockingListStore struct {
	*mockdrive.MockDrive
	enteredOnce sync.Once
	enteredCh   chan struct{}
	unblockCh   chan struct{}
}

func (s *blockingListStore) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	s.enteredOnce.Do(func() {
		close(s.enteredCh)
	})
	// Intentionally ignore ctx to simulate a wedged backend call and exercise Stop(ctx) timeout.
	<-s.unblockCh
	return s.MockDrive.List(ctx, remoteRelRoot)
}

func TestEngine_StopHonorsContextDeadline(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-stop", "map-stop-ctx", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

	blocked := &blockingListStore{
		MockDrive: drv,
		enteredCh: make(chan struct{}),
		unblockCh: make(chan struct{}),
	}
	h.setRemoteStore(mp.ID, blocked)

	coord := h.newCoordinator()
	if err := coord.Start(h.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() {
		select {
		case <-blocked.unblockCh:
		default:
			close(blocked.unblockCh)
		}
		_ = coord.Stop(context.Background())
	}()

	select {
	case <-blocked.enteredCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for wedged List call")
	}

	stopCtx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	start := time.Now()
	err := coord.Stop(stopCtx)
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stop(stopCtx) err = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > time.Second {
		t.Fatalf("Stop(stopCtx) blocked too long: %s", elapsed)
	}
}

func TestEngine_UploadDirTreeSkipsIgnoredAndTempFiles(t *testing.T) {
	t.Run("auto_rename directory conflict skips ignored and staging temp files", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-ign-dir", "map-ign-dir", state.ModeTwoWay, state.PolicyAutoRename, false, defaultCaps())

		if err := h.store.SetIgnoreRules(h.ctx, mp.ID, []state.IgnoreRule{
			{Pattern: "ignored_sub/"},
		}); err != nil {
			t.Fatalf("SetIgnoreRules: %v", err)
		}

		// Concurrent unbaselined dir vs file creation forces AutoRenameLocalConflict -> uploadDirTree.
		writeLocalFile(t, mp.LocalRoot, "bundle/keep.txt", "keep-me")
		writeLocalFile(t, mp.LocalRoot, "bundle/.DS_Store", "finder")
		writeLocalFile(t, mp.LocalRoot, "bundle/~$draft.docx", "lock")
		writeLocalFile(t, mp.LocalRoot, "bundle/.insync-alt.tmp.999", "tmp")
		writeLocalFile(t, mp.LocalRoot, "bundle/ignored_sub/secret.txt", "secret")
		if _, err := drv.SimulateEdit("bundle", []byte("remote-file-replacing-dir"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit(bundle): %v", err)
		}

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		var foundKeep bool
		for _, e := range drv.Snapshot() {
			if strings.HasPrefix(e.RelPath, "bundle (conflict testhost ") {
				if strings.HasSuffix(e.RelPath, "/keep.txt") {
					foundKeep = true
				}
				if strings.Contains(e.RelPath, ".DS_Store") ||
					strings.Contains(e.RelPath, "~$draft.docx") ||
					strings.Contains(e.RelPath, ".insync-alt.tmp.") ||
					strings.Contains(e.RelPath, "ignored_sub") {
					t.Fatalf("uploadDirTree uploaded ignored/temp entry: %q", e.RelPath)
				}
			}
		}
		if !foundKeep {
			t.Fatalf("expected conflict dir keep.txt uploaded, snapshot=%+v", drv.Snapshot())
		}
	})

	t.Run("resolveConflict keep_both directory skips ignored and staging temp files", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-ign-dir-q", "map-ign-dir-q", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		if err := h.store.SetIgnoreRules(h.ctx, mp.ID, []state.IgnoreRule{
			{Pattern: "ignored_sub/"},
		}); err != nil {
			t.Fatalf("SetIgnoreRules: %v", err)
		}

		writeLocalFile(t, mp.LocalRoot, "pkg/keep.txt", "keep-me")
		writeLocalFile(t, mp.LocalRoot, "pkg/.DS_Store", "finder")
		writeLocalFile(t, mp.LocalRoot, "pkg/~$draft.docx", "lock")
		writeLocalFile(t, mp.LocalRoot, "pkg/.insync-alt.tmp.999", "tmp")
		writeLocalFile(t, mp.LocalRoot, "pkg/ignored_sub/secret.txt", "secret")
		if _, err := drv.SimulateEdit("pkg", []byte("remote-file"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit(pkg): %v", err)
		}

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateConflict, 10*time.Second)

		conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending)
		if err != nil || len(conflicts) != 1 {
			t.Fatalf("expected 1 conflict, got %+v (err=%v)", conflicts, err)
		}
		if err := coord.ResolveConflict(h.ctx, conflicts[0].ID, "keep_both"); err != nil {
			t.Fatalf("ResolveConflict(keep_both): %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		var foundKeep bool
		for _, e := range drv.Snapshot() {
			if strings.HasPrefix(e.RelPath, "pkg (conflict testhost ") {
				if strings.HasSuffix(e.RelPath, "/keep.txt") {
					foundKeep = true
				}
				if strings.Contains(e.RelPath, ".DS_Store") ||
					strings.Contains(e.RelPath, "~$draft.docx") ||
					strings.Contains(e.RelPath, ".insync-alt.tmp.") ||
					strings.Contains(e.RelPath, "ignored_sub") {
					t.Fatalf("uploadDirTree uploaded ignored/temp entry: %q", e.RelPath)
				}
			}
		}
		if !foundKeep {
			t.Fatalf("expected conflict dir keep.txt uploaded, snapshot=%+v", drv.Snapshot())
		}
	})
}

type statInterceptStore struct {
	*mockdrive.MockDrive
	mu       sync.Mutex
	statHook func(relPath string) error
}

func (s *statInterceptStore) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	s.mu.Lock()
	hook := s.statHook
	s.mu.Unlock()
	if hook != nil {
		if err := hook(remoteRelPath); err != nil {
			return backend.RemoteEntry{}, err
		}
	}
	return s.MockDrive.Stat(ctx, remoteRelPath)
}

func TestEngine_ExistsOnEither_PropagatesErrors_And_CaseFolds(t *testing.T) {
	fixedNow := time.Date(2026, 12, 23, 14, 5, 9, 0, time.UTC)

	t.Run("propagates non-ErrNotFound Stat errors", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-ex-err", "map-ex-err", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
		wrapped := &statInterceptStore{MockDrive: drv}
		h.setRemoteStore(mp.ID, wrapped)

		writeLocalFile(t, mp.LocalRoot, "doc.txt", "base")
		coord := h.newCoordinator(func(o *engine.Options) {
			o.Now = func() time.Time { return fixedNow }
		})
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if err := coord.PauseMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("PauseMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StatePaused, 5*time.Second)

		writeLocalFile(t, mp.LocalRoot, "doc.txt", "local-edit")
		if _, err := drv.SimulateEdit("doc.txt", []byte("remote-edit"), fixedNow.Add(time.Second)); err != nil {
			t.Fatalf("SimulateEdit: %v", err)
		}
		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateConflict, 10*time.Second)

		conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending)
		if err != nil || len(conflicts) != 1 {
			t.Fatalf("expected 1 conflict, got %+v (err=%v)", conflicts, err)
		}

		wrapped.mu.Lock()
		wrapped.statHook = func(relPath string) error {
			if strings.Contains(relPath, "(conflict") {
				return backend.ErrPermissionDenied
			}
			return nil
		}
		wrapped.mu.Unlock()

		err = coord.ResolveConflict(h.ctx, conflicts[0].ID, "keep_both")
		if !errors.Is(err, backend.ErrPermissionDenied) {
			t.Fatalf("ResolveConflict(keep_both) err = %v, want ErrPermissionDenied", err)
		}
		if loc, ok := readLocalFile(t, mp.LocalRoot, "doc.txt"); !ok || loc != "local-edit" {
			t.Fatalf("expected local doc.txt preserved after existsOnEither error, got %q (ok=%v)", loc, ok)
		}
		stillPending, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending)
		if err != nil || len(stillPending) != 1 {
			t.Fatalf("expected conflict still pending after error, got %+v (err=%v)", stillPending, err)
		}
	})

	t.Run("retries transient Stat error and appends _2 on case-folded remote collision", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-ex-cf", "map-ex-cf", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
		var statAttempts atomic.Int32
		wrapped := &statInterceptStore{
			MockDrive: drv,
			statHook: func(relPath string) error {
				if strings.Contains(relPath, "(conflict") && statAttempts.Add(1) == 1 {
					return backend.ErrTransient
				}
				return nil
			},
		}
		h.setRemoteStore(mp.ID, wrapped)

		writeLocalFile(t, mp.LocalRoot, "doc.txt", "base")
		coord := h.newCoordinator(func(o *engine.Options) {
			o.CaseInsensitiveFS = boolPtr(true)
			o.Now = func() time.Time { return fixedNow }
		})
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if err := coord.PauseMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("PauseMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StatePaused, 5*time.Second)

		// Pre-create a different-casing conflict copy on CaseSensitive remote ("Doc (conflict ...).txt").
		if _, err := drv.SimulateEdit("Doc (conflict testhost 2026-12-23 140509).txt", []byte("existing-upper-copy"), fixedNow); err != nil {
			t.Fatalf("SimulateEdit existing upper copy: %v", err)
		}
		writeLocalFile(t, mp.LocalRoot, "doc.txt", "local-edit")
		if _, err := drv.SimulateEdit("doc.txt", []byte("remote-edit"), fixedNow.Add(time.Second)); err != nil {
			t.Fatalf("SimulateEdit doc.txt: %v", err)
		}

		if err := coord.ResumeMapping(h.ctx, mp.ID); err != nil {
			t.Fatalf("ResumeMapping: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateConflict, 10*time.Second)

		conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending)
		if err != nil || len(conflicts) != 1 {
			t.Fatalf("expected 1 conflict, got %+v (err=%v)", conflicts, err)
		}

		if err := coord.ResolveConflict(h.ctx, conflicts[0].ID, "keep_both"); err != nil {
			t.Fatalf("ResolveConflict(keep_both): %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if statAttempts.Load() < 2 {
			t.Fatalf("expected transient Stat error retry, attempts=%d", statAttempts.Load())
		}
		wantSuffixed := "doc (conflict testhost 2026-12-23 140509)_2.txt"
		if b, ok := readRemoteBytes(t, drv, wantSuffixed); !ok || string(b) != "local-edit" {
			t.Fatalf("expected case-folded collision copy %q on remote, got %q (ok=%v, snap=%+v)", wantSuffixed, string(b), ok, drv.Snapshot())
		}
	})
}

type hookRemoteStore struct {
	*mockdrive.MockDrive
	mu         sync.Mutex
	listHook   func(remoteRoot string) error
	statHook   func(remoteRelPath string) error
	deleteHook func(remoteRelPath string) error
}

func (s *hookRemoteStore) List(ctx context.Context, remoteRoot string) ([]backend.RemoteEntry, error) {
	s.mu.Lock()
	hook := s.listHook
	s.mu.Unlock()
	if hook != nil {
		if err := hook(remoteRoot); err != nil {
			return nil, err
		}
	}
	return s.MockDrive.List(ctx, remoteRoot)
}

func (s *hookRemoteStore) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	s.mu.Lock()
	hook := s.statHook
	s.mu.Unlock()
	if hook != nil {
		if err := hook(remoteRelPath); err != nil {
			return backend.RemoteEntry{}, err
		}
	}
	return s.MockDrive.Stat(ctx, remoteRelPath)
}

func (s *hookRemoteStore) Delete(ctx context.Context, remoteRelPath string) error {
	s.mu.Lock()
	hook := s.deleteHook
	s.mu.Unlock()
	if hook != nil {
		if err := hook(remoteRelPath); err != nil {
			return err
		}
	}
	return s.MockDrive.Delete(ctx, remoteRelPath)
}

func TestEngine_LeftoverSwapPreservedAndNextSwapUsesSwap2(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-swap-resv", "map-swap-resv", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

	writeLocalFile(t, mp.LocalRoot, "a.txt", "alpha")
	writeLocalFile(t, mp.LocalRoot, "b.txt", "beta")

	coord1 := h.newCoordinator()
	if err := coord1.Start(h.ctx); err != nil {
		t.Fatalf("coord1.Start: %v", err)
	}
	waitForState(t, coord1, mp.ID, engine.StateIdle, 10*time.Second)
	if err := coord1.Stop(context.Background()); err != nil {
		t.Fatalf("coord1.Stop: %v", err)
	}

	// Preserve a stranded local .insync-alt.tmp.swap-1 across restart.
	writeLocalFile(t, mp.LocalRoot, ".insync-alt.tmp.swap-1", "stranded-swap")

	// Swap a.txt <-> b.txt remotely while editing local a.txt so the planner must allocate a local swap temp.
	if _, err := drv.SimulateRename("a.txt", ".insync-alt.tmp.rswap"); err != nil {
		t.Fatalf("SimulateRename a->tmp: %v", err)
	}
	if _, err := drv.SimulateRename("b.txt", "a.txt"); err != nil {
		t.Fatalf("SimulateRename b->a: %v", err)
	}
	if _, err := drv.SimulateRename(".insync-alt.tmp.rswap", "b.txt"); err != nil {
		t.Fatalf("SimulateRename tmp->b: %v", err)
	}
	writeLocalFile(t, mp.LocalRoot, "a.txt", "alpha-edited")

	coord2 := h.newCoordinator()
	if err := coord2.Start(h.ctx); err != nil {
		t.Fatalf("coord2.Start: %v", err)
	}
	defer func() { _ = coord2.Stop(context.Background()) }()

	waitForState(t, coord2, mp.ID, engine.StateIdle, 10*time.Second)

	if stranded, ok := readLocalFile(t, mp.LocalRoot, ".insync-alt.tmp.swap-1"); !ok || stranded != "stranded-swap" {
		t.Fatalf("expected leftover .insync-alt.tmp.swap-1 preserved, got %q (ok=%v)", stranded, ok)
	}
	if _, exists := readLocalFile(t, mp.LocalRoot, ".insync-alt.tmp.swap-2"); exists {
		t.Fatal("expected .insync-alt.tmp.swap-2 cleaned up after swap completed")
	}
	if loc, ok := readLocalFile(t, mp.LocalRoot, "a.txt"); !ok || loc != "beta" {
		t.Fatalf("local a.txt = %q (ok=%v), want beta", loc, ok)
	}
	if loc, ok := readLocalFile(t, mp.LocalRoot, "b.txt"); !ok || loc != "alpha-edited" {
		t.Fatalf("local b.txt = %q (ok=%v), want alpha-edited", loc, ok)
	}
	if rem, ok := readRemoteBytes(t, drv, "a.txt"); !ok || string(rem) != "beta" {
		t.Fatalf("remote a.txt = %q (ok=%v), want beta", string(rem), ok)
	}
	if rem, ok := readRemoteBytes(t, drv, "b.txt"); !ok || string(rem) != "alpha-edited" {
		t.Fatalf("remote b.txt = %q (ok=%v), want alpha-edited", string(rem), ok)
	}
}

func TestEngine_KeepRemoteCaseCollision_CleanupFailurePreservesBase(t *testing.T) {
	h := newTestHarness(t)
	_, mp, drv := h.createAccountAndMapping("acc-cc-fail", "map-cc-fail", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
	wrapped := &hookRemoteStore{MockDrive: drv}
	h.setRemoteStore(mp.ID, wrapped)

	if _, err := drv.SimulateEdit("Case.txt", []byte("upper"), time.Now().UTC()); err != nil {
		t.Fatalf("SimulateEdit(Case.txt): %v", err)
	}
	if _, err := drv.SimulateEdit("case.txt", []byte("lower"), time.Now().UTC().Add(time.Second)); err != nil {
		t.Fatalf("SimulateEdit(case.txt): %v", err)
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
	if err != nil || len(conflicts) != 1 {
		t.Fatalf("expected 1 pending case collision conflict, got %+v (err=%v)", conflicts, err)
	}
	c := conflicts[0]
	if c.Kind != planner.ConflictPathCaseCollision {
		t.Fatalf("unexpected conflict kind %q, want %q", c.Kind, planner.ConflictPathCaseCollision)
	}

	baseBefore, errBefore := h.store.GetEntry(h.ctx, mp.ID, c.RelPath)

	wrapped.mu.Lock()
	wrapped.deleteHook = func(remoteRelPath string) error {
		if pathutil.NormKey(remoteRelPath) == c.NormKey && remoteRelPath != c.RelPath {
			return backend.ErrPermissionDenied
		}
		return nil
	}
	wrapped.mu.Unlock()

	err = coord.ResolveConflict(h.ctx, c.ID, "keep_remote")
	if !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("ResolveConflict(keep_remote) err = %v, want ErrPermissionDenied", err)
	}

	baseAfter, errAfter := h.store.GetEntry(h.ctx, mp.ID, c.RelPath)
	if errors.Is(errBefore, state.ErrNotFound) {
		if !errors.Is(errAfter, state.ErrNotFound) {
			t.Fatalf("expected Base[%q] untouched (ErrNotFound) after cleanup failure, got %+v (err=%v)", c.RelPath, baseAfter, errAfter)
		}
	} else if errAfter != nil || baseAfter != baseBefore {
		t.Fatalf("expected Base[%q] unchanged (%+v), got %+v (err=%v)", c.RelPath, baseBefore, baseAfter, errAfter)
	}
}

func TestEngine_ListConflictsFailureDoesNotReportIdle(t *testing.T) {
	t.Run("runSinglePass fails degraded when final ListConflicts errors", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-lc-pass", "map-lc-pass", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
		var listCalls atomic.Int32
		wrapped := &hookRemoteStore{
			MockDrive: drv,
			listHook: func(string) error {
				if listCalls.Add(1) == 1 {
					_ = h.store.ReaderDB().Close()
				}
				return nil
			},
		}
		h.setRemoteStore(mp.ID, wrapped)

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp.ID, engine.StateDegraded, 10*time.Second)
		if st := coord.MappingState(mp.ID); st == engine.StateIdle {
			t.Fatalf("mapping state must not be StateIdle on ListConflicts failure, got %q", st)
		}
	})

	t.Run("resolveConflict returns error and does not set StateIdle when ListConflicts errors", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-lc-res", "map-lc-res", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
		wrapped := &hookRemoteStore{MockDrive: drv}
		h.setRemoteStore(mp.ID, wrapped)

		writeLocalFile(t, mp.LocalRoot, "doc.txt", "local-v")
		if _, err := drv.SimulateEdit("doc.txt", []byte("remote-v"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit: %v", err)
		}

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateConflict, 10*time.Second)

		conflicts, err := h.store.ListConflicts(h.ctx, mp.ID, state.ConflictPending)
		if err != nil || len(conflicts) != 1 {
			t.Fatalf("expected 1 conflict, got %+v (err=%v)", conflicts, err)
		}

		var closeOnce sync.Once
		wrapped.mu.Lock()
		wrapped.statHook = func(string) error {
			closeOnce.Do(func() {
				_ = h.store.ReaderDB().Close()
			})
			return nil
		}
		wrapped.mu.Unlock()

		err = coord.ResolveConflict(h.ctx, conflicts[0].ID, "keep_local")
		if err == nil || !strings.Contains(err.Error(), "list pending conflicts") {
			t.Fatalf("ResolveConflict err = %v, want list pending conflicts error", err)
		}
		if st := coord.MappingState(mp.ID); st == engine.StateIdle {
			t.Fatalf("mapping state must not become StateIdle when ListConflicts fails, got %q", st)
		}
	})
}

type dirModTimeCall struct {
	relPath string
	modTime time.Time
}

type dirModTimeMockStore struct {
	*mockdrive.MockDrive
	mu    sync.Mutex
	calls []dirModTimeCall
}

func (s *dirModTimeMockStore) SetDirModTime(_ context.Context, remoteRelPath string, modTime time.Time) error {
	s.mu.Lock()
	s.calls = append(s.calls, dirModTimeCall{relPath: remoteRelPath, modTime: modTime})
	s.mu.Unlock()
	return nil
}

func assertModTimeEqualSec(t *testing.T, path string, want time.Time) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("os.Stat(%s): %v", path, err)
	}
	got := info.ModTime().UTC().Truncate(time.Second)
	wantTrunc := want.UTC().Truncate(time.Second)
	if !got.Equal(wantTrunc) {
		t.Fatalf("ModTime(%s) = %s, want %s", path, got.Format(time.RFC3339), wantTrunc.Format(time.RFC3339))
	}
}

func TestEngine_PreservesModTime_FilesAndNestedDirs(t *testing.T) {
	t.Run("downloaded files and nested directories preserve remote 2017 modtimes without re-sync", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-mtime-dl", "map-mtime-dl", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		tDirA := time.Date(2017, 1, 2, 3, 4, 5, 0, time.UTC)
		tDirB := time.Date(2017, 3, 4, 5, 6, 7, 0, time.UTC)
		tFile := time.Date(2017, 5, 6, 7, 8, 9, 0, time.UTC)
		tTopFile := time.Date(2018, 6, 7, 8, 9, 10, 0, time.UTC)

		if _, err := drv.SimulateEdit("a/init.txt", []byte("x"), tDirA); err != nil {
			t.Fatalf("SimulateEdit a/init.txt: %v", err)
		}
		if _, err := drv.SimulateEdit("a/b/init.txt", []byte("y"), tDirB); err != nil {
			t.Fatalf("SimulateEdit a/b/init.txt: %v", err)
		}
		if err := drv.SimulateDelete("a/init.txt"); err != nil {
			t.Fatalf("SimulateDelete a/init.txt: %v", err)
		}
		if err := drv.SimulateDelete("a/b/init.txt"); err != nil {
			t.Fatalf("SimulateDelete a/b/init.txt: %v", err)
		}
		if _, err := drv.SimulateEdit("a/b/file.txt", []byte("old-content"), tFile); err != nil {
			t.Fatalf("SimulateEdit a/b/file.txt: %v", err)
		}
		if _, err := drv.SimulateEdit("top.txt", []byte("top-content"), tTopFile); err != nil {
			t.Fatalf("SimulateEdit top.txt: %v", err)
		}

		var listCalls atomic.Int32
		wrapped := &hookRemoteStore{
			MockDrive: drv,
			listHook: func(string) error {
				listCalls.Add(1)
				return nil
			},
		}
		h.setRemoteStore(mp.ID, wrapped)

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		assertModTimeEqualSec(t, filepath.Join(mp.LocalRoot, "top.txt"), tTopFile)
		assertModTimeEqualSec(t, filepath.Join(mp.LocalRoot, "a", "b", "file.txt"), tFile)
		assertModTimeEqualSec(t, filepath.Join(mp.LocalRoot, "a", "b"), tDirB)
		assertModTimeEqualSec(t, filepath.Join(mp.LocalRoot, "a"), tDirA)

		entry, err := h.store.GetEntry(h.ctx, mp.ID, "a/b/file.txt")
		if err != nil {
			t.Fatalf("GetEntry(a/b/file.txt): %v", err)
		}
		diskInfo, err := os.Stat(filepath.Join(mp.LocalRoot, "a", "b", "file.txt"))
		if err != nil {
			t.Fatalf("Stat(a/b/file.txt): %v", err)
		}
		if entry.LocalMtimeNS != diskInfo.ModTime().UTC().UnixNano() {
			t.Fatalf("Base LocalMtimeNS = %d, want %d", entry.LocalMtimeNS, diskInfo.ModTime().UTC().UnixNano())
		}

		// Triggering a follow-up scan keeps the preserved timestamps and performs no mutations.
		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)
		assertModTimeEqualSec(t, filepath.Join(mp.LocalRoot, "a"), tDirA)
		assertModTimeEqualSec(t, filepath.Join(mp.LocalRoot, "a", "b"), tDirB)
		assertModTimeEqualSec(t, filepath.Join(mp.LocalRoot, "a", "b", "file.txt"), tFile)
		if listCalls.Load() != 2 {
			t.Fatalf("listCalls = %d, want 2 (initial + explicit TriggerScan)", listCalls.Load())
		}
	})

	t.Run("uploaded directories propagate local modtimes bottom-up via DirModTimeSetter", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-mtime-ul", "map-mtime-ul", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
		setterStore := &dirModTimeMockStore{MockDrive: drv}
		h.setRemoteStore(mp.ID, setterStore)

		tParent := time.Date(2018, 1, 2, 10, 0, 0, 0, time.UTC)
		tChild := time.Date(2018, 3, 4, 11, 0, 0, 0, time.UTC)
		tFile := time.Date(2018, 5, 6, 12, 0, 0, 0, time.UTC)

		writeLocalFile(t, mp.LocalRoot, "folder/sub/note.txt", "hello")
		if err := os.Chtimes(filepath.Join(mp.LocalRoot, "folder", "sub", "note.txt"), tFile, tFile); err != nil {
			t.Fatalf("Chtimes note.txt: %v", err)
		}
		if err := os.Chtimes(filepath.Join(mp.LocalRoot, "folder", "sub"), tChild, tChild); err != nil {
			t.Fatalf("Chtimes folder/sub: %v", err)
		}
		if err := os.Chtimes(filepath.Join(mp.LocalRoot, "folder"), tParent, tParent); err != nil {
			t.Fatalf("Chtimes folder: %v", err)
		}

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		setterStore.mu.Lock()
		calls := append([]dirModTimeCall(nil), setterStore.calls...)
		setterStore.mu.Unlock()

		if len(calls) != 2 {
			t.Fatalf("SetDirModTime calls = %+v, want 2 calls", calls)
		}
		if calls[0].relPath != "folder/sub" || calls[1].relPath != "folder" {
			t.Fatalf("SetDirModTime order = [%s, %s], want bottom-up [folder/sub, folder]", calls[0].relPath, calls[1].relPath)
		}
		if !calls[0].modTime.Equal(tChild) || !calls[1].modTime.Equal(tParent) {
			t.Fatalf("SetDirModTime timestamps = %+v, want (%v, %v)", calls, tChild, tParent)
		}
	})
}

func TestEngine_ChangeNotifyScopedToRemoteRoot_And_BulkDownloadNoRescan(t *testing.T) {
	t.Run("ChangeNotify ignores events outside mapping RemoteRoot", func(t *testing.T) {
		h := newTestHarness(t)
		acct, err := h.store.CreateAccount(h.ctx, state.Account{
			ID:            "acc-scope",
			Provider:      "mockdrive",
			DisplayName:   "Scoped",
			CredentialKey: "cred-scope",
		})
		if err != nil {
			t.Fatalf("CreateAccount: %v", err)
		}
		localRoot := filepath.Join(t.TempDir(), "local")
		if err := os.MkdirAll(localRoot, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		mp, err := h.store.CreateMapping(h.ctx, state.Mapping{
			ID:             "map-scope",
			AccountID:      acct.ID,
			LocalRoot:      localRoot,
			RemoteRoot:     "scripts",
			Mode:           state.ModeTwoWay,
			ConflictPolicy: state.PolicyQueue,
		})
		if err != nil {
			t.Fatalf("CreateMapping: %v", err)
		}

		drv := mockdrive.New(defaultCaps())
		if _, err := drv.SimulateEdit("scripts/initial.txt", []byte("v1"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit initial: %v", err)
		}
		var listCalls atomic.Int32
		wrapped := &hookRemoteStore{
			MockDrive: drv,
			listHook: func(string) error {
				listCalls.Add(1)
				return nil
			},
		}
		h.setRemoteStore(mp.ID, wrapped)

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)
		if got := listCalls.Load(); got != 1 {
			t.Fatalf("initial listCalls = %d, want 1", got)
		}

		// Changes outside "scripts" must not trigger a scan.
		if _, err := drv.SimulateEdit("other/ignore-me.txt", []byte("x"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit other: %v", err)
		}
		if _, err := drv.SimulateEdit("scripts2/ignore-me.txt", []byte("y"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit scripts2: %v", err)
		}
		time.Sleep(250 * time.Millisecond)
		if got := listCalls.Load(); got != 1 {
			t.Fatalf("listCalls after out-of-root changes = %d, want 1", got)
		}

		// A change under "scripts/" must trigger a scan and download.
		if _, err := drv.SimulateEdit("scripts/sub/real.txt", []byte("real"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit scripts/sub/real.txt: %v", err)
		}
		waitUntil(t, 5*time.Second, "scripts/sub/real.txt downloaded", func() bool {
			content, ok := readLocalFile(t, mp.LocalRoot, "sub/real.txt")
			return ok && content == "real"
		})
		if got := listCalls.Load(); got < 2 {
			t.Fatalf("expected listCalls >= 2 after in-root change, got %d", got)
		}
	})

	t.Run("bulk download above 128 items does not trigger redundant follow-up full scan", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-bulk", "map-bulk", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		const totalFiles = 150
		oldTime := time.Date(2017, 7, 8, 9, 10, 11, 0, time.UTC)
		for i := 0; i < totalFiles; i++ {
			rel := fmt.Sprintf("dir-%02d/file-%03d.txt", i%10, i)
			if _, err := drv.SimulateEdit(rel, []byte(fmt.Sprintf("payload-%d", i)), oldTime); err != nil {
				t.Fatalf("SimulateEdit(%s): %v", rel, err)
			}
		}

		var listCalls atomic.Int32
		wrapped := &hookRemoteStore{
			MockDrive: drv,
			listHook: func(string) error {
				listCalls.Add(1)
				return nil
			},
		}
		h.setRemoteStore(mp.ID, wrapped)

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp.ID, engine.StateIdle, 15*time.Second)

		// Wait well past DebounceWindow (40ms) so all fsnotify events flush through pumpEvents.
		time.Sleep(300 * time.Millisecond)
		if got := listCalls.Load(); got != 1 {
			t.Fatalf("listCalls after bulk download of %d files = %d, want 1 (no redundant rescan)", totalFiles, got)
		}
		assertModTimeEqualSec(t, filepath.Join(mp.LocalRoot, "dir-00", "file-000.txt"), oldTime)
	})
}

func TestEngine_GitignoreAndSyncignoreOptions(t *testing.T) {
	t.Run("respect_gitignore ignores matching files/dirs dynamically and respects mapping override", func(t *testing.T) {
		h := newTestHarness(t)
		acct, mp1, drv1 := h.createAccountAndMapping("acc-gi", "map-gi-inherit", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())
		localRoot2 := filepath.Join(t.TempDir(), "map-gi-disabled")
		if err := os.MkdirAll(localRoot2, 0o755); err != nil {
			t.Fatalf("MkdirAll(localRoot2): %v", err)
		}
		mp2, err := h.store.CreateMapping(h.ctx, state.Mapping{
			ID:             "map-gi-disabled",
			AccountID:      acct.ID,
			LocalRoot:      localRoot2,
			RemoteRoot:     "",
			Mode:           state.ModeTwoWay,
			ConflictPolicy: state.PolicyQueue,
		})
		if err != nil {
			t.Fatalf("CreateMapping(mp2): %v", err)
		}
		drv2 := mockdrive.New(defaultCaps())
		h.setRemoteStore(mp2.ID, drv2)

		if err := h.store.SetIgnoreOptions(h.ctx, state.IgnoreOptions{
			Scope:             state.ScopeGlobal,
			RespectGitignore:  state.IgnoreOptionEnabled,
			RespectSyncignore: state.IgnoreOptionDisabled,
		}); err != nil {
			t.Fatalf("SetIgnoreOptions(global): %v", err)
		}
		if err := h.store.SetIgnoreOptions(h.ctx, state.IgnoreOptions{
			Scope:             mp2.ID,
			RespectGitignore:  state.IgnoreOptionDisabled,
			RespectSyncignore: state.IgnoreOptionInherit,
		}); err != nil {
			t.Fatalf("SetIgnoreOptions(mp2): %v", err)
		}

		// Mapping 1 (inherits global enabled): root + nested .gitignore.
		writeLocalFile(t, mp1.LocalRoot, ".gitignore", "*.log\nbuild/\n")
		writeLocalFile(t, mp1.LocalRoot, "app.log", "ignored log")
		writeLocalFile(t, mp1.LocalRoot, "keep.txt", "keep")
		writeLocalFile(t, mp1.LocalRoot, "build/out.bin", "ignored bin")
		writeLocalFile(t, mp1.LocalRoot, "sub/.gitignore", "!keep.log\n*.tmp2\n")
		writeLocalFile(t, mp1.LocalRoot, "sub/keep.log", "re-included")
		writeLocalFile(t, mp1.LocalRoot, "sub/a.tmp2", "ignored in sub")

		// Mapping 2 (explicitly disabled): .gitignore rules are not applied.
		writeLocalFile(t, mp2.LocalRoot, ".gitignore", "*.log\n")
		writeLocalFile(t, mp2.LocalRoot, "app.log", "uploaded when disabled")

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp1.ID, engine.StateIdle, 10*time.Second)
		waitForState(t, coord, mp2.ID, engine.StateIdle, 10*time.Second)

		// mp1 synced .gitignore files, keep.txt, sub/keep.log; skipped app.log, build/*, sub/a.tmp2.
		for _, wantPresent := range []string{".gitignore", "keep.txt", "sub/.gitignore", "sub/keep.log"} {
			if _, ok := readRemoteBytes(t, drv1, wantPresent); !ok {
				t.Fatalf("expected %q uploaded on mp1", wantPresent)
			}
		}
		for _, wantAbsent := range []string{"app.log", "build/out.bin", "sub/a.tmp2"} {
			if _, ok := readRemoteBytes(t, drv1, wantAbsent); ok {
				t.Fatalf("expected ignored %q NOT uploaded on mp1", wantAbsent)
			}
		}
		// mp2 uploaded app.log because respect_gitignore=disabled.
		if _, ok := readRemoteBytes(t, drv2, "app.log"); !ok {
			t.Fatalf("expected app.log uploaded on mp2 when respect_gitignore=disabled")
		}

		// Edit root .gitignore on mp1 to remove build/ -> build/out.bin dynamically syncs.
		writeLocalFile(t, mp1.LocalRoot, ".gitignore", "*.log\n")
		waitUntil(t, 5*time.Second, "build/out.bin uploaded after .gitignore edit", func() bool {
			b, ok := readRemoteBytes(t, drv1, "build/out.bin")
			return ok && string(b) == "ignored bin"
		})
	})

	t.Run("respect_syncignore skips marked folder without deleting existing files and unlocks on removal", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-si", "map-si", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		if err := h.store.SetIgnoreOptions(h.ctx, state.IgnoreOptions{
			Scope:             mp.ID,
			RespectGitignore:  state.IgnoreOptionInherit,
			RespectSyncignore: state.IgnoreOptionEnabled,
		}); err != nil {
			t.Fatalf("SetIgnoreOptions: %v", err)
		}

		// Initially synced folder + pre-marked .syncignore folder.
		writeLocalFile(t, mp.LocalRoot, "shared/synced.txt", "v1")
		writeLocalFile(t, mp.LocalRoot, "private/.syncignore", "")
		writeLocalFile(t, mp.LocalRoot, "private/local_only.txt", "secret")

		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()

		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if _, ok := readRemoteBytes(t, drv, "shared/synced.txt"); !ok {
			t.Fatal("expected shared/synced.txt uploaded")
		}
		if _, ok := readRemoteBytes(t, drv, "private/local_only.txt"); ok {
			t.Fatal("expected private/local_only.txt NOT uploaded")
		}
		if _, ok := readRemoteBytes(t, drv, "private/.syncignore"); ok {
			t.Fatal("expected private/.syncignore NOT uploaded")
		}

		// Add .syncignore to already-synced "shared/" and add a remote file there:
		// neither local nor remote files should be deleted or downloaded.
		writeLocalFile(t, mp.LocalRoot, "shared/.syncignore", "")
		waitUntil(t, 5*time.Second, "shared/ synced pass settles after adding .syncignore", func() bool {
			return coord.MappingState(mp.ID) == engine.StateIdle
		})
		if _, err := drv.SimulateEdit("shared/remote_new.txt", []byte("remote"), time.Now().UTC()); err != nil {
			t.Fatalf("SimulateEdit(shared/remote_new.txt): %v", err)
		}
		time.Sleep(250 * time.Millisecond)
		if _, ok := readRemoteBytes(t, drv, "shared/synced.txt"); !ok {
			t.Fatal("expected existing remote shared/synced.txt preserved")
		}
		if content, ok := readLocalFile(t, mp.LocalRoot, "shared/synced.txt"); !ok || content != "v1" {
			t.Fatalf("expected existing local shared/synced.txt preserved, got (%q, %v)", content, ok)
		}
		if _, ok := readLocalFile(t, mp.LocalRoot, "shared/remote_new.txt"); ok {
			t.Fatal("expected shared/remote_new.txt NOT downloaded while shared/.syncignore exists")
		}

		// Removing private/.syncignore via disk delete dynamically unlocks and uploads private/local_only.txt.
		if err := os.Remove(filepath.Join(mp.LocalRoot, "private", ".syncignore")); err != nil {
			t.Fatalf("Remove(private/.syncignore): %v", err)
		}
		waitUntil(t, 5*time.Second, "private/local_only.txt uploaded after .syncignore removed", func() bool {
			b, ok := readRemoteBytes(t, drv, "private/local_only.txt")
			return ok && string(b) == "secret"
		})
	})

	t.Run("selective exclude protects local folder containing .syncignore or .gitignore-ignored file", func(t *testing.T) {
		h := newTestHarness(t)
		_, mp, drv := h.createAccountAndMapping("acc-sel-si", "map-sel-si", state.ModeTwoWay, state.PolicyQueue, false, defaultCaps())

		if err := h.store.SetIgnoreOptions(h.ctx, state.IgnoreOptions{
			Scope:             mp.ID,
			RespectGitignore:  state.IgnoreOptionEnabled,
			RespectSyncignore: state.IgnoreOptionEnabled,
		}); err != nil {
			t.Fatalf("SetIgnoreOptions: %v", err)
		}

		writeLocalFile(t, mp.LocalRoot, "work/clean.txt", "clean")
		coord := h.newCoordinator()
		if err := coord.Start(h.ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = coord.Stop(context.Background()) }()
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if _, ok := readRemoteBytes(t, drv, "work/clean.txt"); !ok {
			t.Fatal("expected work/clean.txt initially uploaded")
		}

		// Add .syncignore inside work/sub and exclude work via selective sync.
		writeLocalFile(t, mp.LocalRoot, "work/sub/.syncignore", "")
		if err := h.store.SetSelectiveRules(h.ctx, mp.ID, []state.SelectiveRule{
			{RelPath: "work", Rule: state.SelectiveExclude},
		}); err != nil {
			t.Fatalf("SetSelectiveRules: %v", err)
		}
		if err := coord.TriggerScan(h.ctx, mp.ID); err != nil {
			t.Fatalf("TriggerScan: %v", err)
		}
		waitForState(t, coord, mp.ID, engine.StateIdle, 10*time.Second)

		if _, ok := readLocalFile(t, mp.LocalRoot, "work/sub/.syncignore"); !ok {
			t.Fatal("expected work/sub/.syncignore preserved locally")
		}
		if _, ok := readLocalFile(t, mp.LocalRoot, "work/clean.txt"); !ok {
			t.Fatal("expected work/clean.txt preserved locally due to protected .syncignore subtree")
		}
	})
}
