package state_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"insync-alt/internal/state"
)

func openTestStore(t *testing.T) *state.Store {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "state.db")
	res, err := state.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("state.Open(%q): %v", dbPath, err)
	}
	t.Cleanup(func() {
		if err := res.Store.Close(); err != nil {
			t.Errorf("store.Close(): %v", err)
		}
	})
	return res.Store
}

func seedAccountAndMapping(t *testing.T, s *state.Store, localRoot string) (state.Account, state.Mapping) {
	t.Helper()
	ctx := context.Background()
	acc, err := s.CreateAccount(ctx, state.Account{
		ID:            "acc-1",
		Provider:      "gdrive",
		DisplayName:   "Test Account",
		CredentialKey: "cred-1",
		Status:        "active",
	})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}
	m, err := s.CreateMapping(ctx, state.Mapping{
		ID:         "map-1",
		AccountID:  acc.ID,
		LocalRoot:  localRoot,
		RemoteRoot: "/Sync",
	})
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}
	return acc, m
}

func TestOpen_PragmasAndPools(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "state.db")

	res, err := state.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("state.Open: %v", err)
	}
	defer res.Store.Close()

	if res.RecoveredFromCorruption {
		t.Fatalf("expected RecoveredFromCorruption=false on fresh DB")
	}

	writer := res.Store.WriterDB()
	reader := res.Store.ReaderDB()

	if got := writer.Stats().MaxOpenConnections; got != 1 {
		t.Fatalf("writer MaxOpenConnections = %d, want 1", got)
	}
	if got := reader.Stats().MaxOpenConnections; got != 4 {
		t.Fatalf("reader MaxOpenConnections = %d, want 4", got)
	}

	expectedPragmas := map[string]string{
		"journal_mode": "wal",
		"synchronous":  "1",
		"busy_timeout": "5000",
		"foreign_keys": "1",
		"temp_store":   "2",
		"cache_size":   "-32000",
	}

	pools := []struct {
		name string
		db   *sql.DB
	}{
		{name: "writer", db: writer},
		{name: "reader", db: reader},
	}

	for _, pool := range pools {
		for pragma, want := range expectedPragmas {
			var got string
			if err := pool.db.QueryRowContext(ctx, "PRAGMA "+pragma).Scan(&got); err != nil {
				t.Fatalf("%s PRAGMA %s failed: %v", pool.name, pragma, err)
			}
			if got != want {
				t.Errorf("%s PRAGMA %s = %q, want %q", pool.name, pragma, got, want)
			}
		}
	}

	if _, err := reader.ExecContext(ctx, `INSERT INTO settings(key, value) VALUES ('k', 'v')`); err == nil {
		t.Fatalf("expected reader pool to reject writes via query_only=ON")
	}
}

func TestOpen_CorruptDBRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.db")

	garbage := []byte("corrupted-not-a-sqlite-header-1234567890")
	if err := os.WriteFile(dbPath, garbage, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	res, err := state.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("state.Open on corrupt DB: %v", err)
	}
	if !res.RecoveredFromCorruption {
		t.Fatalf("expected RecoveredFromCorruption=true, got false")
	}

	matches, err := filepath.Glob(dbPath + ".corrupt.*")
	if err != nil {
		t.Fatalf("Glob: %v", err)
	}
	if len(matches) != 1 {
		t.Fatalf("expected 1 backup file matching %s.corrupt.*, got %v", dbPath, matches)
	}
	backedUp, err := os.ReadFile(matches[0])
	if err != nil {
		t.Fatalf("ReadFile(%q): %v", matches[0], err)
	}
	if string(backedUp) != string(garbage) {
		t.Fatalf("backup contents mismatch: got %q, want %q", backedUp, garbage)
	}

	// Verify rebuilt DB works cleanly.
	if err := res.Store.SetSetting(ctx, "default_conflict_policy", state.PolicyQueue); err != nil {
		t.Fatalf("SetSetting after recovery: %v", err)
	}
	val, ok, err := res.Store.GetSetting(ctx, "default_conflict_policy")
	if err != nil || !ok || val != state.PolicyQueue {
		t.Fatalf("GetSetting = (%q, %v, %v), want (%q, true, nil)", val, ok, err, state.PolicyQueue)
	}
	if err := res.Store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopening the recovered DB should NOT report corruption again.
	res2, err := state.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("re-open recovered DB: %v", err)
	}
	defer res2.Store.Close()
	if res2.RecoveredFromCorruption {
		t.Fatalf("expected RecoveredFromCorruption=false on clean reopened DB")
	}
}

func TestOpen_CorruptBTreePageRecovery(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "state.db")

	res, err := state.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("initial Open: %v", err)
	}
	acc, m := seedAccountAndMapping(t, res.Store, `D:\Sync\BTree`)
	_ = acc
	for i := 0; i < 200; i++ {
		if err := res.Store.UpsertEntry(ctx, state.Entry{
			MappingID: m.ID,
			RelPath:   fmt.Sprintf("dir/file-%04d.txt", i),
			Kind:      "file",
			Size:      int64(i),
			SyncState: "synced",
		}); err != nil {
			t.Fatalf("UpsertEntry: %v", err)
		}
	}
	if err := res.Store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	data, err := os.ReadFile(dbPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if len(data) < 8192 {
		t.Fatalf("expected DB file >= 8192 bytes, got %d", len(data))
	}
	// Preserve SQLite header on page 1, corrupt B-tree content on later pages.
	for i := 4096; i < len(data); i++ {
		data[i] ^= 0xFF
	}
	if err := os.WriteFile(dbPath, data, 0o600); err != nil {
		t.Fatalf("WriteFile corrupt B-tree: %v", err)
	}

	res2, err := state.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("Open corrupt B-tree DB: %v", err)
	}
	defer res2.Store.Close()
	if !res2.RecoveredFromCorruption {
		t.Fatalf("expected RecoveredFromCorruption=true for corrupt B-tree pages")
	}

	matches, err := filepath.Glob(dbPath + ".corrupt.*")
	if err != nil || len(matches) == 0 {
		t.Fatalf("expected .corrupt.* backup file, got %v (err=%v)", matches, err)
	}
}

func TestMapping_OverlapAndReservedDriveFields(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)

	acc, err := s.CreateAccount(ctx, state.Account{
		ID:            "acc-drive",
		Provider:      "gdrive",
		DisplayName:   "Work Drive",
		CredentialKey: "cred-drive",
	})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}

	created, err := s.CreateMapping(ctx, state.Mapping{
		ID:              "map-work",
		AccountID:       acc.ID,
		RemoteDriveID:   "drive-123",
		RemoteDriveType: "shared_drive",
		LocalRoot:       `D:\Sync\Work`,
		RemoteRoot:      "/Work",
	})
	if err != nil {
		t.Fatalf("CreateMapping: %v", err)
	}
	if created.RemoteDriveID != "drive-123" {
		t.Fatalf("RemoteDriveID = %q, want %q", created.RemoteDriveID, "drive-123")
	}
	if created.RemoteDriveType != "shared_drive" {
		t.Fatalf("RemoteDriveType = %q, want %q", created.RemoteDriveType, "shared_drive")
	}
	if created.BackupDeleteRemote {
		t.Fatalf("BackupDeleteRemote = true, want false default")
	}
	if created.Mode != state.ModeTwoWay {
		t.Fatalf("Mode = %q, want %q", created.Mode, state.ModeTwoWay)
	}
	if created.ConflictPolicy != state.PolicyInherit {
		t.Fatalf("ConflictPolicy = %q, want %q", created.ConflictPolicy, state.PolicyInherit)
	}

	got, err := s.GetMapping(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetMapping: %v", err)
	}
	if got.RemoteDriveID != "drive-123" || got.BackupDeleteRemote {
		t.Fatalf("GetMapping round-trip mismatch: %+v", got)
	}

	// Exact/parent/child overlap must fail.
	overlapCandidates := []string{
		`D:\Sync\Work`,
		`D:\Sync\Work\sub`,
		`D:\Sync`,
	}
	if runtime.GOOS == "windows" {
		overlapCandidates = append(overlapCandidates, `d:\sync\work\sub`, `d:\sync`)
	}
	for _, p := range overlapCandidates {
		_, err := s.CreateMapping(ctx, state.Mapping{
			AccountID: acc.ID,
			LocalRoot: p,
		})
		if !errors.Is(err, state.ErrPathOverlap) {
			t.Errorf("CreateMapping(%q) err = %v, want ErrPathOverlap", p, err)
		}
	}

	// Sibling prefix must succeed.
	sibling, err := s.CreateMapping(ctx, state.Mapping{
		ID:        "map-work2",
		AccountID: acc.ID,
		LocalRoot: `D:\Sync\Work2`,
		Mode:      state.ModeBackup,
	})
	if err != nil {
		t.Fatalf("CreateMapping sibling: %v", err)
	}

	// UpdateMapping must allow modifying same mapping without self-overlap,
	// and forbid moving LocalRoot into another mapping's path.
	sibling.ConflictPolicy = state.PolicyAutoRename
	if _, err := s.UpdateMapping(ctx, sibling); err != nil {
		t.Fatalf("UpdateMapping own fields: %v", err)
	}
	sibling.LocalRoot = `D:\Sync\Work\nested`
	if _, err := s.UpdateMapping(ctx, sibling); !errors.Is(err, state.ErrPathOverlap) {
		t.Fatalf("UpdateMapping overlap err = %v, want ErrPathOverlap", err)
	}
}

func TestBatchWriter_10kRowsWithConcurrentReaders(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	_, m := seedAccountAndMapping(t, s, `D:\Sync\Batch`)

	bw := state.NewBatchWriter(s, 1000, 100*time.Millisecond)
	defer bw.Close()

	const totalRows = 10000
	var readerErrs sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil || errors.Is(err, state.ErrNotFound) {
			return
		}
		readerErrs.Lock()
		if firstErr == nil {
			firstErr = err
		}
		readerErrs.Unlock()
	}

	stopReaders := make(chan struct{})
	var wg sync.WaitGroup
	var readsDone atomic.Int64
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			i := 0
			for {
				select {
				case <-stopReaders:
					return
				default:
					if _, err := s.ListEntries(ctx, m.ID); err != nil {
						recordErr(err)
						return
					}
					rel := fmt.Sprintf("folder-%d/file-%05d.bin", (i%10), i%totalRows)
					if _, err := s.GetEntry(ctx, m.ID, rel); err != nil {
						recordErr(err)
						if !errors.Is(err, state.ErrNotFound) {
							return
						}
					}
					readsDone.Add(1)
					i++
				}
			}
		}(r)
	}

	for i := 0; i < totalRows; i++ {
		rel := fmt.Sprintf("folder-%d/file-%05d.bin", i%10, i)
		if err := bw.EnqueueUpsert(ctx, state.Entry{
			MappingID:    m.ID,
			RelPath:      rel,
			Kind:         "file",
			LocalFileID:  fmt.Sprintf("fid-%d", i),
			RemoteID:     fmt.Sprintf("rid-%d", i),
			Size:         int64(i * 10),
			LocalMtimeNS: int64(1700000000000000000 + i),
			ContentHash:  fmt.Sprintf("hash-%d", i),
			SyncState:    "synced",
		}); err != nil {
			t.Fatalf("EnqueueUpsert(%d): %v", i, err)
		}
	}

	if err := bw.Flush(ctx); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	close(stopReaders)
	wg.Wait()

	if firstErr != nil {
		t.Fatalf("concurrent reader error (e.g. SQLITE_BUSY): %v", firstErr)
	}
	if readsDone.Load() == 0 {
		t.Fatalf("expected concurrent readers to execute reads")
	}

	entries, err := s.ListEntries(ctx, m.ID)
	if err != nil {
		t.Fatalf("ListEntries: %v", err)
	}
	if len(entries) != totalRows {
		t.Fatalf("stored entries = %d, want %d", len(entries), totalRows)
	}

	// Test EnqueueDelete + timer-triggered flush (without calling Flush).
	bwTimed := state.NewBatchWriter(s, 1000, 30*time.Millisecond)
	defer bwTimed.Close()

	if err := bwTimed.EnqueueDelete(ctx, m.ID, "folder-0/file-00000.bin"); err != nil {
		t.Fatalf("EnqueueDelete: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		_, err := s.GetEntry(ctx, m.ID, "folder-0/file-00000.bin")
		if errors.Is(err, state.ErrNotFound) {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, err := s.GetEntry(ctx, m.ID, "folder-0/file-00000.bin"); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("expected timer flush to delete entry, got err=%v", err)
	}
}

func TestActivity_PruneRetention(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	now := time.Now().UTC()

	// 3 expired entries (> 30 days)
	oldOffsets := []time.Duration{
		60 * 24 * time.Hour,
		45 * 24 * time.Hour,
		31 * 24 * time.Hour,
	}
	for i, d := range oldOffsets {
		if _, err := s.AppendActivity(ctx, state.ActivityEvent{
			MappingID: "map-1",
			RelPath:   fmt.Sprintf("old-%d.txt", i),
			Kind:      "upload",
			Message:   fmt.Sprintf("old-%d", i),
			CreatedAt: now.Add(-d),
		}); err != nil {
			t.Fatalf("AppendActivity old %d: %v", i, err)
		}
	}

	// 12 recent entries (12h ago .. 1h ago)
	for i := 0; i < 12; i++ {
		age := time.Duration(12-i) * time.Hour
		if _, err := s.AppendActivity(ctx, state.ActivityEvent{
			MappingID: "map-1",
			RelPath:   fmt.Sprintf("recent-%02d.txt", i),
			Kind:      "upload",
			Message:   fmt.Sprintf("recent-%02d", i),
			CreatedAt: now.Add(-age),
		}); err != nil {
			t.Fatalf("AppendActivity recent %d: %v", i, err)
		}
	}

	if err := s.PruneActivities(ctx, 10, 30*24*time.Hour); err != nil {
		t.Fatalf("PruneActivities: %v", err)
	}

	got, err := s.ListActivities(ctx, "", 0)
	if err != nil {
		t.Fatalf("ListActivities: %v", err)
	}
	if len(got) != 10 {
		t.Fatalf("remaining activities = %d, want 10", len(got))
	}
	// Newest first: recent-11 .. recent-02 should remain.
	if got[0].Message != "recent-11" || got[9].Message != "recent-02" {
		t.Fatalf("unexpected retained activity bounds: first=%q last=%q", got[0].Message, got[9].Message)
	}
}

func TestStore_CRUDCoverage(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	_, m := seedAccountAndMapping(t, s, `D:\Sync\CRUD`)

	// Selective rules
	err := s.SetSelectiveRules(ctx, m.ID, []state.SelectiveRule{
		{RelPath: `Private\Secret`, Rule: "exclude", AutoSyncNewChildren: false},
		{RelPath: "Docs", Rule: "include", AutoSyncNewChildren: true},
	})
	if err != nil {
		t.Fatalf("SetSelectiveRules: %v", err)
	}
	sel, err := s.ListSelectiveRules(ctx, m.ID)
	if err != nil || len(sel) != 2 {
		t.Fatalf("ListSelectiveRules = (%+v, %v), want 2", sel, err)
	}
	if sel[0].RelPath != "Docs" || sel[1].RelPath != "Private/Secret" {
		t.Fatalf("unexpected selective rules normalization/order: %+v", sel)
	}

	// Ignore rules
	err = s.SetIgnoreRules(ctx, "global", []state.IgnoreRule{
		{Pattern: "*.log"},
		{Pattern: "build/"},
	})
	if err != nil {
		t.Fatalf("SetIgnoreRules: %v", err)
	}
	ignores, err := s.ListIgnoreRules(ctx, "global")
	if err != nil || len(ignores) != 2 || ignores[0].Pattern != "*.log" || ignores[1].Pattern != "build/" {
		t.Fatalf("ListIgnoreRules = (%+v, %v)", ignores, err)
	}

	// Entry normalization (NFD + backslash -> NFC + '/')
	if err := s.UpsertEntry(ctx, state.Entry{
		MappingID:   m.ID,
		RelPath:     "Cafe\u0301\\Menu.txt",
		Kind:        "file",
		ContentHash: "abc",
		SyncState:   "synced",
	}); err != nil {
		t.Fatalf("UpsertEntry NFD: %v", err)
	}
	ent, err := s.GetEntry(ctx, m.ID, "Café/Menu.txt")
	if err != nil {
		t.Fatalf("GetEntry NFC: %v", err)
	}
	if ent.RelPath != "Café/Menu.txt" || ent.NormKey != "café/menu.txt" {
		t.Fatalf("normalized entry = %+v", ent)
	}
	if err := s.DeleteEntry(ctx, m.ID, "Cafe\u0301\\Menu.txt"); err != nil {
		t.Fatalf("DeleteEntry: %v", err)
	}
	if err := s.DeleteEntry(ctx, m.ID, "missing.txt"); err != nil {
		t.Fatalf("DeleteEntry idempotent: %v", err)
	}

	// Conflicts
	c, err := s.CreateConflict(ctx, state.Conflict{
		ID:             "conf-1",
		MappingID:      m.ID,
		RelPath:        "notes\\todo.md",
		Kind:           "local_edit_remote_edit",
		LocalMetaJSON:  `{"size":10}`,
		RemoteMetaJSON: `{"size":20}`,
	})
	if err != nil {
		t.Fatalf("CreateConflict: %v", err)
	}
	if c.Status != state.ConflictPending || c.RelPath != "notes/todo.md" {
		t.Fatalf("created conflict = %+v", c)
	}
	pending, err := s.ListConflicts(ctx, m.ID, state.ConflictPending)
	if err != nil || len(pending) != 1 {
		t.Fatalf("ListConflicts pending = (%+v, %v)", pending, err)
	}
	if err := s.ResolveConflictRecord(ctx, c.ID, "keep_both"); err != nil {
		t.Fatalf("ResolveConflictRecord: %v", err)
	}
	resolved, err := s.GetConflict(ctx, c.ID)
	if err != nil {
		t.Fatalf("GetConflict: %v", err)
	}
	if resolved.Status != state.ConflictResolved || resolved.Resolution != "keep_both" || resolved.ResolvedAt.IsZero() {
		t.Fatalf("resolved conflict = %+v", resolved)
	}

	// Mapping sync state
	now := time.Now().UTC().Truncate(time.Millisecond)
	if err := s.UpsertMappingSyncState(ctx, state.MappingSyncState{
		MappingID:           m.ID,
		LastMode:            "full_reconcile",
		LastSuccessAt:       now,
		ConsecutiveFailures: 2,
		LastError:           "rate limit",
	}); err != nil {
		t.Fatalf("UpsertMappingSyncState: %v", err)
	}
	mss, err := s.GetMappingSyncState(ctx, m.ID)
	if err != nil {
		t.Fatalf("GetMappingSyncState: %v", err)
	}
	if mss.LastMode != "full_reconcile" || mss.ConsecutiveFailures != 2 || !mss.LastSuccessAt.Equal(now) {
		t.Fatalf("GetMappingSyncState = %+v", mss)
	}

	// DeleteAccount cascades to mapping.
	if err := s.DeleteAccount(ctx, "acc-1"); err != nil {
		t.Fatalf("DeleteAccount: %v", err)
	}
	accs, err := s.ListAccounts(ctx)
	if err != nil || len(accs) != 0 {
		t.Fatalf("ListAccounts after delete = (%+v, %v)", accs, err)
	}
	if _, err := s.GetMapping(ctx, m.ID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("expected mapping cascade delete, got err=%v", err)
	}
}

func TestOpen_RejectsInMemoryDSNs(t *testing.T) {
	ctx := context.Background()
	cases := []string{
		":memory:",
		" :MEMORY: ",
		"file::memory:",
		"file::memory:?cache=shared",
		"file:memtest?mode=memory&cache=shared",
	}
	for _, dsn := range cases {
		res, err := state.Open(ctx, dsn)
		if !errors.Is(err, state.ErrInvalidArgument) {
			if res != nil && res.Store != nil {
				_ = res.Store.Close()
			}
			t.Fatalf("Open(%q) err = %v, want ErrInvalidArgument", dsn, err)
		}
	}
}

func TestBatchWriter_ConsecutiveFailuresClearStickyErr(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	_, m := seedAccountAndMapping(t, s, `D:\Sync\StickyErr`)

	bw := state.NewBatchWriter(s, 2, time.Hour)
	defer bw.Close()

	// Batch 1 (2 items == maxBatch) triggers an auto-flush that fails FK check and sets stickyErr.
	if err := bw.EnqueueUpsert(ctx, state.Entry{
		MappingID: "missing-mapping-1",
		RelPath:   "bad1-a.txt",
		Kind:      state.EntryKindFile,
	}); err != nil {
		t.Fatalf("EnqueueUpsert bad1-a: %v", err)
	}
	if err := bw.EnqueueUpsert(ctx, state.Entry{
		MappingID: "missing-mapping-1",
		RelPath:   "bad1-b.txt",
		Kind:      state.EntryKindFile,
	}); err != nil {
		t.Fatalf("EnqueueUpsert bad1-b: %v", err)
	}

	// Batch 2 also fails FK check when flushed; Flush must return BOTH failures and clear stickyErr.
	if err := bw.EnqueueUpsert(ctx, state.Entry{
		MappingID: "missing-mapping-2",
		RelPath:   "bad2.txt",
		Kind:      state.EntryKindFile,
	}); err != nil {
		t.Fatalf("EnqueueUpsert bad2: %v", err)
	}

	err := bw.Flush(ctx)
	if err == nil {
		t.Fatalf("expected Flush after consecutive failures to return error")
	}
	if !strings.Contains(err.Error(), "bad1-a.txt") || !strings.Contains(err.Error(), "bad2.txt") {
		t.Fatalf("expected joined error containing both bad1-a.txt and bad2.txt, got: %v", err)
	}

	// Subsequent valid batch must succeed without leaking the earlier stickyErr.
	if err := bw.EnqueueUpsert(ctx, state.Entry{
		MappingID: m.ID,
		RelPath:   "good.txt",
		Kind:      state.EntryKindFile,
		SyncState: "synced",
	}); err != nil {
		t.Fatalf("EnqueueUpsert good: %v", err)
	}
	if err := bw.Flush(ctx); err != nil {
		t.Fatalf("expected subsequent valid Flush to succeed without stale stickyErr, got: %v", err)
	}
	if err := bw.Close(); err != nil {
		t.Fatalf("expected Close to return nil after stickyErr cleared, got: %v", err)
	}
	if _, err := s.GetEntry(ctx, m.ID, "good.txt"); err != nil {
		t.Fatalf("GetEntry good.txt: %v", err)
	}
}

func TestIgnoreRules_PreservesExplicitSortOrderZero(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)

	err := s.SetIgnoreRules(ctx, state.ScopeGlobal, []state.IgnoreRule{
		{Pattern: "ten.tmp", SortOrder: 10},
		{Pattern: "one.tmp", SortOrder: 1},
		{Pattern: "zero.tmp", SortOrder: 0},
	})
	if err != nil {
		t.Fatalf("SetIgnoreRules: %v", err)
	}

	got, err := s.ListIgnoreRules(ctx, state.ScopeGlobal)
	if err != nil {
		t.Fatalf("ListIgnoreRules: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("len(ListIgnoreRules) = %d, want 3", len(got))
	}

	wantPatterns := []string{"zero.tmp", "one.tmp", "ten.tmp"}
	wantOrders := []int{0, 1, 10}
	for i := range wantPatterns {
		if got[i].Pattern != wantPatterns[i] || got[i].SortOrder != wantOrders[i] {
			t.Fatalf("rule[%d] = (%q, %d), want (%q, %d); full=%+v",
				i, got[i].Pattern, got[i].SortOrder, wantPatterns[i], wantOrders[i], got)
		}
	}
}

func TestBatchWriter_FlushConcurrentWithCloseNeverHidesResult(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)

	for i := 0; i < 200; i++ {
		bw := state.NewBatchWriter(s, 1000, time.Hour)
		if err := bw.EnqueueUpsert(ctx, state.Entry{
			MappingID: "missing-mapping-race",
			RelPath:   "bad.txt",
			Kind:      state.EntryKindFile,
		}); err != nil {
			t.Fatalf("iter %d EnqueueUpsert: %v", i, err)
		}

		flushDone := make(chan error, 1)
		closeDone := make(chan error, 1)
		start := make(chan struct{})
		go func() {
			<-start
			flushDone <- bw.Flush(ctx)
		}()
		go func() {
			<-start
			closeDone <- bw.Close()
		}()
		close(start)

		flushErr := <-flushDone
		closeErr := <-closeDone

		if closeErr == nil {
			if flushErr == nil || errors.Is(flushErr, state.ErrBatchWriterClosed) {
				t.Fatalf("iter %d: Flush result hidden behind close (flushErr=%v, closeErr=%v)", i, flushErr, closeErr)
			}
			if !strings.Contains(flushErr.Error(), "bad.txt") {
				t.Fatalf("iter %d: unexpected flushErr=%v, want bad.txt FK error", i, flushErr)
			}
		}
	}
}

func TestStore_GetAndUpdateAccount(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)

	if _, err := s.GetAccount(ctx, "missing-acc"); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("GetAccount missing err = %v, want ErrNotFound", err)
	}

	created, err := s.CreateAccount(ctx, state.Account{
		ID:            "acc-update",
		Provider:      "gdrive",
		DisplayName:   "Initial Name",
		CredentialKey: "cred-v1",
		Status:        "active",
	})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}

	got, err := s.GetAccount(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetAccount: %v", err)
	}
	if got.ID != created.ID || got.Provider != "gdrive" || got.DisplayName != "Initial Name" ||
		got.CredentialKey != "cred-v1" || got.Status != "active" ||
		!got.CreatedAt.Equal(created.CreatedAt) || !got.UpdatedAt.Equal(created.UpdatedAt) {
		t.Fatalf("GetAccount mismatch: got=%+v want=%+v", got, created)
	}

	// Ensure UpdatedAt strictly advances across clock resolution.
	time.Sleep(5 * time.Millisecond)

	updated, err := s.UpdateAccount(ctx, state.Account{
		ID:            created.ID,
		Provider:      "onedrive", // must be preserved as original "gdrive"
		DisplayName:   "Renamed Account",
		CredentialKey: "cred-v2",
		Status:        "needs_reauth",
		CreatedAt:     time.Unix(0, 12345).UTC(), // must be preserved as created.CreatedAt
	})
	if err != nil {
		t.Fatalf("UpdateAccount: %v", err)
	}
	if updated.Provider != "gdrive" {
		t.Fatalf("UpdateAccount changed Provider to %q, want %q", updated.Provider, "gdrive")
	}
	if !updated.CreatedAt.Equal(created.CreatedAt) {
		t.Fatalf("UpdateAccount changed CreatedAt to %v, want %v", updated.CreatedAt, created.CreatedAt)
	}
	if !updated.UpdatedAt.After(created.UpdatedAt) {
		t.Fatalf("UpdateAccount UpdatedAt = %v, want after %v", updated.UpdatedAt, created.UpdatedAt)
	}
	if updated.DisplayName != "Renamed Account" || updated.CredentialKey != "cred-v2" || updated.Status != "needs_reauth" {
		t.Fatalf("UpdateAccount fields mismatch: %+v", updated)
	}

	reloaded, err := s.GetAccount(ctx, created.ID)
	if err != nil {
		t.Fatalf("GetAccount after update: %v", err)
	}
	if reloaded.Provider != "gdrive" || reloaded.DisplayName != "Renamed Account" ||
		reloaded.CredentialKey != "cred-v2" || reloaded.Status != "needs_reauth" ||
		!reloaded.CreatedAt.Equal(created.CreatedAt) || !reloaded.UpdatedAt.Equal(updated.UpdatedAt) {
		t.Fatalf("reloaded account mismatch: got=%+v want=%+v", reloaded, updated)
	}

	if _, err := s.UpdateAccount(ctx, state.Account{
		ID:            "missing-acc",
		CredentialKey: "cred-x",
		Status:        "active",
	}); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("UpdateAccount missing err = %v, want ErrNotFound", err)
	}

	if _, err := s.UpdateAccount(ctx, state.Account{
		ID:            "",
		CredentialKey: "cred-x",
	}); !errors.Is(err, state.ErrInvalidArgument) {
		t.Fatalf("UpdateAccount empty ID err = %v, want ErrInvalidArgument", err)
	}

	if _, err := s.UpdateAccount(ctx, state.Account{
		ID:            created.ID,
		CredentialKey: "   ",
	}); !errors.Is(err, state.ErrInvalidArgument) {
		t.Fatalf("UpdateAccount empty CredentialKey err = %v, want ErrInvalidArgument", err)
	}
}

func TestStore_TargetedMappingUpdatesResetAndActivityID(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	acc, m1 := seedAccountAndMapping(t, s, `D:\Sync\M1`)
	m2, err := s.CreateMapping(ctx, state.Mapping{
		ID:             "map-2",
		AccountID:      acc.ID,
		LocalRoot:      `D:\Sync\M2`,
		RemoteRoot:     "/M2",
		ConflictPolicy: state.PolicyQueue,
	})
	if err != nil {
		t.Fatalf("CreateMapping m2: %v", err)
	}

	// UpdateMappingStatus updates only status without touching ConflictPolicy or Paused.
	m1.ConflictPolicy = state.PolicyAutoRename
	m1.Paused = true
	if _, err := s.UpdateMapping(ctx, m1); err != nil {
		t.Fatalf("UpdateMapping m1: %v", err)
	}
	if err := s.UpdateMappingStatus(ctx, m1.ID, "syncing"); err != nil {
		t.Fatalf("UpdateMappingStatus: %v", err)
	}
	gotM1, err := s.GetMapping(ctx, m1.ID)
	if err != nil {
		t.Fatalf("GetMapping m1: %v", err)
	}
	if gotM1.Status != "syncing" || gotM1.ConflictPolicy != state.PolicyAutoRename || !gotM1.Paused {
		t.Fatalf("UpdateMappingStatus clobbered fields: %+v", gotM1)
	}
	if err := s.UpdateMappingStatus(ctx, "missing", "idle"); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("UpdateMappingStatus missing err = %v, want ErrNotFound", err)
	}

	// SetMappingPaused updates paused + status without touching ConflictPolicy.
	if err := s.SetMappingPaused(ctx, m1.ID, false, "idle"); err != nil {
		t.Fatalf("SetMappingPaused: %v", err)
	}
	gotM1, err = s.GetMapping(ctx, m1.ID)
	if err != nil {
		t.Fatalf("GetMapping m1 after unpause: %v", err)
	}
	if gotM1.Paused || gotM1.Status != "idle" || gotM1.ConflictPolicy != state.PolicyAutoRename {
		t.Fatalf("SetMappingPaused mismatch: %+v", gotM1)
	}

	// Seed entries, conflicts, sync_state, selective_rules, ignore_rules on m1 and m2.
	for _, mid := range []string{m1.ID, m2.ID} {
		if err := s.UpsertEntry(ctx, state.Entry{MappingID: mid, RelPath: "a.txt", Kind: state.EntryKindFile}); err != nil {
			t.Fatalf("UpsertEntry(%s): %v", mid, err)
		}
		if _, err := s.CreateConflict(ctx, state.Conflict{MappingID: mid, RelPath: "a.txt", Kind: "local_edit_remote_edit"}); err != nil {
			t.Fatalf("CreateConflict(%s): %v", mid, err)
		}
		if err := s.UpsertMappingSyncState(ctx, state.MappingSyncState{MappingID: mid, LastMode: "full_reconcile"}); err != nil {
			t.Fatalf("UpsertMappingSyncState(%s): %v", mid, err)
		}
	}
	if err := s.SetSelectiveRules(ctx, m1.ID, []state.SelectiveRule{{RelPath: "Keep", Rule: state.SelectiveInclude}}); err != nil {
		t.Fatalf("SetSelectiveRules: %v", err)
	}
	if err := s.SetIgnoreRules(ctx, m1.ID, []state.IgnoreRule{{Pattern: "*.tmp"}}); err != nil {
		t.Fatalf("SetIgnoreRules: %v", err)
	}

	if err := s.ResetMappingState(ctx, m1.ID); err != nil {
		t.Fatalf("ResetMappingState(m1): %v", err)
	}

	if entries, err := s.ListEntries(ctx, m1.ID); err != nil || len(entries) != 0 {
		t.Fatalf("m1 entries after reset = (%d, %v), want (0, nil)", len(entries), err)
	}
	if conflicts, err := s.ListConflicts(ctx, m1.ID, ""); err != nil || len(conflicts) != 0 {
		t.Fatalf("m1 conflicts after reset = (%d, %v), want (0, nil)", len(conflicts), err)
	}
	if _, err := s.GetMappingSyncState(ctx, m1.ID); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("m1 sync_state after reset err = %v, want ErrNotFound", err)
	}
	// Rules on m1 and state on m2 must remain intact.
	if rules, err := s.ListSelectiveRules(ctx, m1.ID); err != nil || len(rules) != 1 {
		t.Fatalf("m1 selective_rules after reset = (%d, %v), want 1", len(rules), err)
	}
	if ign, err := s.ListIgnoreRules(ctx, m1.ID); err != nil || len(ign) != 1 {
		t.Fatalf("m1 ignore_rules after reset = (%d, %v), want 1", len(ign), err)
	}
	if entries2, err := s.ListEntries(ctx, m2.ID); err != nil || len(entries2) != 1 {
		t.Fatalf("m2 entries affected by m1 reset: (%d, %v)", len(entries2), err)
	}
	if conflicts2, err := s.ListConflicts(ctx, m2.ID, ""); err != nil || len(conflicts2) != 1 {
		t.Fatalf("m2 conflicts affected by m1 reset: (%d, %v)", len(conflicts2), err)
	}
	if _, err := s.GetMappingSyncState(ctx, m2.ID); err != nil {
		t.Fatalf("m2 sync_state affected by m1 reset: %v", err)
	}

	// AppendActivity returns monotonically increasing ID > 0 matching ListActivities.
	ev1, err := s.AppendActivity(ctx, state.ActivityEvent{MappingID: m1.ID, RelPath: "one.txt", Kind: "upload", Message: "first"})
	if err != nil {
		t.Fatalf("AppendActivity 1: %v", err)
	}
	ev2, err := s.AppendActivity(ctx, state.ActivityEvent{MappingID: m1.ID, RelPath: "two.txt", Kind: "upload", Message: "second"})
	if err != nil {
		t.Fatalf("AppendActivity 2: %v", err)
	}
	if ev1.ID <= 0 || ev2.ID <= ev1.ID {
		t.Fatalf("expected strictly increasing positive IDs, got ev1=%d ev2=%d", ev1.ID, ev2.ID)
	}
	listed, err := s.ListActivities(ctx, m1.ID, 10)
	if err != nil || len(listed) != 2 {
		t.Fatalf("ListActivities = (%d, %v), want 2", len(listed), err)
	}
	if listed[0].ID != ev2.ID || listed[1].ID != ev1.ID {
		t.Fatalf("ListActivities IDs [%d %d] != expected [%d %d]", listed[0].ID, listed[1].ID, ev2.ID, ev1.ID)
	}
}

func TestIgnoreOptions_DefaultsValidationResolveConfigAndCleanup(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)
	acc, m1 := seedAccountAndMapping(t, s, `D:\Sync\Opt1`)
	m2, err := s.CreateMapping(ctx, state.Mapping{
		ID:         "map-2",
		AccountID:  acc.ID,
		LocalRoot:  `D:\Sync\Opt2`,
		RemoteRoot: "/Opt2",
	})
	if err != nil {
		t.Fatalf("CreateMapping m2: %v", err)
	}

	// 1. Defaults: global is disabled/disabled, mapping is inherit/inherit.
	gOpts, err := s.GetIgnoreOptions(ctx, "")
	if err != nil {
		t.Fatalf("GetIgnoreOptions(global): %v", err)
	}
	if gOpts.Scope != state.ScopeGlobal || gOpts.RespectGitignore != state.IgnoreOptionDisabled || gOpts.RespectSyncignore != state.IgnoreOptionDisabled {
		t.Fatalf("unexpected default global ignore options: %+v", gOpts)
	}
	mOpts, err := s.GetIgnoreOptions(ctx, m1.ID)
	if err != nil {
		t.Fatalf("GetIgnoreOptions(m1): %v", err)
	}
	if mOpts.Scope != m1.ID || mOpts.RespectGitignore != state.IgnoreOptionInherit || mOpts.RespectSyncignore != state.IgnoreOptionInherit {
		t.Fatalf("unexpected default mapping ignore options: %+v", mOpts)
	}
	if gi, si, err := s.ResolveIgnoreOptions(ctx, m1.ID); err != nil || gi || si {
		t.Fatalf("initial ResolveIgnoreOptions(m1) = (%v, %v, %v), want (false, false, nil)", gi, si, err)
	}

	// 2. Validation rejects inherit on global and invalid values on any scope.
	if err := s.SetIgnoreOptions(ctx, state.IgnoreOptions{
		Scope:             state.ScopeGlobal,
		RespectGitignore:  state.IgnoreOptionInherit,
		RespectSyncignore: state.IgnoreOptionDisabled,
	}); !errors.Is(err, state.ErrInvalidArgument) {
		t.Fatalf("SetIgnoreOptions(global, inherit) err = %v, want ErrInvalidArgument", err)
	}
	if err := s.SetIgnoreOptions(ctx, state.IgnoreOptions{
		Scope:             m1.ID,
		RespectGitignore:  "bogus",
		RespectSyncignore: state.IgnoreOptionInherit,
	}); !errors.Is(err, state.ErrInvalidArgument) {
		t.Fatalf("SetIgnoreOptions(m1, bogus) err = %v, want ErrInvalidArgument", err)
	}

	// 3. Truth table for ResolveIgnoreOptions.
	if err := s.SetIgnoreOptions(ctx, state.IgnoreOptions{
		Scope:             state.ScopeGlobal,
		RespectGitignore:  state.IgnoreOptionEnabled,
		RespectSyncignore: state.IgnoreOptionDisabled,
	}); err != nil {
		t.Fatalf("SetIgnoreOptions(global): %v", err)
	}
	if gi, si, err := s.ResolveIgnoreOptions(ctx, m1.ID); err != nil || !gi || si {
		t.Fatalf("ResolveIgnoreOptions(m1 inherit) = (%v, %v, %v), want (true, false, nil)", gi, si, err)
	}

	if err := s.SetIgnoreOptions(ctx, state.IgnoreOptions{
		Scope:             m1.ID,
		RespectGitignore:  state.IgnoreOptionDisabled,
		RespectSyncignore: state.IgnoreOptionEnabled,
	}); err != nil {
		t.Fatalf("SetIgnoreOptions(m1): %v", err)
	}
	if gi, si, err := s.ResolveIgnoreOptions(ctx, m1.ID); err != nil || gi || !si {
		t.Fatalf("ResolveIgnoreOptions(m1 override) = (%v, %v, %v), want (false, true, nil)", gi, si, err)
	}

	// 4. Atomic SetIgnoreConfig with updateRules=true and updateRules=false.
	if err := s.SetIgnoreConfig(ctx, m2.ID, []state.IgnoreRule{{Pattern: "*.bak"}}, true, state.IgnoreOptions{
		RespectGitignore:  state.IgnoreOptionEnabled,
		RespectSyncignore: state.IgnoreOptionInherit,
	}); err != nil {
		t.Fatalf("SetIgnoreConfig(updateRules=true): %v", err)
	}
	rules, err := s.ListIgnoreRules(ctx, m2.ID)
	if err != nil || len(rules) != 1 || rules[0].Pattern != "*.bak" {
		t.Fatalf("ListIgnoreRules(m2) = (%+v, %v), want [*.bak]", rules, err)
	}

	// updateRules=false must preserve existing patterns while updating options.
	if err := s.SetIgnoreConfig(ctx, m2.ID, nil, false, state.IgnoreOptions{
		RespectGitignore:  state.IgnoreOptionDisabled,
		RespectSyncignore: state.IgnoreOptionEnabled,
	}); err != nil {
		t.Fatalf("SetIgnoreConfig(updateRules=false): %v", err)
	}
	rules, err = s.ListIgnoreRules(ctx, m2.ID)
	if err != nil || len(rules) != 1 || rules[0].Pattern != "*.bak" {
		t.Fatalf("ListIgnoreRules(m2) after updateRules=false = (%+v, %v), want preserved [*.bak]", rules, err)
	}
	m2Opts, err := s.GetIgnoreOptions(ctx, m2.ID)
	if err != nil || m2Opts.RespectGitignore != state.IgnoreOptionDisabled || m2Opts.RespectSyncignore != state.IgnoreOptionEnabled {
		t.Fatalf("GetIgnoreOptions(m2) = (%+v, %v)", m2Opts, err)
	}

	// 5. Cleanup on DeleteMapping and DeleteAccount.
	if err := s.DeleteMapping(ctx, m1.ID); err != nil {
		t.Fatalf("DeleteMapping(m1): %v", err)
	}
	var count int
	if err := s.ReaderDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM ignore_options WHERE scope = ?;`, m1.ID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("m1 ignore_options rows after DeleteMapping = (%d, %v), want 0", count, err)
	}

	if err := s.DeleteAccount(ctx, acc.ID); err != nil {
		t.Fatalf("DeleteAccount: %v", err)
	}
	if err := s.ReaderDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM ignore_options WHERE scope = ?;`, m2.ID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("m2 ignore_options rows after DeleteAccount = (%d, %v), want 0", count, err)
	}
}

func TestMappingDownloadAndSelectiveDefaultFields(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)

	acc, err := s.CreateAccount(ctx, state.Account{
		ID:            "acc-dl",
		Provider:      "onedrive",
		DisplayName:   "Download Account",
		CredentialKey: "cred-dl",
	})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}

	// Defaults: Mode -> two_way, SelectiveDefault -> include, DownloadDeleteLocal -> false, RemoteRootID -> "".
	defMap, err := s.CreateMapping(ctx, state.Mapping{
		ID:         "map-default",
		AccountID:  acc.ID,
		LocalRoot:  `D:\Sync\DefaultFields`,
		RemoteRoot: "/Default",
	})
	if err != nil {
		t.Fatalf("CreateMapping(default): %v", err)
	}
	if defMap.Mode != state.ModeTwoWay {
		t.Fatalf("default Mode = %q, want %q", defMap.Mode, state.ModeTwoWay)
	}
	if defMap.SelectiveDefault != state.SelectiveDefaultInclude {
		t.Fatalf("default SelectiveDefault = %q, want %q", defMap.SelectiveDefault, state.SelectiveDefaultInclude)
	}
	if defMap.DownloadDeleteLocal {
		t.Fatalf("default DownloadDeleteLocal = true, want false")
	}
	if defMap.RemoteRootID != "" {
		t.Fatalf("default RemoteRootID = %q, want empty", defMap.RemoteRootID)
	}

	gotDef, err := s.GetMapping(ctx, defMap.ID)
	if err != nil {
		t.Fatalf("GetMapping(default): %v", err)
	}
	if gotDef.SelectiveDefault != state.SelectiveDefaultInclude || gotDef.DownloadDeleteLocal || gotDef.RemoteRootID != "" {
		t.Fatalf("GetMapping(default) mismatch: %+v", gotDef)
	}

	// Explicit download mode + new fields persisted across Create/Get/List.
	dlMap, err := s.CreateMapping(ctx, state.Mapping{
		ID:                  "map-download",
		AccountID:           acc.ID,
		RemoteDriveID:       "drv-sharer-1",
		RemoteDriveType:     "business",
		RemoteRootID:        "item-root-123",
		LocalRoot:           `D:\Sync\DownloadFields`,
		RemoteRoot:          "/SharedFolder",
		Mode:                state.ModeDownload,
		DownloadDeleteLocal: true,
		SelectiveDefault:    state.SelectiveDefaultExclude,
	})
	if err != nil {
		t.Fatalf("CreateMapping(download): %v", err)
	}
	if dlMap.Mode != state.ModeDownload || dlMap.RemoteRootID != "item-root-123" ||
		!dlMap.DownloadDeleteLocal || dlMap.SelectiveDefault != state.SelectiveDefaultExclude {
		t.Fatalf("CreateMapping(download) returned mismatch: %+v", dlMap)
	}

	gotDL, err := s.GetMapping(ctx, dlMap.ID)
	if err != nil {
		t.Fatalf("GetMapping(download): %v", err)
	}
	if gotDL.Mode != state.ModeDownload || gotDL.RemoteRootID != "item-root-123" ||
		!gotDL.DownloadDeleteLocal || gotDL.SelectiveDefault != state.SelectiveDefaultExclude {
		t.Fatalf("GetMapping(download) mismatch: %+v", gotDL)
	}

	listed, err := s.ListMappings(ctx)
	if err != nil || len(listed) != 2 {
		t.Fatalf("ListMappings = (%d, %v), want 2", len(listed), err)
	}
	if listed[1].ID != dlMap.ID || listed[1].Mode != state.ModeDownload ||
		listed[1].RemoteRootID != "item-root-123" || !listed[1].DownloadDeleteLocal ||
		listed[1].SelectiveDefault != state.SelectiveDefaultExclude {
		t.Fatalf("ListMappings[1] mismatch: %+v", listed[1])
	}

	// UpdateMapping persists changes to new fields.
	gotDL.RemoteRootID = "item-root-456"
	gotDL.DownloadDeleteLocal = false
	gotDL.SelectiveDefault = state.SelectiveDefaultInclude
	updated, err := s.UpdateMapping(ctx, gotDL)
	if err != nil {
		t.Fatalf("UpdateMapping: %v", err)
	}
	if updated.RemoteRootID != "item-root-456" || updated.DownloadDeleteLocal ||
		updated.SelectiveDefault != state.SelectiveDefaultInclude {
		t.Fatalf("UpdateMapping mismatch: %+v", updated)
	}

	// Validation errors for unsupported Mode or SelectiveDefault.
	if _, err := s.CreateMapping(ctx, state.Mapping{
		AccountID: acc.ID,
		LocalRoot: `D:\Sync\BadMode`,
		Mode:      "mirror",
	}); !errors.Is(err, state.ErrInvalidArgument) {
		t.Fatalf("CreateMapping(bad mode) err = %v, want ErrInvalidArgument", err)
	}
	if _, err := s.CreateMapping(ctx, state.Mapping{
		AccountID:        acc.ID,
		LocalRoot:        `D:\Sync\BadSelDefault`,
		SelectiveDefault: "only_dirs",
	}); !errors.Is(err, state.ErrInvalidArgument) {
		t.Fatalf("CreateMapping(bad selective_default) err = %v, want ErrInvalidArgument", err)
	}

	gotDL.SelectiveDefault = "bogus"
	if _, err := s.UpdateMapping(ctx, gotDL); !errors.Is(err, state.ErrInvalidArgument) {
		t.Fatalf("UpdateMapping(bad selective_default) err = %v, want ErrInvalidArgument", err)
	}
}

func TestMappingAtomicCreateAndUpdateWithRules(t *testing.T) {
	ctx := context.Background()
	s := openTestStore(t)

	acc, err := s.CreateAccount(ctx, state.Account{
		ID:            "acc-atomic",
		Provider:      "gdrive",
		DisplayName:   "Atomic Account",
		CredentialKey: "cred-atomic",
	})
	if err != nil {
		t.Fatalf("CreateAccount: %v", err)
	}

	// 1. Atomic CreateMappingWithRules succeeds and persists normalized rules.
	created, err := s.CreateMappingWithRules(ctx, state.Mapping{
		AccountID:           acc.ID,
		RemoteDriveType:     "shared_with_me",
		RemoteRootID:        "root-atomic-1",
		LocalRoot:           `D:\Sync\Atomic1`,
		RemoteRoot:          "",
		Mode:                state.ModeDownload,
		DownloadDeleteLocal: true,
		SelectiveDefault:    state.SelectiveDefaultExclude,
	}, []state.SelectiveRule{
		{RelPath: `Docs\Report.pdf`, Rule: state.SelectiveInclude, AutoSyncNewChildren: false},
		{RelPath: "TeamA", Rule: state.SelectiveInclude, AutoSyncNewChildren: true},
	})
	if err != nil {
		t.Fatalf("CreateMappingWithRules: %v", err)
	}
	if created.ID == "" {
		t.Fatalf("expected generated mapping ID")
	}
	rules, err := s.ListSelectiveRules(ctx, created.ID)
	if err != nil || len(rules) != 2 {
		t.Fatalf("ListSelectiveRules after create = (%+v, %v), want 2", rules, err)
	}
	if rules[0].RelPath != "Docs/Report.pdf" || rules[0].MappingID != created.ID || rules[0].Rule != state.SelectiveInclude ||
		rules[1].RelPath != "TeamA" || !rules[1].AutoSyncNewChildren {
		t.Fatalf("unexpected created rules: %+v", rules)
	}

	// 2. CreateMappingWithRules rolls back mapping insert on invalid rule path, invalid rule type, and duplicate path.
	invalidRuleCases := []struct {
		name      string
		mappingID string
		localRoot string
		rules     []state.SelectiveRule
		wantIsErr error
	}{
		{
			name:      "invalid path",
			mappingID: "map-rollback-path",
			localRoot: `D:\Sync\RollbackPath`,
			rules:     []state.SelectiveRule{{RelPath: "../escape", Rule: state.SelectiveInclude}},
			wantIsErr: state.ErrInvalidArgument,
		},
		{
			name:      "invalid rule type",
			mappingID: "map-rollback-type",
			localRoot: `D:\Sync\RollbackType`,
			rules:     []state.SelectiveRule{{RelPath: "Docs", Rule: "allow"}},
			wantIsErr: state.ErrInvalidArgument,
		},
		{
			name:      "duplicate normalized path",
			mappingID: "map-rollback-dup",
			localRoot: `D:\Sync\RollbackDup`,
			rules: []state.SelectiveRule{
				{RelPath: "Docs", Rule: state.SelectiveInclude},
				{RelPath: "Docs/", Rule: state.SelectiveExclude},
			},
		},
	}
	for _, tc := range invalidRuleCases {
		_, err := s.CreateMappingWithRules(ctx, state.Mapping{
			ID:               tc.mappingID,
			AccountID:        acc.ID,
			LocalRoot:        tc.localRoot,
			Mode:             state.ModeDownload,
			SelectiveDefault: state.SelectiveDefaultExclude,
		}, tc.rules)
		if err == nil {
			t.Fatalf("%s: expected CreateMappingWithRules error, got nil", tc.name)
		}
		if tc.wantIsErr != nil && !errors.Is(err, tc.wantIsErr) {
			t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.wantIsErr)
		}
		if _, getErr := s.GetMapping(ctx, tc.mappingID); !errors.Is(getErr, state.ErrNotFound) {
			t.Fatalf("%s: expected rolled back mapping %q (ErrNotFound), got %v", tc.name, tc.mappingID, getErr)
		}
	}
	if allMaps, err := s.ListMappings(ctx); err != nil || len(allMaps) != 1 {
		t.Fatalf("ListMappings after failed creates = (%d, %v), want 1", len(allMaps), err)
	}

	// 3. UpdateMappingWithRules with rules == nil preserves existing rules.
	created.RemoteRootID = "root-atomic-2"
	created.DownloadDeleteLocal = false
	updatedNil, err := s.UpdateMappingWithRules(ctx, created, nil)
	if err != nil {
		t.Fatalf("UpdateMappingWithRules(nil): %v", err)
	}
	if updatedNil.RemoteRootID != "root-atomic-2" || updatedNil.DownloadDeleteLocal {
		t.Fatalf("UpdateMappingWithRules(nil) mismatch: %+v", updatedNil)
	}
	rulesAfterNil, err := s.ListSelectiveRules(ctx, created.ID)
	if err != nil || len(rulesAfterNil) != 2 {
		t.Fatalf("ListSelectiveRules after nil update = (%+v, %v), want 2 preserved", rulesAfterNil, err)
	}

	// 4. UpdateMappingWithRules rolls back mapping changes if rule validation or insert fails.
	for _, tc := range []struct {
		name      string
		rules     []state.SelectiveRule
		wantIsErr error
	}{
		{
			name:      "invalid path",
			rules:     []state.SelectiveRule{{RelPath: "", Rule: state.SelectiveInclude}},
			wantIsErr: state.ErrInvalidArgument,
		},
		{
			name:      "invalid rule type",
			rules:     []state.SelectiveRule{{RelPath: "TeamA", Rule: "deny"}},
			wantIsErr: state.ErrInvalidArgument,
		},
		{
			name: "duplicate normalized path",
			rules: []state.SelectiveRule{
				{RelPath: "NewDir", Rule: state.SelectiveInclude},
				{RelPath: `NewDir\`, Rule: state.SelectiveExclude},
			},
		},
	} {
		attempt := updatedNil
		attempt.SelectiveDefault = state.SelectiveDefaultInclude
		attempt.RemoteRoot = "/ShouldRollback"
		_, err := s.UpdateMappingWithRules(ctx, attempt, &tc.rules)
		if err == nil {
			t.Fatalf("update %s: expected error, got nil", tc.name)
		}
		if tc.wantIsErr != nil && !errors.Is(err, tc.wantIsErr) {
			t.Fatalf("update %s: err = %v, want %v", tc.name, err, tc.wantIsErr)
		}
		reloaded, getErr := s.GetMapping(ctx, created.ID)
		if getErr != nil {
			t.Fatalf("update %s GetMapping: %v", tc.name, getErr)
		}
		if reloaded.SelectiveDefault != state.SelectiveDefaultExclude || reloaded.RemoteRoot != "" {
			t.Fatalf("update %s mutated mapping on rollback: %+v", tc.name, reloaded)
		}
		keptRules, listErr := s.ListSelectiveRules(ctx, created.ID)
		if listErr != nil || len(keptRules) != 2 || keptRules[0].RelPath != "Docs/Report.pdf" || keptRules[1].RelPath != "TeamA" {
			t.Fatalf("update %s mutated rules on rollback: (%+v, %v)", tc.name, keptRules, listErr)
		}
	}

	// 5. UpdateMappingWithRules replaces rules atomically when rules != nil.
	updatedNil.SelectiveDefault = state.SelectiveDefaultInclude
	newRules := []state.SelectiveRule{
		{RelPath: "Private", Rule: state.SelectiveExclude},
	}
	if _, err := s.UpdateMappingWithRules(ctx, updatedNil, &newRules); err != nil {
		t.Fatalf("UpdateMappingWithRules(replace): %v", err)
	}
	reloaded, err := s.GetMapping(ctx, created.ID)
	if err != nil || reloaded.SelectiveDefault != state.SelectiveDefaultInclude {
		t.Fatalf("GetMapping after replace = (%+v, %v)", reloaded, err)
	}
	rulesAfterReplace, err := s.ListSelectiveRules(ctx, created.ID)
	if err != nil || len(rulesAfterReplace) != 1 || rulesAfterReplace[0].RelPath != "Private" || rulesAfterReplace[0].Rule != state.SelectiveExclude {
		t.Fatalf("ListSelectiveRules after replace = (%+v, %v)", rulesAfterReplace, err)
	}

	// 6. UpdateMappingWithRules with &[]SelectiveRule{} clears all rules atomically.
	reloaded.DownloadDeleteLocal = true
	emptyRules := []state.SelectiveRule{}
	if _, err := s.UpdateMappingWithRules(ctx, reloaded, &emptyRules); err != nil {
		t.Fatalf("UpdateMappingWithRules(clear): %v", err)
	}
	reloaded, err = s.GetMapping(ctx, created.ID)
	if err != nil || !reloaded.DownloadDeleteLocal {
		t.Fatalf("GetMapping after clear = (%+v, %v)", reloaded, err)
	}
	rulesAfterClear, err := s.ListSelectiveRules(ctx, created.ID)
	if err != nil || len(rulesAfterClear) != 0 {
		t.Fatalf("ListSelectiveRules after clear = (%+v, %v), want 0", rulesAfterClear, err)
	}
}

func TestOpenLegacySchemaAddsMappingColumns(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy-state.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open legacy db: %v", err)
	}
	legacyDDL := `
	PRAGMA foreign_keys = ON;
	CREATE TABLE accounts (
		id TEXT PRIMARY KEY,
		provider TEXT NOT NULL,
		display_name TEXT NOT NULL,
		credential_key TEXT NOT NULL,
		status TEXT NOT NULL DEFAULT 'active',
		created_at_ns INTEGER NOT NULL,
		updated_at_ns INTEGER NOT NULL
	);
	CREATE TABLE mappings (
		id TEXT PRIMARY KEY,
		account_id TEXT NOT NULL REFERENCES accounts(id) ON DELETE CASCADE,
		remote_drive_id TEXT NOT NULL DEFAULT '',
		remote_drive_type TEXT NOT NULL DEFAULT '',
		local_root TEXT NOT NULL,
		remote_root TEXT NOT NULL DEFAULT '',
		mode TEXT NOT NULL DEFAULT 'two_way',
		backup_delete_remote INTEGER NOT NULL DEFAULT 0,
		conflict_policy TEXT NOT NULL DEFAULT 'inherit',
		poll_interval_sec INTEGER NOT NULL DEFAULT 0,
		paused INTEGER NOT NULL DEFAULT 0,
		status TEXT NOT NULL DEFAULT 'idle',
		created_at_ns INTEGER NOT NULL,
		updated_at_ns INTEGER NOT NULL
	);
	INSERT INTO accounts (id, provider, display_name, credential_key, status, created_at_ns, updated_at_ns)
	VALUES ('acc-legacy', 'gdrive', 'Legacy User', 'cred-legacy', 'active', 1700000000000000000, 1700000000000000000);
	INSERT INTO mappings (id, account_id, remote_drive_id, remote_drive_type, local_root, remote_root, mode, backup_delete_remote, conflict_policy, poll_interval_sec, paused, status, created_at_ns, updated_at_ns)
	VALUES ('map-legacy', 'acc-legacy', '', '', 'D:\Sync\Legacy', '/Legacy', 'two_way', 0, 'inherit', 60, 0, 'idle', 1700000000000000000, 1700000000000000000);`
	if _, err := rawDB.ExecContext(ctx, legacyDDL); err != nil {
		_ = rawDB.Close()
		t.Fatalf("seed legacy schema: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close raw legacy db: %v", err)
	}

	res, err := state.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("state.Open on legacy DB: %v", err)
	}
	if res.RecoveredFromCorruption {
		_ = res.Store.Close()
		t.Fatalf("unexpected corruption recovery on legacy DB")
	}

	// Verify all three columns exist on mappings.
	rows, err := res.Store.ReaderDB().QueryContext(ctx, `PRAGMA table_info(mappings);`)
	if err != nil {
		_ = res.Store.Close()
		t.Fatalf("PRAGMA table_info(mappings): %v", err)
	}
	cols := make(map[string]bool)
	for rows.Next() {
		var cid, notnull, pk int
		var name, colType string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &colType, &notnull, &dflt, &pk); err != nil {
			_ = rows.Close()
			_ = res.Store.Close()
			t.Fatalf("scan table_info: %v", err)
		}
		cols[name] = true
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		_ = res.Store.Close()
		t.Fatalf("rows.Err: %v", err)
	}
	_ = rows.Close()
	for _, col := range []string{"remote_root_id", "download_delete_local", "selective_default"} {
		if !cols[col] {
			_ = res.Store.Close()
			t.Fatalf("expected upgraded mappings table to have column %q, got %v", col, cols)
		}
	}

	// Verify legacy row reads cleanly with defaults and new CreateMapping works.
	listed, err := res.Store.ListMappings(ctx)
	if err != nil || len(listed) != 1 {
		_ = res.Store.Close()
		t.Fatalf("ListMappings on upgraded DB = (%+v, %v), want 1", listed, err)
	}
	if listed[0].ID != "map-legacy" || listed[0].RemoteRootID != "" || listed[0].DownloadDeleteLocal || listed[0].SelectiveDefault != state.SelectiveDefaultInclude {
		_ = res.Store.Close()
		t.Fatalf("legacy mapping defaults mismatch: %+v", listed[0])
	}

	if _, err := res.Store.CreateMapping(ctx, state.Mapping{
		ID:                  "map-upgraded-new",
		AccountID:           "acc-legacy",
		RemoteDriveType:     "shared_with_me",
		RemoteRootID:        "root-upg-1",
		LocalRoot:           `D:\Sync\UpgradedNew`,
		Mode:                state.ModeDownload,
		DownloadDeleteLocal: true,
		SelectiveDefault:    state.SelectiveDefaultExclude,
	}); err != nil {
		_ = res.Store.Close()
		t.Fatalf("CreateMapping on upgraded DB: %v", err)
	}
	if err := res.Store.Close(); err != nil {
		t.Fatalf("Close upgraded DB: %v", err)
	}

	// Reopening the already-upgraded DB must remain idempotent.
	res2, err := state.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("second state.Open on upgraded DB: %v", err)
	}
	defer res2.Store.Close()
	if res2.RecoveredFromCorruption {
		t.Fatalf("unexpected corruption recovery on second open")
	}
	listed2, err := res2.Store.ListMappings(ctx)
	if err != nil || len(listed2) != 2 {
		t.Fatalf("ListMappings after second open = (%d, %v), want 2", len(listed2), err)
	}
	if listed2[1].RemoteRootID != "root-upg-1" || !listed2[1].DownloadDeleteLocal || listed2[1].SelectiveDefault != state.SelectiveDefaultExclude {
		t.Fatalf("upgraded new mapping mismatch after reopen: %+v", listed2[1])
	}
}
