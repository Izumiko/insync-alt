package state

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestBackupCorruptDatabase_RenamesSidecarsBeforeDB(t *testing.T) {
	t.Run("sidecars renamed even when dbPath rename fails", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "missing.db")
		for _, suffix := range []string{"-wal", "-shm", "-journal"} {
			if err := os.WriteFile(dbPath+suffix, []byte("sidecar"+suffix), 0o644); err != nil {
				t.Fatalf("WriteFile(%s): %v", suffix, err)
			}
		}

		if _, err := backupCorruptDatabase(dbPath); err == nil {
			t.Fatal("expected backupCorruptDatabase to fail when dbPath does not exist")
		}

		for _, suffix := range []string{"-wal", "-shm", "-journal"} {
			if _, err := os.Stat(dbPath + suffix); !os.IsNotExist(err) {
				t.Fatalf("expected sidecar %q renamed before dbPath rename, stat err=%v", dbPath+suffix, err)
			}
		}

		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("ReadDir: %v", err)
		}
		var backedUp int
		for _, e := range entries {
			if strings.Contains(e.Name(), "missing.db.corrupt.") {
				backedUp++
			}
		}
		if backedUp != 3 {
			t.Fatalf("expected 3 backed-up sidecars, got %d (%+v)", backedUp, entries)
		}
	})

	t.Run("existing corrupt db and all sidecars are moved together", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		if err := os.WriteFile(dbPath, []byte("corrupt"), 0o644); err != nil {
			t.Fatalf("WriteFile(db): %v", err)
		}
		for _, suffix := range []string{"-wal", "-shm", "-journal"} {
			if err := os.WriteFile(dbPath+suffix, []byte("sidecar"+suffix), 0o644); err != nil {
				t.Fatalf("WriteFile(%s): %v", suffix, err)
			}
		}

		backupPath, err := backupCorruptDatabase(dbPath)
		if err != nil {
			t.Fatalf("backupCorruptDatabase: %v", err)
		}
		for _, suffix := range []string{"", "-wal", "-shm", "-journal"} {
			if _, err := os.Stat(backupPath + suffix); err != nil {
				t.Fatalf("expected backup file %q to exist, err=%v", backupPath+suffix, err)
			}
			if _, err := os.Stat(dbPath + suffix); !os.IsNotExist(err) {
				t.Fatalf("expected original file %q moved away, stat err=%v", dbPath+suffix, err)
			}
		}
	})

	t.Run("Open recovers corrupt db cleanly", func(t *testing.T) {
		dir := t.TempDir()
		dbPath := filepath.Join(dir, "state.db")
		if err := os.WriteFile(dbPath, []byte("corrupt"), 0o644); err != nil {
			t.Fatalf("WriteFile(db): %v", err)
		}
		for _, suffix := range []string{"-wal", "-shm", "-journal"} {
			if err := os.WriteFile(dbPath+suffix, []byte("sidecar"+suffix), 0o644); err != nil {
				t.Fatalf("WriteFile(%s): %v", suffix, err)
			}
		}

		res, err := Open(context.Background(), dbPath)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		defer func() { _ = res.Store.Close() }()

		if !res.RecoveredFromCorruption {
			t.Fatal("expected RecoveredFromCorruption=true")
		}
		if _, err := os.Stat(res.BackupPath); err != nil {
			t.Fatalf("expected backup db %q to exist, err=%v", res.BackupPath, err)
		}
	})
}
