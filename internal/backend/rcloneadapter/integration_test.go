package rcloneadapter

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/engine"
	"insync-alt/internal/state"

	"github.com/rclone/rclone/lib/oauthutil"
	"golang.org/x/net/webdav"
	"golang.org/x/oauth2"
)

type faultyWebDAVServer struct {
	server *httptest.Server
	fs     webdav.FileSystem
	user   string
	pass   string

	mu               sync.Mutex
	force401         bool
	inject429PutOnce bool
	retryAfter429    string
	hit429Count      int
	inject503GetOnce bool
	hit503Count      int
	dropGetOnce      bool
	dropAtBytes      int
	rangePause       time.Duration
	rangeHeaders     []string
	rangeStatuses    []int
}

func newFaultyWebDAVServer(t *testing.T, user, pass string) *faultyWebDAVServer {
	t.Helper()
	memFS := webdav.NewMemFS()
	dav := &webdav.Handler{
		FileSystem: memFS,
		LockSystem: webdav.NewMemLS(),
	}
	ws := &faultyWebDAVServer{
		fs:   memFS,
		user: user,
		pass: pass,
	}
	ws.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws.mu.Lock()
		force401 := ws.force401
		ws.mu.Unlock()

		u, p, ok := r.BasicAuth()
		if force401 || !ok || u != ws.user || p != ws.pass {
			w.Header().Set("WWW-Authenticate", `Basic realm="insync-alt-test"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		ws.mu.Lock()
		if r.Method == http.MethodPut && ws.inject429PutOnce {
			ws.inject429PutOnce = false
			ws.hit429Count++
			retryAfter := ws.retryAfter429
			if retryAfter == "" {
				retryAfter = "1"
			}
			ws.mu.Unlock()
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Retry-After", retryAfter)
			http.Error(w, "too many requests", http.StatusTooManyRequests)
			return
		}
		if r.Method == http.MethodGet && ws.inject503GetOnce {
			ws.inject503GetOnce = false
			ws.hit503Count++
			ws.mu.Unlock()
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}
		rng := r.Header.Get("Range")
		shouldDrop := r.Method == http.MethodGet && ws.dropGetOnce && rng == ""
		dropAt := ws.dropAtBytes
		rangePause := ws.rangePause
		if shouldDrop {
			ws.dropGetOnce = false
		}
		if r.Method == http.MethodGet && rng != "" {
			ws.rangeHeaders = append(ws.rangeHeaders, rng)
		}
		ws.mu.Unlock()

		if shouldDrop {
			ws.serveTruncatedGet(w, r, dropAt)
			return
		}
		if r.Method == http.MethodGet && rng != "" {
			if rangePause > 0 {
				time.Sleep(rangePause)
			}
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			dav.ServeHTTP(rec, r)
			ws.mu.Lock()
			ws.rangeStatuses = append(ws.rangeStatuses, rec.status)
			ws.mu.Unlock()
			return
		}

		dav.ServeHTTP(w, r)
	}))
	t.Cleanup(ws.server.Close)
	return ws
}

func (ws *faultyWebDAVServer) serveTruncatedGet(w http.ResponseWriter, r *http.Request, dropAt int) {
	f, err := ws.fs.OpenFile(r.Context(), r.URL.Path, os.O_RDONLY, 0)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	prefix := make([]byte, dropAt)
	if _, err := io.ReadFull(f, prefix); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack unsupported", http.StatusInternalServerError)
		return
	}
	conn, buf, err := hj.Hijack()
	if err != nil {
		return
	}
	defer conn.Close()

	_, _ = fmt.Fprintf(buf, "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: %d\r\nAccept-Ranges: bytes\r\n\r\n", info.Size())
	_, _ = buf.Write(prefix)
	_ = buf.Flush()
}

func (ws *faultyWebDAVServer) setFaults(fn func(*faultyWebDAVServer)) {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	fn(ws)
}

func (ws *faultyWebDAVServer) faultCounts() (hit429, hit503 int) {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	return ws.hit429Count, ws.hit503Count
}

func (ws *faultyWebDAVServer) rangeStats() (headers []string, statuses []int) {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	return slices.Clone(ws.rangeHeaders), slices.Clone(ws.rangeStatuses)
}

func (ws *faultyWebDAVServer) writeRemoteFile(ctx context.Context, relPath string, data []byte) error {
	p := "/" + strings.TrimPrefix(relPath, "/")
	if idx := strings.LastIndex(p, "/"); idx > 0 {
		if err := ws.fs.Mkdir(ctx, p[:idx], 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}
	f, err := ws.fs.OpenFile(ctx, p, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func (ws *faultyWebDAVServer) readRemoteFile(ctx context.Context, relPath string) ([]byte, error) {
	p := "/" + strings.TrimPrefix(relPath, "/")
	f, err := ws.fs.OpenFile(ctx, p, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

func (ws *faultyWebDAVServer) remoteExists(ctx context.Context, relPath string) bool {
	p := "/" + strings.TrimPrefix(relPath, "/")
	_, err := ws.fs.Stat(ctx, p)
	return err == nil
}

func (ws *faultyWebDAVServer) renameRemote(ctx context.Context, fromRel, toRel string) error {
	return ws.fs.Rename(ctx, "/"+strings.TrimPrefix(fromRel, "/"), "/"+strings.TrimPrefix(toRel, "/"))
}

func (ws *faultyWebDAVServer) deleteRemote(ctx context.Context, relPath string) error {
	return ws.fs.RemoveAll(ctx, "/"+strings.TrimPrefix(relPath, "/"))
}

func openIntegrationStore(t *testing.T, dbPath string) *state.Store {
	t.Helper()
	res, err := state.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("state.Open(%q): %v", dbPath, err)
	}
	t.Cleanup(func() {
		_ = res.Store.Close()
	})
	return res.Store
}

func createDAVAccountAndMapping(
	t *testing.T,
	ctx context.Context,
	store *state.Store,
	vault *credentials.Vault,
	ws *faultyWebDAVServer,
	accountID, mappingID, localRoot, mode, conflictPolicy string,
	backupDeleteRemote bool,
) (state.Account, state.Mapping) {
	t.Helper()
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", localRoot, err)
	}
	credKey := "cred-" + accountID
	if err := vault.Set(credKey, credentials.Credentials{
		WebDAVURL:    ws.server.URL,
		WebDAVVendor: "other",
		WebDAVUser:   ws.user,
		WebDAVPass:   ws.pass,
	}); err != nil {
		t.Fatalf("vault.Set(%q): %v", credKey, err)
	}
	acct, err := store.CreateAccount(ctx, state.Account{
		ID:            accountID,
		Provider:      "webdav",
		DisplayName:   "Integration WebDAV",
		CredentialKey: credKey,
	})
	if err != nil {
		t.Fatalf("CreateAccount(%q): %v", accountID, err)
	}
	mp, err := store.CreateMapping(ctx, state.Mapping{
		ID:                 mappingID,
		AccountID:          acct.ID,
		LocalRoot:          localRoot,
		RemoteRoot:         "",
		Mode:               mode,
		BackupDeleteRemote: backupDeleteRemote,
		ConflictPolicy:     conflictPolicy,
		PollIntervalSec:    3600,
	})
	if err != nil {
		t.Fatalf("CreateMapping(%q): %v", mappingID, err)
	}
	return acct, mp
}

func startIntegrationCoordinator(
	t *testing.T,
	ctx context.Context,
	store *state.Store,
	vault *credentials.Vault,
	bus *engine.ProgressBus,
	backoff engine.BackoffPolicy,
) *engine.Coordinator {
	t.Helper()
	mgr, err := NewManager(ManagerOptions{
		Credentials:     vault,
		LowLevelRetries: 1,
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	coord, err := engine.NewCoordinator(engine.Options{
		Store:             store,
		StoreFactory:      mgr.StoreFactory(),
		ProgressBus:       bus,
		Backoff:           backoff,
		WorkerCount:       2,
		DebounceWindow:    30 * time.Second,
		ReconcileInterval: 10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("engine.NewCoordinator: %v", err)
	}
	if err := coord.Start(ctx); err != nil {
		t.Fatalf("coord.Start: %v", err)
	}
	t.Cleanup(func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = coord.Stop(stopCtx)
	})
	return coord
}

func writeLocalFile(t *testing.T, root, rel string, data []byte) {
	t.Helper()
	abs := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", filepath.Dir(abs), err)
	}
	if err := os.WriteFile(abs, data, 0o644); err != nil {
		t.Fatalf("WriteFile(%q): %v", abs, err)
	}
}

func assertLocalBytes(t *testing.T, root, rel string, want []byte) {
	t.Helper()
	abs := filepath.Join(root, filepath.FromSlash(rel))
	got, err := os.ReadFile(abs)
	if err != nil {
		t.Fatalf("ReadFile(%q): %v", abs, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("local %q content mismatch: got %q, want %q", rel, got, want)
	}
}

func assertLocalMissing(t *testing.T, root, rel string) {
	t.Helper()
	abs := filepath.Join(root, filepath.FromSlash(rel))
	if _, err := os.Lstat(abs); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected local %q to be missing, stat err=%v", rel, err)
	}
}

func assertRemoteBytes(t *testing.T, ctx context.Context, ws *faultyWebDAVServer, rel string, want []byte) {
	t.Helper()
	got, err := ws.readRemoteFile(ctx, rel)
	if err != nil {
		t.Fatalf("readRemoteFile(%q): %v", rel, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("remote %q content mismatch: got %q, want %q", rel, got, want)
	}
}

func assertRemoteMissing(t *testing.T, ctx context.Context, ws *faultyWebDAVServer, rel string) {
	t.Helper()
	if ws.remoteExists(ctx, rel) {
		t.Fatalf("expected remote %q to be missing", rel)
	}
}

func assertNoTempLeftovers(t *testing.T, root string) {
	t.Helper()
	if err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.HasPrefix(d.Name(), ".insync-alt.tmp.") {
			return fmt.Errorf("leftover temp file found: %s", p)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertNoRcloneFilesUnder(t *testing.T, rcloneConfPath string) {
	t.Helper()
	assertNoRcloneConf(t, rcloneConfPath)
	cfgRoot := filepath.Dir(rcloneConfPath)
	if err := filepath.WalkDir(cfgRoot, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.Contains(strings.ToLower(d.Name()), "rclone") {
			return fmt.Errorf("unexpected rclone config file created: %s", p)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func waitForMappingState(t *testing.T, coord *engine.Coordinator, mappingID, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got := coord.MappingState(mappingID)
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("mapping %q state = %q, want %q after %s", mappingID, got, want, timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func fastTestBackoff() engine.BackoffPolicy {
	return engine.BackoffPolicy{
		BaseDelay:   10 * time.Millisecond,
		MaxDelay:    50 * time.Millisecond,
		Multiplier:  2,
		JitterRatio: 0,
		MaxRetries:  3,
	}
}

func TestIntegration_TwoWaySyncWebDAV(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	vault, vaultPath, rcloneConfPath := openTestVault(t)
	dbPath := filepath.Join(filepath.Dir(vaultPath), "state.db")
	store := openIntegrationStore(t, dbPath)
	ws := newFaultyWebDAVServer(t, "alice", "secret-dav-pass")
	localRoot := filepath.Join(t.TempDir(), "two-way")

	_, mp := createDAVAccountAndMapping(t, ctx, store, vault, ws, "acct-2w", "map-2w", localRoot, state.ModeTwoWay, state.PolicyQueue, false)
	coord := startIntegrationCoordinator(t, ctx, store, vault, engine.NewProgressBus(), fastTestBackoff())

	// Phase 1: local create -> WebDAV.
	writeLocalFile(t, localRoot, "notes.txt", []byte("initial-notes-v1"))
	writeLocalFile(t, localRoot, "docs/rename-me.txt", []byte("local-rename-body"))
	writeLocalFile(t, localRoot, "delete-local.txt", []byte("will-delete-locally"))
	if err := coord.TriggerScan(ctx, mp.ID); err != nil {
		t.Fatalf("TriggerScan(local create): %v", err)
	}
	assertRemoteBytes(t, ctx, ws, "notes.txt", []byte("initial-notes-v1"))
	assertRemoteBytes(t, ctx, ws, "docs/rename-me.txt", []byte("local-rename-body"))
	assertRemoteBytes(t, ctx, ws, "delete-local.txt", []byte("will-delete-locally"))

	// Phase 2: local modify / rename / delete -> WebDAV.
	// Modify changes length so WebDAV PROPFIND size + Last-Modified differ unconditionally.
	writeLocalFile(t, localRoot, "notes.txt", []byte("local-modified-notes-v2-longer"))
	if err := os.Rename(filepath.Join(localRoot, "docs", "rename-me.txt"), filepath.Join(localRoot, "docs", "renamed-local.txt")); err != nil {
		t.Fatalf("local rename: %v", err)
	}
	if err := os.Remove(filepath.Join(localRoot, "delete-local.txt")); err != nil {
		t.Fatalf("local delete: %v", err)
	}
	if err := coord.TriggerScan(ctx, mp.ID); err != nil {
		t.Fatalf("TriggerScan(local mutations): %v", err)
	}
	assertRemoteBytes(t, ctx, ws, "notes.txt", []byte("local-modified-notes-v2-longer"))
	assertRemoteMissing(t, ctx, ws, "docs/rename-me.txt")
	assertRemoteBytes(t, ctx, ws, "docs/renamed-local.txt", []byte("local-rename-body"))
	assertRemoteMissing(t, ctx, ws, "delete-local.txt")

	// Phase 3: remote create / edit / rename / delete -> local.
	if err := ws.writeRemoteFile(ctx, "remote-new.txt", []byte("created-on-webdav")); err != nil {
		t.Fatalf("remote create: %v", err)
	}
	if err := ws.writeRemoteFile(ctx, "notes.txt", []byte("remote-edited-notes-v3-even-longer-content")); err != nil {
		t.Fatalf("remote edit: %v", err)
	}
	if err := ws.renameRemote(ctx, "docs/renamed-local.txt", "docs/renamed-remote.txt"); err != nil {
		t.Fatalf("remote rename: %v", err)
	}
	if err := ws.writeRemoteFile(ctx, "remote-del.txt", []byte("temp-remote-file")); err != nil {
		t.Fatalf("remote seed delete target: %v", err)
	}
	if err := coord.TriggerScan(ctx, mp.ID); err != nil {
		t.Fatalf("TriggerScan(remote create/edit/rename): %v", err)
	}
	assertLocalBytes(t, localRoot, "remote-new.txt", []byte("created-on-webdav"))
	assertLocalBytes(t, localRoot, "notes.txt", []byte("remote-edited-notes-v3-even-longer-content"))
	assertLocalMissing(t, localRoot, "docs/renamed-local.txt")
	assertLocalBytes(t, localRoot, "docs/renamed-remote.txt", []byte("local-rename-body"))
	assertLocalBytes(t, localRoot, "remote-del.txt", []byte("temp-remote-file"))

	if err := ws.deleteRemote(ctx, "remote-del.txt"); err != nil {
		t.Fatalf("remote delete: %v", err)
	}
	if err := coord.TriggerScan(ctx, mp.ID); err != nil {
		t.Fatalf("TriggerScan(remote delete): %v", err)
	}
	assertLocalMissing(t, localRoot, "remote-del.txt")

	conflicts, err := store.ListConflicts(ctx, mp.ID, state.ConflictPending)
	if err != nil {
		t.Fatalf("ListConflicts: %v", err)
	}
	if len(conflicts) != 0 {
		t.Fatalf("expected 0 pending conflicts, got %+v", conflicts)
	}
	waitForMappingState(t, coord, mp.ID, engine.StateIdle, 2*time.Second)
	assertNoTempLeftovers(t, localRoot)
	assertNoRcloneFilesUnder(t, rcloneConfPath)
}

func TestIntegration_BackupModeWebDAV(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	vault, vaultPath, rcloneConfPath := openTestVault(t)
	dbPath := filepath.Join(filepath.Dir(vaultPath), "state.db")
	store := openIntegrationStore(t, dbPath)
	ws := newFaultyWebDAVServer(t, "alice", "secret-dav-pass")
	localRoot := filepath.Join(t.TempDir(), "backup")

	_, mp := createDAVAccountAndMapping(t, ctx, store, vault, ws, "acct-bak", "map-bak", localRoot, state.ModeBackup, state.PolicyQueue, false)
	coord := startIntegrationCoordinator(t, ctx, store, vault, engine.NewProgressBus(), fastTestBackoff())

	// Seed local files and upload to WebDAV.
	writeLocalFile(t, localRoot, "keep-local.txt", []byte("original-keep-v1"))
	writeLocalFile(t, localRoot, "reupload.txt", []byte("original-reupload-v1"))
	writeLocalFile(t, localRoot, "deleted-local.txt", []byte("must-survive-on-remote"))
	if err := coord.TriggerScan(ctx, mp.ID); err != nil {
		t.Fatalf("TriggerScan(initial backup): %v", err)
	}
	assertRemoteBytes(t, ctx, ws, "keep-local.txt", []byte("original-keep-v1"))
	assertRemoteBytes(t, ctx, ws, "reupload.txt", []byte("original-reupload-v1"))
	assertRemoteBytes(t, ctx, ws, "deleted-local.txt", []byte("must-survive-on-remote"))

	// Apply remote edit, remote delete, remote-only create, and local delete.
	if err := ws.writeRemoteFile(ctx, "keep-local.txt", []byte("external-remote-edit-v2-longer")); err != nil {
		t.Fatalf("remote edit: %v", err)
	}
	if err := ws.deleteRemote(ctx, "reupload.txt"); err != nil {
		t.Fatalf("remote delete: %v", err)
	}
	if err := ws.writeRemoteFile(ctx, "remote-only.txt", []byte("should-never-download")); err != nil {
		t.Fatalf("remote create: %v", err)
	}
	if err := os.Remove(filepath.Join(localRoot, "deleted-local.txt")); err != nil {
		t.Fatalf("local delete: %v", err)
	}

	if err := coord.TriggerScan(ctx, mp.ID); err != nil {
		t.Fatalf("TriggerScan(backup reconcile): %v", err)
	}

	// Remote edit, remote delete, and remote-only create must never touch local files.
	assertLocalBytes(t, localRoot, "keep-local.txt", []byte("original-keep-v1"))
	assertLocalBytes(t, localRoot, "reupload.txt", []byte("original-reupload-v1"))
	assertLocalMissing(t, localRoot, "remote-only.txt")
	assertLocalMissing(t, localRoot, "deleted-local.txt")

	// Local delete keeps remote copy when backup_delete_remote=false; remote-deleted file is re-uploaded.
	assertRemoteBytes(t, ctx, ws, "deleted-local.txt", []byte("must-survive-on-remote"))
	assertRemoteBytes(t, ctx, ws, "reupload.txt", []byte("original-reupload-v1"))
	assertRemoteBytes(t, ctx, ws, "remote-only.txt", []byte("should-never-download"))
	assertRemoteBytes(t, ctx, ws, "keep-local.txt", []byte("external-remote-edit-v2-longer"))

	assertNoTempLeftovers(t, localRoot)
	assertNoRcloneFilesUnder(t, rcloneConfPath)
}

func TestIntegration_LargeFileStreamingAndRangeResume(t *testing.T) {
	const (
		fileSize = 4*1024*1024 + 12345
		dropAt   = 1024 * 1024
	)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// Deterministic pseudo-random payload > 4 MiB.
	payload := make([]byte, fileSize)
	var x uint64 = 0x9e3779b97f4a7c15
	for i := range payload {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		payload[i] = byte(x)
	}
	wantSum := sha256.Sum256(payload)
	wantHex := hex.EncodeToString(wantSum[:])

	vault, vaultPath, rcloneConfPath := openTestVault(t)
	dbPath1 := filepath.Join(filepath.Dir(vaultPath), "state-up.db")
	store1 := openIntegrationStore(t, dbPath1)
	ws := newFaultyWebDAVServer(t, "alice", "secret-dav-pass")
	localSrc := filepath.Join(t.TempDir(), "src")
	localDst := filepath.Join(t.TempDir(), "dst")

	// Phase 1: upload large file from localSrc -> WebDAV.
	_, mp1 := createDAVAccountAndMapping(t, ctx, store1, vault, ws, "acct-lg-1", "map-lg-1", localSrc, state.ModeTwoWay, state.PolicyQueue, false)
	writeLocalFile(t, localSrc, "large.bin", payload)
	coord1 := startIntegrationCoordinator(t, ctx, store1, vault, engine.NewProgressBus(), fastTestBackoff())
	if err := coord1.TriggerScan(ctx, mp1.ID); err != nil {
		t.Fatalf("TriggerScan(upload): %v", err)
	}
	if err := coord1.Stop(ctx); err != nil {
		t.Fatalf("coord1.Stop: %v", err)
	}

	// Phase 2: fresh local dir/mapping downloads from WebDAV with mid-body drop at 1 MiB.
	dbPath2 := filepath.Join(filepath.Dir(vaultPath), "state-dl.db")
	store2 := openIntegrationStore(t, dbPath2)
	_, mp2 := createDAVAccountAndMapping(t, ctx, store2, vault, ws, "acct-lg-2", "map-lg-2", localDst, state.ModeTwoWay, state.PolicyQueue, false)

	bus := engine.NewProgressBus()
	subCh, unsub := bus.Subscribe()
	var (
		ticksMu sync.Mutex
		dlTicks []int64
		dlTotal int64
		subWG   sync.WaitGroup
	)
	subWG.Add(1)
	go func() {
		defer subWG.Done()
		for ev := range subCh {
			if ev.Type != engine.EventTransferProgress {
				continue
			}
			for _, tr := range ev.Transfers {
				if tr.MappingID == mp2.ID && tr.RelPath == "large.bin" && tr.Direction == "download" {
					ticksMu.Lock()
					dlTicks = append(dlTicks, tr.BytesTransferred)
					dlTotal = tr.TotalBytes
					ticksMu.Unlock()
				}
			}
		}
	}()
	stopSub := sync.OnceFunc(func() {
		unsub()
		subWG.Wait()
	})
	defer stopSub()

	ws.setFaults(func(s *faultyWebDAVServer) {
		s.dropGetOnce = true
		s.dropAtBytes = dropAt
		// Pause slightly before serving the 206 continuation so ProgressBus's 100ms throttle
		// observes distinct ticks before and after the Range resume.
		s.rangePause = 150 * time.Millisecond
	})

	coord2 := startIntegrationCoordinator(t, ctx, store2, vault, bus, fastTestBackoff())
	if err := coord2.TriggerScan(ctx, mp2.ID); err != nil {
		t.Fatalf("TriggerScan(download resume): %v", err)
	}
	stopSub()

	// Verify exact SHA-256 match.
	gotData, err := os.ReadFile(filepath.Join(localDst, "large.bin"))
	if err != nil {
		t.Fatalf("read downloaded large.bin: %v", err)
	}
	if len(gotData) != fileSize {
		t.Fatalf("downloaded size = %d, want %d", len(gotData), fileSize)
	}
	gotSum := sha256.Sum256(gotData)
	if gotHex := hex.EncodeToString(gotSum[:]); gotHex != wantHex {
		t.Fatalf("downloaded sha256 = %s, want %s", gotHex, wantHex)
	}

	// Verify HTTP Range 206 resume.
	headers, statuses := ws.rangeStats()
	wantRange := fmt.Sprintf("bytes=%d-%d", dropAt, fileSize-1)
	if !slices.Equal(headers, []string{wantRange}) {
		t.Fatalf("Range headers = %v, want [%s]", headers, wantRange)
	}
	if !slices.Equal(statuses, []int{http.StatusPartialContent}) {
		t.Fatalf("Range statuses = %v, want [206]", statuses)
	}

	// Verify monotonic ProgressBus ticks across the resumed download.
	ticksMu.Lock()
	ticksCopy := slices.Clone(dlTicks)
	gotTotal := dlTotal
	ticksMu.Unlock()
	if gotTotal != fileSize {
		t.Fatalf("ProgressBus TotalBytes = %d, want %d", gotTotal, fileSize)
	}
	if len(ticksCopy) < 2 {
		t.Fatalf("expected >= 2 ProgressBus download ticks, got %v", ticksCopy)
	}
	for i := 1; i < len(ticksCopy); i++ {
		if ticksCopy[i] < ticksCopy[i-1] {
			t.Fatalf("ProgressBus ticks moved backwards: %v", ticksCopy)
		}
	}
	if ticksCopy[0] <= 0 || ticksCopy[len(ticksCopy)-1] <= ticksCopy[0] {
		t.Fatalf("expected strictly increasing ProgressBus progress, got %v", ticksCopy)
	}

	assertNoTempLeftovers(t, localSrc)
	assertNoTempLeftovers(t, localDst)
	assertNoRcloneFilesUnder(t, rcloneConfPath)
}

func TestIntegration_RateLimit429Transient503AndAuth401(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	vault, vaultPath, rcloneConfPath := openTestVault(t)
	dbPath := filepath.Join(filepath.Dir(vaultPath), "state.db")
	store := openIntegrationStore(t, dbPath)
	ws := newFaultyWebDAVServer(t, "alice", "secret-dav-pass")
	localRoot := filepath.Join(t.TempDir(), "faults")

	_, mp := createDAVAccountAndMapping(t, ctx, store, vault, ws, "acct-flt", "map-flt", localRoot, state.ModeTwoWay, state.PolicyQueue, false)
	coord := startIntegrationCoordinator(t, ctx, store, vault, engine.NewProgressBus(), fastTestBackoff())
	if err := coord.TriggerScan(ctx, mp.ID); err != nil {
		t.Fatalf("initial TriggerScan: %v", err)
	}

	// Inject one-shot 429 (Retry-After: 1) on PUT and one-shot 503 on GET.
	// Note: rclone's webdav.Object.updateSimple sleeps a hardcoded 1s on any PUT error
	// (it does not honor Retry-After inside webdav); engine.Coordinator retries after
	// fastTestBackoff().
	ws.setFaults(func(s *faultyWebDAVServer) {
		s.inject429PutOnce = true
		s.retryAfter429 = "1"
		s.inject503GetOnce = true
	})
	writeLocalFile(t, localRoot, "upload-retry.txt", []byte("uploaded-after-429"))
	if err := ws.writeRemoteFile(ctx, "download-retry.txt", []byte("downloaded-after-503")); err != nil {
		t.Fatalf("seed remote download-retry.txt: %v", err)
	}

	if err := coord.TriggerScan(ctx, mp.ID); err != nil {
		t.Fatalf("TriggerScan(429+503 recovery) failed: %v", err)
	}
	hit429, hit503 := ws.faultCounts()
	if hit429 != 1 || hit503 != 1 {
		t.Fatalf("fault counts = (429:%d, 503:%d), want (1, 1)", hit429, hit503)
	}
	assertRemoteBytes(t, ctx, ws, "upload-retry.txt", []byte("uploaded-after-429"))
	assertLocalBytes(t, localRoot, "download-retry.txt", []byte("downloaded-after-503"))
	waitForMappingState(t, coord, mp.ID, engine.StateIdle, 2*time.Second)

	// Inject persistent 401 and verify ErrAuthRequired + StateDegraded.
	ws.setFaults(func(s *faultyWebDAVServer) {
		s.force401 = true
	})
	err := coord.TriggerScan(ctx, mp.ID)
	if !errors.Is(err, backend.ErrAuthRequired) {
		t.Fatalf("TriggerScan(401) err = %v, want errors.Is(backend.ErrAuthRequired)", err)
	}
	if st := coord.MappingState(mp.ID); st != engine.StateDegraded {
		t.Fatalf("mapping runtime state = %q, want %q", st, engine.StateDegraded)
	}
	persisted, err := store.GetMapping(ctx, mp.ID)
	if err != nil {
		t.Fatalf("GetMapping: %v", err)
	}
	if persisted.Status != engine.StateDegraded {
		t.Fatalf("persisted mapping status = %q, want %q", persisted.Status, engine.StateDegraded)
	}
	syncState, err := store.GetMappingSyncState(ctx, mp.ID)
	if err != nil {
		t.Fatalf("GetMappingSyncState: %v", err)
	}
	if syncState.ConsecutiveFailures < 1 || syncState.LastError == "" {
		t.Fatalf("unexpected syncState after 401: %+v", syncState)
	}

	assertNoTempLeftovers(t, localRoot)
	assertNoRcloneFilesUnder(t, rcloneConfPath)
}

func TestIntegration_OAuthRefreshPersistedToEncryptedVault(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	vault, vaultPath, rcloneConfPath := openTestVault(t)
	dbPath := filepath.Join(filepath.Dir(vaultPath), "state.db")
	store := openIntegrationStore(t, dbPath)

	const (
		oauthAcctKey     = "cred-oauth-1"
		davAcctKey       = "cred-dav-secret"
		davPassword      = "ultra-secret-webdav-password-xyz"
		oldAccessToken   = "expired-access-token-integration-111"
		oldRefreshToken  = "initial-refresh-token-integration-222"
		newAccessToken   = "refreshed-access-token-integration-333"
		newRefreshToken  = "rotated-refresh-token-integration-444"
		testClientID     = "integration-client-id"
		testClientSecret = "integration-client-secret-zzz"
	)

	// Record both OAuth and WebDAV accounts in SQLite to verify state.db stores zero plaintext secrets.
	if _, err := store.CreateAccount(ctx, state.Account{
		ID:            "acct-oauth-1",
		Provider:      "gdrive",
		DisplayName:   "OAuth Test Account",
		CredentialKey: oauthAcctKey,
	}); err != nil {
		t.Fatalf("CreateAccount(oauth): %v", err)
	}
	if _, err := store.CreateAccount(ctx, state.Account{
		ID:            "acct-dav-1",
		Provider:      "webdav",
		DisplayName:   "WebDAV Test Account",
		CredentialKey: davAcctKey,
	}); err != nil {
		t.Fatalf("CreateAccount(webdav): %v", err)
	}
	if err := vault.Set(davAcctKey, credentials.Credentials{
		WebDAVURL:    "https://dav.example.invalid/files",
		WebDAVVendor: "other",
		WebDAVUser:   "bob",
		WebDAVPass:   davPassword,
	}); err != nil {
		t.Fatalf("vault.Set(webdav): %v", err)
	}

	tokenSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if r.FormValue("grant_type") != "refresh_token" || r.FormValue("refresh_token") != oldRefreshToken {
			http.Error(w, "invalid refresh request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  newAccessToken,
			"refresh_token": newRefreshToken,
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	}))
	defer tokenSrv.Close()

	expiredTokJSON, err := json.Marshal(&oauth2.Token{
		AccessToken:  oldAccessToken,
		RefreshToken: oldRefreshToken,
		TokenType:    "Bearer",
		Expiry:       time.Now().Add(-2 * time.Hour),
	})
	if err != nil {
		t.Fatalf("marshal expired token: %v", err)
	}
	initialCreds := credentials.Credentials{
		TokenJSON:    string(expiredTokJSON),
		ClientID:     testClientID,
		ClientSecret: testClientSecret,
		TokenURL:     tokenSrv.URL + "/token",
	}
	if err := vault.Set(oauthAcctKey, initialCreds); err != nil {
		t.Fatalf("vault.Set(oauth): %v", err)
	}

	cfgValues, err := BuildConfigValues("drive", initialCreds, "", "", "")
	if err != nil {
		t.Fatalf("BuildConfigValues: %v", err)
	}
	cm := NewMemoryConfigMap(cfgValues, func(tokenJSON string) error {
		cur, getErr := vault.Get(oauthAcctKey)
		if getErr != nil {
			return getErr
		}
		cur.TokenJSON = tokenJSON
		return vault.Set(oauthAcctKey, cur)
	})

	oauthCfg := &oauthutil.Config{
		AuthURL:  tokenSrv.URL + "/auth",
		TokenURL: tokenSrv.URL + "/token",
	}
	_, ts, err := oauthutil.NewClientWithBaseClient(ctx, "integration-drive", cm, oauthCfg, tokenSrv.Client())
	if err != nil {
		t.Fatalf("oauthutil.NewClientWithBaseClient: %v", err)
	}
	tok, err := ts.Token()
	if err != nil {
		t.Fatalf("ts.Token refresh failed: %v", err)
	}
	if tok.AccessToken != newAccessToken || tok.RefreshToken != newRefreshToken {
		t.Fatalf("refreshed token = (%q, %q), want (%q, %q)", tok.AccessToken, tok.RefreshToken, newAccessToken, newRefreshToken)
	}
	if err := cm.LastPersistError(); err != nil {
		t.Fatalf("unexpected LastPersistError: %v", err)
	}

	// Reopen Vault from disk and verify new access_token and rotated refresh_token persisted.
	reopened, err := credentials.OpenVault(vaultPath, credentials.NewEnvKeyProvider("INSYNC_ALT_MASTER_KEY", nil))
	if err != nil {
		t.Fatalf("reopen OpenVault: %v", err)
	}
	reloadedCreds, err := reopened.Get(oauthAcctKey)
	if err != nil {
		t.Fatalf("reopened.Get: %v", err)
	}
	var reloadedTok oauth2.Token
	if err := json.Unmarshal([]byte(reloadedCreds.TokenJSON), &reloadedTok); err != nil {
		t.Fatalf("unmarshal reloaded token: %v", err)
	}
	if reloadedTok.AccessToken != newAccessToken {
		t.Fatalf("reloaded access_token = %q, want %q", reloadedTok.AccessToken, newAccessToken)
	}
	if reloadedTok.RefreshToken != newRefreshToken {
		t.Fatalf("reloaded refresh_token = %q, want %q", reloadedTok.RefreshToken, newRefreshToken)
	}

	// Scan raw bytes of credentials.enc, state.db, and state.db-wal (if present) for any plaintext secret.
	secrets := []string{
		oldAccessToken,
		oldRefreshToken,
		newAccessToken,
		newRefreshToken,
		testClientSecret,
		davPassword,
	}
	for _, p := range []string{vaultPath, dbPath, dbPath + "-wal"} {
		raw, readErr := os.ReadFile(p)
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) && strings.HasSuffix(p, "-wal") {
				continue
			}
			t.Fatalf("ReadFile(%q): %v", p, readErr)
		}
		for _, secret := range secrets {
			if bytes.Contains(raw, []byte(secret)) {
				t.Fatalf("file %q contains plaintext secret %q", p, secret)
			}
		}
	}

	assertNoRcloneFilesUnder(t, rcloneConfPath)
}
