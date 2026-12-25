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
	"sync/atomic"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/state"

	rclonefs "github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/hash"
	"golang.org/x/net/webdav"
	"golang.org/x/oauth2"
	"golang.org/x/text/unicode/norm"
)

type webdavTestServer struct {
	server *httptest.Server
	fs     webdav.FileSystem
	user   string
	pass   string

	mu           sync.Mutex
	rangeHeaders []string
	rangeStatus  []int
	dropOnce     bool
	dropped      bool
	dropAtBytes  int
	ignoreRange  bool
	onAfterDrop  func()
}

func newWebDAVTestServer(t *testing.T, user, pass string) *webdavTestServer {
	t.Helper()
	memFS := webdav.NewMemFS()
	dav := &webdav.Handler{
		FileSystem: memFS,
		LockSystem: webdav.NewMemLS(),
	}
	ws := &webdavTestServer{
		fs:   memFS,
		user: user,
		pass: pass,
	}
	ws.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != ws.user || p != ws.pass {
			w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		ws.mu.Lock()
		rng := r.Header.Get("Range")
		shouldDrop := r.Method == http.MethodGet && ws.dropOnce && !ws.dropped && rng == ""
		dropAt := ws.dropAtBytes
		ignoreRange := ws.ignoreRange
		afterDrop := ws.onAfterDrop
		if shouldDrop {
			ws.dropped = true
		}
		if r.Method == http.MethodGet && rng != "" {
			ws.rangeHeaders = append(ws.rangeHeaders, rng)
		}
		ws.mu.Unlock()

		if shouldDrop {
			ws.serveDroppedBody(w, r, dropAt, afterDrop)
			return
		}

		if r.Method == http.MethodGet && rng != "" {
			if ignoreRange {
				r2 := r.Clone(r.Context())
				r2.Header = r.Header.Clone()
				r2.Header.Del("Range")
				rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
				dav.ServeHTTP(rec, r2)
				ws.mu.Lock()
				ws.rangeStatus = append(ws.rangeStatus, rec.status)
				ws.mu.Unlock()
				return
			}
			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			dav.ServeHTTP(rec, r)
			ws.mu.Lock()
			ws.rangeStatus = append(ws.rangeStatus, rec.status)
			ws.mu.Unlock()
			return
		}

		dav.ServeHTTP(w, r)
	}))
	t.Cleanup(ws.server.Close)
	return ws
}

func (ws *webdavTestServer) serveDroppedBody(w http.ResponseWriter, r *http.Request, dropAt int, afterDrop func()) {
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

	if afterDrop != nil {
		afterDrop()
	}
}

func (ws *webdavTestServer) seedFile(ctx context.Context, path string, data []byte) error {
	f, err := ws.fs.OpenFile(ctx, path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func newTestWebDAVStore(t *testing.T, ws *webdavTestServer) (*Manager, backend.RemoteStore, *credentials.Vault, string) {
	t.Helper()
	vault, _, rcloneConfPath := openTestVault(t)
	acct := state.Account{
		ID:            "acct-dav-1",
		Provider:      "webdav",
		DisplayName:   "Test DAV",
		CredentialKey: "cred-dav-1",
	}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		WebDAVURL:    ws.server.URL,
		WebDAVVendor: "other",
		WebDAVUser:   ws.user,
		WebDAVPass:   ws.pass,
	}); err != nil {
		t.Fatalf("vault.Set failed: %v", err)
	}
	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	st, err := mgr.StoreFor(context.Background(), acct, state.Mapping{
		ID:        "map-1",
		AccountID: acct.ID,
	})
	if err != nil {
		t.Fatalf("StoreFor failed: %v", err)
	}
	return mgr, st, vault, rcloneConfPath
}

func TestAdapter_CRUDAndProgress(t *testing.T) {
	ws := newWebDAVTestServer(t, "alice", "secret-pass")
	_, st, _, rcloneConfPath := newTestWebDAVStore(t, ws)
	ctx := context.Background()

	caps := st.Capabilities()
	if caps.SupportsChangeNotify {
		t.Fatalf("SupportsChangeNotify = true, want false")
	}
	if !caps.SupportsServerMove {
		t.Fatalf("SupportsServerMove = false, want true")
	}
	if caps.SupportsHash {
		t.Fatalf("SupportsHash = true, want false")
	}
	if !caps.CaseSensitive {
		t.Fatalf("CaseSensitive = false, want true")
	}

	// Mkdir (and idempotent repeat).
	dirEntry, err := st.Mkdir(ctx, "docs/nested")
	if err != nil {
		t.Fatalf("Mkdir failed: %v", err)
	}
	if !dirEntry.IsDir || dirEntry.RelPath != "docs/nested" {
		t.Fatalf("unexpected Mkdir entry: %+v", dirEntry)
	}
	if _, err := st.Mkdir(ctx, "docs/nested"); err != nil {
		t.Fatalf("repeat Mkdir failed: %v", err)
	}

	// Upload non-empty file and verify progress reaches size.
	payload := bytes.Repeat([]byte("hello-insync-alt-"), 1024)
	var upTicks [][2]int64
	upEntry, err := st.Upload(ctx, "docs/nested/report.bin", bytes.NewReader(payload), int64(len(payload)), time.Now().UTC(), func(written, total int64) {
		upTicks = append(upTicks, [2]int64{written, total})
	})
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if upEntry.RelPath != "docs/nested/report.bin" || upEntry.IsDir || upEntry.Size != int64(len(payload)) {
		t.Fatalf("unexpected Upload entry: %+v", upEntry)
	}
	if len(upTicks) == 0 || upTicks[len(upTicks)-1][0] != int64(len(payload)) || upTicks[len(upTicks)-1][1] != int64(len(payload)) {
		t.Fatalf("unexpected upload progress ticks: %v", upTicks)
	}

	// Upload with NFD name to verify NFC normalization in List.
	nfdName := norm.NFD.String("docs/caf\u00e9.txt")
	nfcName := norm.NFC.String("docs/caf\u00e9.txt")
	if _, err := st.Upload(ctx, nfdName, strings.NewReader("espresso"), 8, time.Now().UTC(), nil); err != nil {
		t.Fatalf("Upload NFD file failed: %v", err)
	}

	// Zero-byte Upload & Download progress(0, 0).
	var zeroUp [][2]int64
	if _, err := st.Upload(ctx, "empty.txt", bytes.NewReader(nil), 0, time.Now().UTC(), func(written, total int64) {
		zeroUp = append(zeroUp, [2]int64{written, total})
	}); err != nil {
		t.Fatalf("zero-byte Upload failed: %v", err)
	}
	if !slices.Equal(zeroUp, [][2]int64{{0, 0}}) {
		t.Fatalf("zero-byte Upload progress = %v, want [[0 0]]", zeroUp)
	}

	var zeroBuf bytes.Buffer
	var zeroDown [][2]int64
	zeroEntry, err := st.Download(ctx, "empty.txt", &zeroBuf, func(written, total int64) {
		zeroDown = append(zeroDown, [2]int64{written, total})
	})
	if err != nil {
		t.Fatalf("zero-byte Download failed: %v", err)
	}
	if zeroBuf.Len() != 0 || zeroEntry.Size != 0 {
		t.Fatalf("unexpected zero-byte Download result: len=%d entry=%+v", zeroBuf.Len(), zeroEntry)
	}
	if !slices.Equal(zeroDown, [][2]int64{{0, 0}}) {
		t.Fatalf("zero-byte Download progress = %v, want [[0 0]]", zeroDown)
	}

	// Stat: file, dir, missing.
	stFile, err := st.Stat(ctx, "docs/nested/report.bin")
	if err != nil {
		t.Fatalf("Stat file failed: %v", err)
	}
	if stFile != upEntry {
		t.Fatalf("Stat file = %+v, want %+v", stFile, upEntry)
	}
	stDir, err := st.Stat(ctx, "docs/nested")
	if err != nil {
		t.Fatalf("Stat dir failed: %v", err)
	}
	if !stDir.IsDir || stDir.RelPath != "docs/nested" {
		t.Fatalf("unexpected Stat dir: %+v", stDir)
	}
	if _, err := st.Stat(ctx, "docs/missing.txt"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("Stat missing err = %v, want ErrNotFound", err)
	}

	// List: nested sorted deterministically with NFC '/' paths.
	listed, err := st.List(ctx, "")
	if err != nil {
		t.Fatalf("List root failed: %v", err)
	}
	wantPaths := []string{"docs", nfcName, "docs/nested", "docs/nested/report.bin", "empty.txt"}
	var gotPaths []string
	var listedReport backend.RemoteEntry
	for _, e := range listed {
		gotPaths = append(gotPaths, e.RelPath)
		if e.RelPath == "docs/nested/report.bin" {
			listedReport = e
		}
	}
	if !slices.Equal(gotPaths, wantPaths) {
		t.Fatalf("List paths = %v, want %v", gotPaths, wantPaths)
	}
	if listedReport != upEntry {
		t.Fatalf("List entry = %+v, Upload entry = %+v", listedReport, upEntry)
	}
	if _, err := st.List(ctx, "does-not-exist"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("List missing dir err = %v, want ErrNotFound", err)
	}

	// Move file & dir preserving contents.
	movedFile, err := st.Move(ctx, "docs/nested/report.bin", "docs/nested/report-moved.bin")
	if err != nil {
		t.Fatalf("Move file failed: %v", err)
	}
	if movedFile.RelPath != "docs/nested/report-moved.bin" || movedFile.Size != int64(len(payload)) {
		t.Fatalf("unexpected moved file entry: %+v", movedFile)
	}
	if _, err := st.Stat(ctx, "docs/nested/report.bin"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("old moved file still exists: err=%v", err)
	}

	movedDir, err := st.Move(ctx, "docs/nested", "archive")
	if err != nil {
		t.Fatalf("Move dir failed: %v", err)
	}
	if !movedDir.IsDir || movedDir.RelPath != "archive" {
		t.Fatalf("unexpected moved dir entry: %+v", movedDir)
	}
	var dlBuf bytes.Buffer
	var dlTicks [][2]int64
	if _, err := st.Download(ctx, "archive/report-moved.bin", &dlBuf, func(written, total int64) {
		dlTicks = append(dlTicks, [2]int64{written, total})
	}); err != nil {
		t.Fatalf("Download moved file failed: %v", err)
	}
	if !bytes.Equal(dlBuf.Bytes(), payload) {
		t.Fatalf("downloaded bytes mismatch after dir move")
	}
	if len(dlTicks) == 0 || dlTicks[len(dlTicks)-1][0] != int64(len(payload)) {
		t.Fatalf("unexpected download progress ticks: %v", dlTicks)
	}

	// Delete file, nested dir, missing.
	if err := st.Delete(ctx, "empty.txt"); err != nil {
		t.Fatalf("Delete file failed: %v", err)
	}
	if err := st.Delete(ctx, "archive"); err != nil {
		t.Fatalf("Delete nested dir failed: %v", err)
	}
	if _, err := st.Stat(ctx, "archive/report-moved.bin"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("file inside deleted dir still exists: err=%v", err)
	}
	if err := st.Delete(ctx, "missing-item"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("Delete missing err = %v, want ErrNotFound", err)
	}

	assertNoRcloneConf(t, rcloneConfPath)
}

func TestAdapter_HashAndETagSemantics(t *testing.T) {
	ws := newWebDAVTestServer(t, "alice", "secret-pass")
	_, st, _, rcloneConfPath := newTestWebDAVStore(t, ws)
	ctx := context.Background()

	data := []byte("deterministic-etag-check")
	up, err := st.Upload(ctx, "item.txt", bytes.NewReader(data), int64(len(data)), time.Now().UTC(), nil)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if up.ContentHash != "" {
		t.Fatalf("WebDAV ContentHash = %q, want empty", up.ContentHash)
	}
	if up.ETag == "" {
		t.Fatalf("expected non-empty deterministic ETag on Upload")
	}

	stEntry, err := st.Stat(ctx, "item.txt")
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}
	if stEntry.ContentHash != "" || stEntry.ETag != up.ETag {
		t.Fatalf("Stat hash/etag = (%q, %q), want (\"\", %q)", stEntry.ContentHash, stEntry.ETag, up.ETag)
	}

	listed, err := st.List(ctx, "")
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(listed) != 1 || listed[0].ContentHash != "" || listed[0].ETag != up.ETag {
		t.Fatalf("List entries = %+v, want single item matching ETag %q with empty ContentHash", listed, up.ETag)
	}

	t.Run("sha256 without invoking Metadata RPC", func(t *testing.T) {
		sha := "ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789"
		fakeObj := &fakeMetaObject{
			remote:  "hashed.bin",
			size:    42,
			modTime: time.Date(2026, 12, 24, 5, 0, 0, 0, time.UTC),
			id:      "obj-id-1",
			hashes:  map[hash.Type]string{hash.SHA256: sha},
			meta:    rclonefs.Metadata{"etag": "meta-etag-99"},
		}
		fake := &fakeHashFs{
			hashes: hash.NewHashSet(hash.SHA256),
			obj:    fakeObj,
		}
		st := &Store{rfs: fake, pollInterval: time.Second}
		if !st.Capabilities().SupportsHash {
			t.Fatalf("expected SupportsHash == true")
		}
		got, err := st.Stat(context.Background(), "hashed.bin")
		if err != nil {
			t.Fatalf("Stat failed: %v", err)
		}
		if got.ContentHash != strings.ToLower(sha) {
			t.Fatalf("ContentHash = %q, want %q", got.ContentHash, strings.ToLower(sha))
		}
		wantETag := "sha256:" + strings.ToLower(sha)
		if got.ETag != wantETag {
			t.Fatalf("ETag = %q, want %q", got.ETag, wantETag)
		}
		if got.RemoteID != "obj-id-1" {
			t.Fatalf("RemoteID = %q, want %q", got.RemoteID, "obj-id-1")
		}
		if fakeObj.metaCalls != 0 {
			t.Fatalf("expected Metadata() not to be called (avoid N+1 RPCs), got %d calls", fakeObj.metaCalls)
		}

		// Without SHA256, fall back to "<hashType>:<hash>" (MD5).
		fakeObj.meta = nil
		fakeObj.hashes = map[hash.Type]string{hash.MD5: "0123456789abcdef0123456789abcdef"}
		fake.hashes = hash.NewHashSet(hash.MD5)
		if st.Capabilities().SupportsHash {
			t.Fatalf("expected SupportsHash == false for MD5-only remote")
		}
		gotMD5, err := st.Stat(context.Background(), "hashed.bin")
		if err != nil {
			t.Fatalf("Stat MD5 failed: %v", err)
		}
		if gotMD5.ContentHash != "" {
			t.Fatalf("MD5-only ContentHash = %q, want empty", gotMD5.ContentHash)
		}
		if gotMD5.ETag != "md5:0123456789abcdef0123456789abcdef" {
			t.Fatalf("MD5-only ETag = %q, want %q", gotMD5.ETag, "md5:0123456789abcdef0123456789abcdef")
		}
		if fakeObj.metaCalls != 0 {
			t.Fatalf("expected Metadata() not to be called for MD5-only remote, got %d calls", fakeObj.metaCalls)
		}
	})

	assertNoRcloneConf(t, rcloneConfPath)
}

type fakeHashFs struct {
	hashes hash.Set
	obj    rclonefs.Object
}

func (f *fakeHashFs) Name() string               { return "fakehash" }
func (f *fakeHashFs) Root() string               { return "" }
func (f *fakeHashFs) String() string             { return "fakehash:" }
func (f *fakeHashFs) Precision() time.Duration   { return time.Second }
func (f *fakeHashFs) Hashes() hash.Set           { return f.hashes }
func (f *fakeHashFs) Features() *rclonefs.Features { return &rclonefs.Features{} }
func (f *fakeHashFs) List(context.Context, string) (rclonefs.DirEntries, error) {
	return rclonefs.DirEntries{f.obj}, nil
}
func (f *fakeHashFs) NewObject(context.Context, string) (rclonefs.Object, error) {
	return f.obj, nil
}
func (f *fakeHashFs) Put(context.Context, io.Reader, rclonefs.ObjectInfo, ...rclonefs.OpenOption) (rclonefs.Object, error) {
	return nil, errors.New("not implemented")
}
func (f *fakeHashFs) Mkdir(context.Context, string) error { return nil }
func (f *fakeHashFs) Rmdir(context.Context, string) error { return nil }

type fakeMetaObject struct {
	remote    string
	size      int64
	modTime   time.Time
	id        string
	hashes    map[hash.Type]string
	meta      rclonefs.Metadata
	metaCalls int
}

func (o *fakeMetaObject) Fs() rclonefs.Info                { return rclonefs.Unknown }
func (o *fakeMetaObject) String() string                   { return o.remote }
func (o *fakeMetaObject) Remote() string                   { return o.remote }
func (o *fakeMetaObject) ModTime(context.Context) time.Time { return o.modTime }
func (o *fakeMetaObject) Size() int64                      { return o.size }
func (o *fakeMetaObject) Storable() bool                   { return true }
func (o *fakeMetaObject) ID() string                       { return o.id }
func (o *fakeMetaObject) Hash(_ context.Context, ty hash.Type) (string, error) {
	h, ok := o.hashes[ty]
	if !ok {
		return "", hash.ErrUnsupported
	}
	return h, nil
}
func (o *fakeMetaObject) Metadata(context.Context) (rclonefs.Metadata, error) {
	o.metaCalls++
	return o.meta, nil
}
func (o *fakeMetaObject) SetModTime(context.Context, time.Time) error { return nil }
func (o *fakeMetaObject) Open(context.Context, ...rclonefs.OpenOption) (io.ReadCloser, error) {
	return nil, errors.New("not implemented")
}
func (o *fakeMetaObject) Update(context.Context, io.Reader, rclonefs.ObjectInfo, ...rclonefs.OpenOption) error {
	return errors.New("not implemented")
}
func (o *fakeMetaObject) Remove(context.Context) error { return nil }

func TestAdapter_DownloadRangeResumeAndDrift(t *testing.T) {
	const fileSize = 256 * 1024
	const dropAt = 64 * 1024
	content := make([]byte, fileSize)
	for i := range content {
		content[i] = byte((i*31 + 17) % 251)
	}
	wantSum := sha256.Sum256(content)
	wantHex := hex.EncodeToString(wantSum[:])

	t.Run("resumes with Range 206 and matches SHA-256", func(t *testing.T) {
		ws := newWebDAVTestServer(t, "alice", "secret-pass")
		_, st, _, rcloneConfPath := newTestWebDAVStore(t, ws)
		ctx := context.Background()

		if _, err := st.Upload(ctx, "big.bin", bytes.NewReader(content), int64(len(content)), time.Now().UTC(), nil); err != nil {
			t.Fatalf("Upload failed: %v", err)
		}

		ws.mu.Lock()
		ws.dropOnce = true
		ws.dropAtBytes = dropAt
		ws.mu.Unlock()

		var buf bytes.Buffer
		var lastWritten int64
		_, err := st.Download(ctx, "big.bin", &buf, func(written, total int64) {
			if written < lastWritten {
				t.Errorf("progress moved backwards: %d -> %d", lastWritten, written)
			}
			lastWritten = written
		})
		if err != nil {
			t.Fatalf("Download failed: %v", err)
		}
		if buf.Len() != fileSize {
			t.Fatalf("downloaded len = %d, want %d", buf.Len(), fileSize)
		}
		gotSum := sha256.Sum256(buf.Bytes())
		if gotHex := hex.EncodeToString(gotSum[:]); gotHex != wantHex {
			t.Fatalf("downloaded sha256 = %s, want %s", gotHex, wantHex)
		}
		if lastWritten != fileSize {
			t.Fatalf("final progress written = %d, want %d", lastWritten, fileSize)
		}

		ws.mu.Lock()
		ranges := slices.Clone(ws.rangeHeaders)
		statuses := slices.Clone(ws.rangeStatus)
		ws.mu.Unlock()
		wantRange := fmt.Sprintf("bytes=%d-%d", dropAt, fileSize-1)
		if !slices.Equal(ranges, []string{wantRange}) {
			t.Fatalf("Range headers = %v, want [%s]", ranges, wantRange)
		}
		if !slices.Equal(statuses, []int{http.StatusPartialContent}) {
			t.Fatalf("Range statuses = %v, want [206]", statuses)
		}
		assertNoRcloneConf(t, rcloneConfPath)
	})

	t.Run("returns ErrTransient when server ignores Range with 200", func(t *testing.T) {
		ws := newWebDAVTestServer(t, "alice", "secret-pass")
		_, st, _, rcloneConfPath := newTestWebDAVStore(t, ws)
		ctx := context.Background()

		if _, err := st.Upload(ctx, "big.bin", bytes.NewReader(content), int64(len(content)), time.Now().UTC(), nil); err != nil {
			t.Fatalf("Upload failed: %v", err)
		}

		ws.mu.Lock()
		ws.dropOnce = true
		ws.dropAtBytes = dropAt
		ws.ignoreRange = true
		ws.mu.Unlock()

		var buf bytes.Buffer
		_, err := st.Download(ctx, "big.bin", &buf, nil)
		if !errors.Is(err, backend.ErrTransient) {
			t.Fatalf("Download err = %v, want ErrTransient", err)
		}
		assertNoRcloneConf(t, rcloneConfPath)
	})

	t.Run("returns ErrTransient when file drifts before resume", func(t *testing.T) {
		ws := newWebDAVTestServer(t, "alice", "secret-pass")
		_, st, _, rcloneConfPath := newTestWebDAVStore(t, ws)
		ctx := context.Background()

		if _, err := st.Upload(ctx, "big.bin", bytes.NewReader(content), int64(len(content)), time.Now().UTC(), nil); err != nil {
			t.Fatalf("Upload failed: %v", err)
		}

		mutated := append(bytes.Clone(content), []byte("drifted-version")...)
		ws.mu.Lock()
		ws.dropOnce = true
		ws.dropAtBytes = dropAt
		ws.onAfterDrop = func() {
			if err := ws.seedFile(context.Background(), "/big.bin", mutated); err != nil {
				t.Errorf("seed mutated file failed: %v", err)
			}
		}
		ws.mu.Unlock()

		var buf bytes.Buffer
		_, err := st.Download(ctx, "big.bin", &buf, nil)
		if !errors.Is(err, backend.ErrTransient) {
			t.Fatalf("Download err = %v, want ErrTransient", err)
		}
		assertNoRcloneConf(t, rcloneConfPath)
	})
}

func TestManager_CacheByAccountAndRemoteDriveID(t *testing.T) {
	ws := newWebDAVTestServer(t, "alice", "secret-pass")
	vault, _, rcloneConfPath := openTestVault(t)
	ctx := context.Background()

	acct := state.Account{
		ID:            "acct-cache-1",
		Provider:      "webdav",
		CredentialKey: "cred-cache-1",
	}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		WebDAVURL:    ws.server.URL,
		WebDAVVendor: "other",
		WebDAVUser:   ws.user,
		WebDAVPass:   ws.pass,
	}); err != nil {
		t.Fatalf("vault.Set failed: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}

	m1 := state.Mapping{ID: "m1", AccountID: acct.ID, RemoteDriveID: ""}
	m2 := state.Mapping{ID: "m2", AccountID: acct.ID, RemoteDriveID: ""}
	m3 := state.Mapping{ID: "m3", AccountID: acct.ID, RemoteDriveID: "drive-2"}
	m4 := state.Mapping{ID: "m4", AccountID: acct.ID, RemoteDriveID: "drive-2", RemoteDriveType: "team_drive"}
	m5 := state.Mapping{ID: "m5", AccountID: acct.ID, RemoteDriveID: "drive-2", RemoteDriveType: "team_drive", RemoteRootID: "root-a"}
	m6 := state.Mapping{ID: "m6", AccountID: acct.ID, RemoteDriveID: "drive-2", RemoteDriveType: "team_drive", RemoteRootID: "root-b"}

	s1, err := mgr.StoreFor(ctx, acct, m1)
	if err != nil {
		t.Fatalf("StoreFor(m1) failed: %v", err)
	}
	s2, err := mgr.StoreFor(ctx, acct, m2)
	if err != nil {
		t.Fatalf("StoreFor(m2) failed: %v", err)
	}
	if s1 != s2 {
		t.Fatalf("expected identical cached RemoteStore for same cache key")
	}

	s3, err := mgr.StoreFor(ctx, acct, m3)
	if err != nil {
		t.Fatalf("StoreFor(m3) failed: %v", err)
	}
	if s1 == s3 {
		t.Fatalf("expected distinct RemoteStore for different remoteDriveID")
	}

	s4Type, err := mgr.StoreFor(ctx, acct, m4)
	if err != nil {
		t.Fatalf("StoreFor(m4) failed: %v", err)
	}
	if s4Type == s3 {
		t.Fatalf("expected distinct RemoteStore for different remoteDriveType")
	}

	s5RootA, err := mgr.StoreFor(ctx, acct, m5)
	if err != nil {
		t.Fatalf("StoreFor(m5) failed: %v", err)
	}
	s6RootB, err := mgr.StoreFor(ctx, acct, m6)
	if err != nil {
		t.Fatalf("StoreFor(m6) failed: %v", err)
	}
	if s5RootA == s4Type || s5RootA == s6RootB {
		t.Fatalf("expected distinct RemoteStore instances for different remoteRootID values")
	}

	// StoreFactory returns the same cached instance via backend.RemoteStore.
	factory := mgr.StoreFactory()
	rs, err := factory(ctx, acct, m1)
	if err != nil {
		t.Fatalf("StoreFactory failed: %v", err)
	}
	if rs != s1 {
		t.Fatalf("StoreFactory did not return cached RemoteStore")
	}

	// Invalidate(accountID, "drive-2") clears all cache keys matching (accountID, "drive-2")
	// regardless of RemoteDriveType/RemoteRootID, while keeping (accountID, "") cached.
	mgr.Invalidate(acct.ID, "drive-2")
	s1Still, err := mgr.StoreFor(ctx, acct, m1)
	if err != nil {
		t.Fatalf("StoreFor(m1 after selective invalidate) failed: %v", err)
	}
	if s1Still != s1 {
		t.Fatalf("expected (accountID, \"\") to remain cached after Invalidate(acct, \"drive-2\")")
	}
	s3Fresh, err := mgr.StoreFor(ctx, acct, m3)
	if err != nil {
		t.Fatalf("StoreFor(m3 after invalidate) failed: %v", err)
	}
	s5Fresh, err := mgr.StoreFor(ctx, acct, m5)
	if err != nil {
		t.Fatalf("StoreFor(m5 after invalidate) failed: %v", err)
	}
	if s3Fresh == s3 || s5Fresh == s5RootA {
		t.Fatalf("expected Invalidate(accountID, \"drive-2\") to clear all driveType/rootID variants")
	}

	mgr.InvalidateAccount(acct.ID)

	s4, err := mgr.StoreFor(ctx, acct, m1)
	if err != nil {
		t.Fatalf("StoreFor(m1 after invalidate) failed: %v", err)
	}
	s5, err := mgr.StoreFor(ctx, acct, m3)
	if err != nil {
		t.Fatalf("StoreFor(m3 after invalidate) failed: %v", err)
	}
	if s4 == s1 {
		t.Fatalf("expected fresh RemoteStore for (accountID, \"\") after InvalidateAccount")
	}
	if s5 == s3Fresh {
		t.Fatalf("expected fresh RemoteStore for (accountID, \"drive-2\") after InvalidateAccount")
	}

	// Verify no rclone.conf created anywhere under the isolated config dir.
	cfgRoot := filepath.Dir(rcloneConfPath)
	if err := filepath.WalkDir(cfgRoot, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() && strings.Contains(strings.ToLower(d.Name()), "rclone") {
			return fmt.Errorf("unexpected rclone config file created: %s", path)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

type fakeNotifyFs struct {
	notifyFn func(string, rclonefs.EntryType)
	started  chan struct{}
	canceled chan struct{}
}

func (f *fakeNotifyFs) Name() string               { return "fakenotify" }
func (f *fakeNotifyFs) Root() string               { return "" }
func (f *fakeNotifyFs) String() string             { return "fakenotify:" }
func (f *fakeNotifyFs) Precision() time.Duration   { return time.Second }
func (f *fakeNotifyFs) Hashes() hash.Set           { return hash.Set(hash.None) }
func (f *fakeNotifyFs) Features() *rclonefs.Features {
	return &rclonefs.Features{
		ChangeNotify: func(ctx context.Context, fn func(string, rclonefs.EntryType), _ <-chan time.Duration) {
			f.notifyFn = fn
			close(f.started)
			go func() {
				<-ctx.Done()
				close(f.canceled)
			}()
		},
	}
}
func (f *fakeNotifyFs) List(context.Context, string) (rclonefs.DirEntries, error) { return nil, nil }
func (f *fakeNotifyFs) NewObject(context.Context, string) (rclonefs.Object, error) {
	return nil, rclonefs.ErrorObjectNotFound
}
func (f *fakeNotifyFs) Put(context.Context, io.Reader, rclonefs.ObjectInfo, ...rclonefs.OpenOption) (rclonefs.Object, error) {
	return nil, errors.New("not implemented")
}
func (f *fakeNotifyFs) Mkdir(context.Context, string) error { return nil }
func (f *fakeNotifyFs) Rmdir(context.Context, string) error { return nil }

func TestAdapter_WatchChangesBridge(t *testing.T) {
	// WebDAV does not support ChangeNotify and must return an explicit error.
	ws := newWebDAVTestServer(t, "alice", "secret-pass")
	_, davStore, _, rcloneConfPath := newTestWebDAVStore(t, ws)
	if davStore.Capabilities().SupportsChangeNotify {
		t.Fatalf("expected WebDAV SupportsChangeNotify == false")
	}
	if _, err := davStore.WatchChanges(context.Background()); err == nil {
		t.Fatalf("expected explicit error from WebDAV WatchChanges")
	}

	fake := &fakeNotifyFs{started: make(chan struct{}), canceled: make(chan struct{})}
	st := &Store{
		rfs:          fake,
		pollInterval: 100 * time.Millisecond,
	}
	if !st.Capabilities().SupportsChangeNotify {
		t.Fatalf("expected fake SupportsChangeNotify == true")
	}

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := st.WatchChanges(ctx)
	if err != nil {
		t.Fatalf("WatchChanges failed: %v", err)
	}
	<-fake.started

	nfdPath := `dir\` + norm.NFD.String("caf\u00e9.txt")
	wantFilePath := "dir/" + norm.NFC.String("caf\u00e9.txt")
	fake.notifyFn(nfdPath, rclonefs.EntryObject)
	fake.notifyFn("folder/sub", rclonefs.EntryDirectory)

	ev1 := <-ch
	if ev1.RelPath != wantFilePath || ev1.IsDir {
		t.Fatalf("ev1 = %+v, want {RelPath:%q IsDir:false}", ev1, wantFilePath)
	}
	ev2 := <-ch
	if ev2.RelPath != "folder/sub" || !ev2.IsDir {
		t.Fatalf("ev2 = %+v, want {RelPath:\"folder/sub\" IsDir:true}", ev2)
	}

	cancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatalf("expected WatchChanges channel to close on ctx cancel")
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for WatchChanges channel to close")
	}

	select {
	case <-fake.canceled:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for fake ChangeNotify context cancel")
	}

	// Late callback invocation after cancellation must not panic.
	fake.notifyFn("after/cancel.txt", rclonefs.EntryObject)

	assertNoRcloneConf(t, rcloneConfPath)
}

type fakeCredentialStore struct {
	mu      sync.Mutex
	entries map[string]credentials.Credentials
	inRMW   atomic.Int32
	overlap atomic.Bool
	onGet   func()
}

func (f *fakeCredentialStore) Get(key string) (credentials.Credentials, error) {
	if f.inRMW.Add(1) > 1 {
		f.overlap.Store(true)
	}
	if f.onGet != nil {
		f.onGet()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	creds, ok := f.entries[key]
	if !ok {
		return credentials.Credentials{}, credentials.ErrNotFound
	}
	return creds, nil
}

func (f *fakeCredentialStore) Set(key string, creds credentials.Credentials) error {
	defer f.inRMW.Add(-1)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[key] = creds
	return nil
}

func (f *fakeCredentialStore) Delete(key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.entries, key)
	return nil
}

func (f *fakeCredentialStore) ListKeys() ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := make([]string, 0, len(f.entries))
	for k := range f.entries {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys, nil
}

func TestManager_ConcurrentTokenUpdateSerialized(t *testing.T) {
	ws := newWebDAVTestServer(t, "alice", "secret-pass")
	const credKey = "cred-shared"
	fakeCreds := &fakeCredentialStore{
		entries: map[string]credentials.Credentials{
			credKey: {
				TokenJSON:    `{"access_token":"t0"}`,
				ClientID:     "shared-cid",
				ClientSecret: "shared-secret",
				Region:       "global",
				WebDAVURL:    ws.server.URL,
				WebDAVVendor: "other",
				WebDAVUser:   ws.user,
				WebDAVPass:   ws.pass,
			},
		},
		onGet: func() {
			time.Sleep(15 * time.Millisecond)
		},
	}
	// Initial StoreFor Get calls Get without Set; reset inRMW before concurrent RMW check.
	mgr, err := NewManager(ManagerOptions{Credentials: fakeCreds})
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	acct := state.Account{
		ID:            "acct-shared",
		Provider:      "webdav",
		CredentialKey: credKey,
	}
	s1, err := mgr.StoreFor(context.Background(), acct, state.Mapping{ID: "m1", AccountID: acct.ID, RemoteDriveID: "d1"})
	if err != nil {
		t.Fatalf("StoreFor(d1) failed: %v", err)
	}
	s2, err := mgr.StoreFor(context.Background(), acct, state.Mapping{ID: "m2", AccountID: acct.ID, RemoteDriveID: "d2"})
	if err != nil {
		t.Fatalf("StoreFor(d2) failed: %v", err)
	}
	if s1 == s2 {
		t.Fatalf("expected distinct cached stores for different remoteDriveIDs sharing credKey")
	}

	fakeCreds.inRMW.Store(0)
	fakeCreds.overlap.Store(false)

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		tok := fmt.Sprintf(`{"access_token":"tok-%d"}`, i)
		go func() {
			defer wg.Done()
			<-start
			if err := mgr.persistTokenUpdate(credKey, tok); err != nil {
				errs <- err
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("persistTokenUpdate error: %v", err)
	}
	if fakeCreds.overlap.Load() {
		t.Fatalf("concurrent persistTokenUpdate calls overlapped in Get->Set cycle")
	}
	got := fakeCreds.entries[credKey]
	if got.ClientID != "shared-cid" || got.ClientSecret != "shared-secret" || got.Region != "global" {
		t.Fatalf("non-token credential metadata lost: %+v", got)
	}
	if !strings.HasPrefix(got.TokenJSON, `{"access_token":"tok-`) {
		t.Fatalf("unexpected final TokenJSON: %q", got.TokenJSON)
	}
}

func TestStore_OpCtxSetsLowLevelRetries(t *testing.T) {
	var gotRetries []int
	record := func(ctx context.Context) {
		gotRetries = append(gotRetries, rclonefs.GetConfig(ctx).LowLevelRetries)
	}
	fake := &fakeDirOpsFs{
		newObjErr: rclonefs.ErrorObjectNotFound,
		listFn: func(ctx context.Context, _ string) (rclonefs.DirEntries, error) {
			record(ctx)
			return nil, nil
		},
		onCtx: record,
	}
	st := &Store{rfs: fake, lowLevelRetries: 1, pollInterval: time.Second}

	// Sanity check plain context.Background() uses global default (> 1).
	if def := rclonefs.GetConfig(context.Background()).LowLevelRetries; def == 1 {
		t.Fatalf("expected global default LowLevelRetries != 1, got %d", def)
	}

	plain := context.Background()
	_, _ = st.List(plain, "")
	_, _ = st.Stat(plain, "missing.txt")
	_, _ = st.Upload(plain, "file.txt", strings.NewReader("hi"), 2, time.Now(), nil)
	_, _ = st.Download(plain, "missing.txt", io.Discard, nil)
	_, _ = st.Move(plain, "a.txt", "b.txt")
	_, _ = st.Mkdir(plain, "dir")
	_ = st.Delete(plain, "missing.txt")
	ctx, cancel := context.WithCancel(plain)
	cancel()
	_, _ = st.WatchChanges(ctx)

	if len(gotRetries) < 8 {
		t.Fatalf("expected >= 8 ctx observations, got %d: %v", len(gotRetries), gotRetries)
	}
	for i, r := range gotRetries {
		if r != 1 {
			t.Fatalf("call %d LowLevelRetries = %d, want 1 (all=%v)", i, r, gotRetries)
		}
	}
}

type fakeDirOpsFs struct {
	newObjErr     error
	listFn        func(ctx context.Context, dir string) (rclonefs.DirEntries, error)
	onCtx         func(ctx context.Context)
	movedSrc      string
	movedDst      string
	purgedDir     string
	dirMoveResult error
}

func (f *fakeDirOpsFs) Name() string             { return "fakedirops" }
func (f *fakeDirOpsFs) Root() string             { return "" }
func (f *fakeDirOpsFs) String() string           { return "fakedirops:" }
func (f *fakeDirOpsFs) Precision() time.Duration { return time.Second }
func (f *fakeDirOpsFs) Hashes() hash.Set         { return hash.Set(hash.None) }
func (f *fakeDirOpsFs) Features() *rclonefs.Features {
	return &rclonefs.Features{
		DirMove: func(ctx context.Context, _ rclonefs.Fs, srcRemote, dstRemote string) error {
			if f.onCtx != nil {
				f.onCtx(ctx)
			}
			f.movedSrc = srcRemote
			f.movedDst = dstRemote
			return f.dirMoveResult
		},
		Purge: func(ctx context.Context, dir string) error {
			if f.onCtx != nil {
				f.onCtx(ctx)
			}
			f.purgedDir = dir
			return nil
		},
		ChangeNotify: func(ctx context.Context, _ func(string, rclonefs.EntryType), _ <-chan time.Duration) {
			if f.onCtx != nil {
				f.onCtx(ctx)
			}
		},
	}
}
func (f *fakeDirOpsFs) List(ctx context.Context, dir string) (rclonefs.DirEntries, error) {
	return f.listFn(ctx, dir)
}
func (f *fakeDirOpsFs) NewObject(ctx context.Context, _ string) (rclonefs.Object, error) {
	if f.onCtx != nil {
		f.onCtx(ctx)
	}
	return nil, f.newObjErr
}
func (f *fakeDirOpsFs) Put(ctx context.Context, _ io.Reader, _ rclonefs.ObjectInfo, _ ...rclonefs.OpenOption) (rclonefs.Object, error) {
	if f.onCtx != nil {
		f.onCtx(ctx)
	}
	return nil, errors.New("not implemented")
}
func (f *fakeDirOpsFs) Mkdir(ctx context.Context, _ string) error {
	if f.onCtx != nil {
		f.onCtx(ctx)
	}
	return nil
}
func (f *fakeDirOpsFs) Rmdir(ctx context.Context, _ string) error {
	if f.onCtx != nil {
		f.onCtx(ctx)
	}
	return nil
}

func TestAdapter_StatPropagatesParentListError(t *testing.T) {
	fake := &fakeDirOpsFs{
		newObjErr: rclonefs.ErrorIsDir,
		listFn: func(context.Context, string) (rclonefs.DirEntries, error) {
			return nil, io.ErrUnexpectedEOF
		},
	}
	st := &Store{rfs: fake, pollInterval: time.Second}
	if _, err := st.Stat(context.Background(), "docs/sub"); !errors.Is(err, backend.ErrTransient) {
		t.Fatalf("Stat err = %v, want ErrTransient", err)
	}
}

func TestAdapter_MoveAndDeleteUseRawDirRemote(t *testing.T) {
	nfdDir := norm.NFD.String("caf\u00e9")
	nfcDir := norm.NFC.String("caf\u00e9")
	modTime := time.Date(2026, 12, 24, 5, 0, 0, 0, time.UTC)

	fake := &fakeDirOpsFs{
		newObjErr: rclonefs.ErrorObjectNotFound,
		listFn: func(_ context.Context, dir string) (rclonefs.DirEntries, error) {
			if dir != "" {
				return nil, rclonefs.ErrorDirNotFound
			}
			return rclonefs.DirEntries{
				rclonefs.NewDir(nfdDir, modTime),
				rclonefs.NewDir("moved", modTime),
			}, nil
		},
	}
	st := &Store{rfs: fake, pollInterval: time.Second}

	moved, err := st.Move(context.Background(), nfcDir, "moved")
	if err != nil {
		t.Fatalf("Move failed: %v", err)
	}
	if fake.movedSrc != nfdDir || fake.movedDst != "moved" {
		t.Fatalf("DirMove called with (%q, %q), want (%q, %q)", fake.movedSrc, fake.movedDst, nfdDir, "moved")
	}
	if !moved.IsDir || moved.RelPath != "moved" {
		t.Fatalf("unexpected moved entry: %+v", moved)
	}

	if err := st.Delete(context.Background(), nfcDir); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if fake.purgedDir != nfdDir {
		t.Fatalf("Purge called with %q, want %q", fake.purgedDir, nfdDir)
	}
}

func TestStore_ListDir_NonRecursive(t *testing.T) {
	modTime := time.Date(2026, 12, 24, 5, 0, 0, 0, time.UTC)
	var listedDirs []string
	fake := &fakeDirOpsFs{
		listFn: func(_ context.Context, dir string) (rclonefs.DirEntries, error) {
			listedDirs = append(listedDirs, dir)
			if dir != "" {
				return rclonefs.DirEntries{
					&fakeMetaObject{remote: dir + "/nested.txt", size: 10, modTime: modTime, id: "nested-1"},
				}, nil
			}
			return rclonefs.DirEntries{
				rclonefs.NewDir("sub", modTime),
				&fakeMetaObject{remote: "top.txt", size: 5, modTime: modTime, id: "top-1"},
			}, nil
		},
	}
	st := &Store{rfs: fake, pollInterval: time.Second}

	got, err := st.ListDir(context.Background(), "")
	if err != nil {
		t.Fatalf("ListDir failed: %v", err)
	}
	if !slices.Equal(listedDirs, []string{""}) {
		t.Fatalf("ListDir invoked rfs.List on %v, want single call [\"\"]", listedDirs)
	}
	var gotPaths []string
	for _, e := range got {
		gotPaths = append(gotPaths, e.RelPath)
	}
	if !slices.Equal(gotPaths, []string{"sub", "top.txt"}) {
		t.Fatalf("ListDir paths = %v, want [sub top.txt]", gotPaths)
	}
}

func TestManager_OneDrivePrimaryDriveAutoDiscovery(t *testing.T) {
	vault, _, rcloneConfPath := openTestVault(t)
	ctx := context.Background()

	var meDriveCalls atomic.Int32
	var rootCalls atomic.Int32
	var childrenCalls atomic.Int32
	odSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if auth := r.Header.Get("Authorization"); auth != "Bearer od-access-token" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1.0/me/drive":
			meDriveCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":        "discovered-drive-123",
				"driveType": "personal",
			})
		case "/v1.0/drives/discovered-drive-123/root":
			rootCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":   "root-folder-1",
				"name": "root",
				"folder": map[string]any{
					"childCount": 1,
				},
			})
		case "/v1.0/drives/discovered-drive-123/items/root-folder-1/children":
			childrenCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"value": []map[string]any{{
					"id":   "file-1",
					"name": "hello.txt",
					"size": 5,
					"file": map[string]any{},
				}},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer odSrv.Close()

	tokJSON, err := json.Marshal(&oauth2.Token{
		AccessToken:  "od-access-token",
		RefreshToken: "od-refresh-token",
		TokenType:    "Bearer",
		Expiry:       time.Now().Add(time.Hour),
	})
	if err != nil {
		t.Fatalf("marshal token: %v", err)
	}

	acct := state.Account{
		ID:            "acct-od-1",
		Provider:      "onedrive",
		DisplayName:   "OneDrive Test",
		CredentialKey: "cred-od-1",
	}
	if err := vault.Set(acct.CredentialKey, credentials.Credentials{
		TokenJSON: string(tokJSON),
		Region:    "global",
		Extra: map[string]string{
			"tenant_url":         odSrv.URL,
			"tenant_api_version": "v1.0",
		},
	}); err != nil {
		t.Fatalf("vault.Set: %v", err)
	}

	mgr, err := NewManager(ManagerOptions{Credentials: vault})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	mgr.oneDriveGraphBase = func(string) string { return odSrv.URL }
	mgr.oneDriveHTTPClient = odSrv.Client()

	st, err := mgr.StoreFor(ctx, acct, state.Mapping{
		ID:        "map-od-1",
		AccountID: acct.ID,
	})
	if err != nil {
		t.Fatalf("StoreFor(onedrive) failed: %v", err)
	}

	entries, err := st.(backend.DirLister).ListDir(ctx, "")
	if err != nil {
		t.Fatalf("ListDir failed: %v", err)
	}
	if len(entries) != 1 || entries[0].RelPath != "hello.txt" {
		t.Fatalf("unexpected OneDrive entries: %+v", entries)
	}
	if meDriveCalls.Load() != 1 {
		t.Fatalf("expected 1 /v1.0/me/drive call, got %d", meDriveCalls.Load())
	}
	if rootCalls.Load() == 0 || childrenCalls.Load() == 0 {
		t.Fatalf("expected root and children Graph calls, got root=%d children=%d", rootCalls.Load(), childrenCalls.Load())
	}

	persisted, err := vault.Get(acct.CredentialKey)
	if err != nil {
		t.Fatalf("vault.Get: %v", err)
	}
	if persisted.DriveID != "discovered-drive-123" || persisted.DriveType != "personal" {
		t.Fatalf("expected DriveID/DriveType persisted in vault, got %q / %q", persisted.DriveID, persisted.DriveType)
	}

	// Second StoreFor after cache invalidation uses persisted DriveID/DriveType without calling /me/drive again.
	mgr.InvalidateAccount(acct.ID)
	if _, err := mgr.StoreFor(ctx, acct, state.Mapping{
		ID:        "map-od-1",
		AccountID: acct.ID,
	}); err != nil {
		t.Fatalf("second StoreFor(onedrive) failed: %v", err)
	}
	if meDriveCalls.Load() != 1 {
		t.Fatalf("expected /v1.0/me/drive NOT to be called again when DriveID/DriveType are persisted, got %d", meDriveCalls.Load())
	}

	assertNoRcloneConf(t, rcloneConfPath)
}

type fakeListRandDirTimeFs struct {
	fakeDirOpsFs
	listRFn        func(ctx context.Context, dir string, callback rclonefs.ListRCallback) error
	dirSetModTime  func(ctx context.Context, dir string, modTime time.Time) error
	listCalls      int
	listRCalls     int
}

func (f *fakeListRandDirTimeFs) Features() *rclonefs.Features {
	feats := f.fakeDirOpsFs.Features()
	feats.ListR = func(ctx context.Context, dir string, callback rclonefs.ListRCallback) error {
		f.listRCalls++
		return f.listRFn(ctx, dir, callback)
	}
	if f.dirSetModTime != nil {
		feats.DirSetModTime = f.dirSetModTime
	}
	return feats
}

func (f *fakeListRandDirTimeFs) List(ctx context.Context, dir string) (rclonefs.DirEntries, error) {
	f.listCalls++
	if f.listFn != nil {
		return f.listFn(ctx, dir)
	}
	return nil, nil
}

func TestAdapter_ListUsesListRAndDeduplicates(t *testing.T) {
	modTime := time.Date(2017, 5, 6, 7, 8, 9, 0, time.UTC)

	t.Run("prefers ListR, excludes root, deduplicates, and sorts", func(t *testing.T) {
		fake := &fakeListRandDirTimeFs{
			listRFn: func(_ context.Context, dir string, cb rclonefs.ListRCallback) error {
				if dir != "scripts" {
					t.Fatalf("ListR dir = %q, want scripts", dir)
				}
				if err := cb(rclonefs.DirEntries{
					rclonefs.NewDir("scripts", modTime), // self root should be skipped
					&fakeMetaObject{remote: "scripts/b.txt", size: 2, modTime: modTime, id: "id-b"},
					rclonefs.NewDir("scripts/sub", modTime),
				}); err != nil {
					return err
				}
				return cb(rclonefs.DirEntries{
					&fakeMetaObject{remote: "scripts/a.txt", size: 1, modTime: modTime, id: "id-a"},
					&fakeMetaObject{remote: "scripts/b.txt", size: 2, modTime: modTime, id: "id-b"}, // duplicate
				})
			},
		}
		st := &Store{rfs: fake, pollInterval: time.Second}
		got, err := st.List(context.Background(), "scripts")
		if err != nil {
			t.Fatalf("List failed: %v", err)
		}
		if fake.listCalls != 0 {
			t.Fatalf("expected List() not to be called when ListR is supported, got %d", fake.listCalls)
		}
		if fake.listRCalls != 1 {
			t.Fatalf("expected 1 ListR call, got %d", fake.listRCalls)
		}
		var paths []string
		for _, e := range got {
			paths = append(paths, e.RelPath)
		}
		want := []string{"scripts/a.txt", "scripts/b.txt", "scripts/sub"}
		if !slices.Equal(paths, want) {
			t.Fatalf("List paths = %v, want %v", paths, want)
		}
	})

	t.Run("maps ErrorDirNotFound to backend.ErrNotFound", func(t *testing.T) {
		fake := &fakeListRandDirTimeFs{
			listRFn: func(context.Context, string, rclonefs.ListRCallback) error {
				return rclonefs.ErrorDirNotFound
			},
		}
		st := &Store{rfs: fake, pollInterval: time.Second}
		if _, err := st.List(context.Background(), "missing"); !errors.Is(err, backend.ErrNotFound) {
			t.Fatalf("List err = %v, want backend.ErrNotFound", err)
		}
	})
}

func TestAdapter_SetDirModTime(t *testing.T) {
	loc := time.FixedZone("CST", 8*3600)
	targetTime := time.Date(2017, 1, 2, 11, 22, 33, 0, loc)

	t.Run("calls DirSetModTime with normalized path and UTC timestamp", func(t *testing.T) {
		var gotDir string
		var gotTime time.Time
		fake := &fakeListRandDirTimeFs{
			dirSetModTime: func(_ context.Context, dir string, modTime time.Time) error {
				gotDir = dir
				gotTime = modTime
				return nil
			},
		}
		st := &Store{rfs: fake, pollInterval: time.Second}
		if err := st.SetDirModTime(context.Background(), "scripts/./sub", targetTime); err != nil {
			t.Fatalf("SetDirModTime failed: %v", err)
		}
		if gotDir != "scripts/sub" {
			t.Fatalf("dir = %q, want scripts/sub", gotDir)
		}
		if !gotTime.Equal(targetTime) || gotTime.Location() != time.UTC {
			t.Fatalf("modTime = %v (%v), want UTC %v", gotTime, gotTime.Location(), targetTime.UTC())
		}
	})

	t.Run("ignores nil feature, ErrorNotImplemented, and zero modTime", func(t *testing.T) {
		stNil := &Store{rfs: &fakeDirOpsFs{}, pollInterval: time.Second}
		if err := stNil.SetDirModTime(context.Background(), "scripts/sub", targetTime); err != nil {
			t.Fatalf("nil DirSetModTime returned error: %v", err)
		}

		called := false
		fakeNotImpl := &fakeListRandDirTimeFs{
			dirSetModTime: func(context.Context, string, time.Time) error {
				called = true
				return rclonefs.ErrorNotImplemented
			},
		}
		stNotImpl := &Store{rfs: fakeNotImpl, pollInterval: time.Second}
		if err := stNotImpl.SetDirModTime(context.Background(), "scripts/sub", targetTime); err != nil {
			t.Fatalf("ErrorNotImplemented should be ignored, got %v", err)
		}
		if !called {
			t.Fatalf("expected DirSetModTime to be called")
		}

		called = false
		if err := stNotImpl.SetDirModTime(context.Background(), "scripts/sub", time.Time{}); err != nil {
			t.Fatalf("zero modTime returned error: %v", err)
		}
		if called {
			t.Fatalf("zero modTime should not call DirSetModTime")
		}
	})
}
