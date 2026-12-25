package contract_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"golang.org/x/net/webdav"

	"insync-alt/pkg/ipc"
)

var (
	builtBinDir string
	syncdBin    string
	syncctlBin  string
	syncuiBin   string
)

func TestMain(m *testing.M) {
	if os.Getenv("INSYNC_ALT_UI_HELPER") == "1" {
		os.Exit(m.Run())
	}
	tmpDir, err := os.MkdirTemp("", "insync-alt-contract-bins-*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "contract TestMain: create temp dir: %v\n", err)
		os.Exit(1)
	}
	builtBinDir = tmpDir

	exe := ""
	if runtime.GOOS == "windows" {
		exe = ".exe"
	}
	syncdBin = filepath.Join(tmpDir, "syncd"+exe)
	syncctlBin = filepath.Join(tmpDir, "syncctl"+exe)
	syncuiBin = filepath.Join(tmpDir, "syncui"+exe)

	repoRoot, err := findRepoRoot()
	if err != nil {
		fmt.Fprintf(os.Stderr, "contract TestMain: find repo root: %v\n", err)
		_ = os.RemoveAll(tmpDir)
		os.Exit(1)
	}

	if err := buildBinary(repoRoot, "./cmd/syncd", syncdBin); err != nil {
		fmt.Fprintf(os.Stderr, "contract TestMain: build syncd: %v\n", err)
		_ = os.RemoveAll(tmpDir)
		os.Exit(1)
	}
	if err := buildBinary(repoRoot, "./cmd/syncctl", syncctlBin); err != nil {
		fmt.Fprintf(os.Stderr, "contract TestMain: build syncctl: %v\n", err)
		_ = os.RemoveAll(tmpDir)
		os.Exit(1)
	}
	if err := buildBinary(repoRoot, "./cmd/syncui", syncuiBin); err != nil {
		fmt.Fprintf(os.Stderr, "contract TestMain: build syncui: %v\n", err)
		_ = os.RemoveAll(tmpDir)
		os.Exit(1)
	}

	code := m.Run()
	_ = os.RemoveAll(tmpDir)
	os.Exit(code)
}

func findRepoRoot() (string, error) {
	wd, err := os.Getwd()
	if err != nil {
		return "", err
	}
	dir := wd
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found above %q", wd)
		}
		dir = parent
	}
}

func buildBinary(repoRoot, pkg, outPath string) error {
	cmd := exec.Command("go", "build", "-mod=readonly", "-o", outPath, pkg)
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("go build %s: %w\n%s", pkg, err, string(out))
	}
	return nil
}

type recoveryEnv struct {
	t          *testing.T
	rootDir    string
	dataDir    string
	configDir  string
	rcloneConf string
	logFile    string
	endpoint   string
	baseEnv    []string
}

func newRecoveryEnv(t *testing.T) *recoveryEnv {
	t.Helper()
	rootDir := t.TempDir()
	dataDir := filepath.Join(rootDir, "data")
	configDir := filepath.Join(rootDir, "config")
	rcloneDir := filepath.Join(configDir, "rclone")
	rcloneConf := filepath.Join(rcloneDir, "rclone.conf")
	runtimeDir := filepath.Join(rootDir, "run")
	for _, dir := range []string{dataDir, configDir, rcloneDir, runtimeDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("mkdir %q: %v", dir, err)
		}
	}

	keyBytes := make([]byte, 32)
	if _, err := rand.Read(keyBytes); err != nil {
		t.Fatalf("rand master key: %v", err)
	}
	masterKey := base64.StdEncoding.EncodeToString(keyBytes)

	envOverrides := map[string]string{
		"HOME":                  rootDir,
		"USERPROFILE":           rootDir,
		"LOCALAPPDATA":          filepath.Join(rootDir, "localappdata"),
		"APPDATA":               filepath.Join(rootDir, "appdata"),
		"XDG_CONFIG_HOME":       configDir,
		"XDG_DATA_HOME":         dataDir,
		"XDG_RUNTIME_DIR":       runtimeDir,
		"RCLONE_CONFIG":         rcloneConf,
		"INSYNC_ALT_MASTER_KEY": masterKey,
	}

	env := make([]string, 0, len(os.Environ())+len(envOverrides))
	for _, kv := range os.Environ() {
		k, _, ok := strings.Cut(kv, "=")
		if !ok {
			continue
		}
		if _, skip := envOverrides[strings.ToUpper(k)]; skip && runtime.GOOS == "windows" {
			continue
		}
		if _, skip := envOverrides[k]; skip {
			continue
		}
		if strings.EqualFold(k, "TEST_DAV_PASS") {
			continue
		}
		env = append(env, kv)
	}
	for k, v := range envOverrides {
		env = append(env, k+"="+v)
	}

	re := &recoveryEnv{
		t:          t,
		rootDir:    rootDir,
		dataDir:    dataDir,
		configDir:  configDir,
		rcloneConf: rcloneConf,
		logFile:    filepath.Join(dataDir, "syncd.log"),
		endpoint:   testIPCEndpoint(dataDir),
		baseEnv:    env,
	}
	t.Cleanup(func() {
		assertNoRcloneConfig(t, re.rootDir, re.rcloneConf)
	})
	return re
}

type runningDaemon struct {
	cmd     *exec.Cmd
	done    chan struct{}
	waitErr error
	stderr  *bytes.Buffer
	mu      sync.Mutex
}

func (re *recoveryEnv) startSyncd(logLevel string) *runningDaemon {
	re.t.Helper()
	cmd := exec.Command(syncdBin,
		"--data-dir", re.dataDir,
		"--config-dir", re.configDir,
		"--endpoint", re.endpoint,
		"--log-level", logLevel,
		"--log-file", re.logFile,
		"--reconcile-interval", "10m",
		"--debounce", "150ms",
	)
	cmd.Env = append([]string(nil), re.baseEnv...)
	var stderr bytes.Buffer
	d := &runningDaemon{
		cmd:    cmd,
		done:   make(chan struct{}),
		stderr: &stderr,
	}
	cmd.Stderr = &lockedWriter{mu: &d.mu, w: &stderr}
	if err := cmd.Start(); err != nil {
		re.t.Fatalf("start syncd: %v", err)
	}
	go func() {
		d.waitErr = cmd.Wait()
		close(d.done)
	}()
	re.t.Cleanup(func() {
		select {
		case <-d.done:
			return
		default:
		}
		_ = cmd.Process.Kill()
		<-d.done
	})

	re.waitForReady(d, 10*time.Second)
	return d
}

func (re *recoveryEnv) waitForReady(d *runningDaemon, timeout time.Duration) {
	re.t.Helper()
	deadline := time.Now().Add(timeout)
	var lastOut string
	for {
		select {
		case <-d.done:
			d.mu.Lock()
			se := d.stderr.String()
			d.mu.Unlock()
			logBytes, _ := os.ReadFile(re.logFile)
			re.t.Fatalf("syncd exited prematurely: %v\nstderr:\n%s\nlog:\n%s", d.waitErr, se, string(logBytes))
		default:
		}

		stdout, stderr, code := re.runSyncctl(nil, "--timeout", "2s", "--json", "ping")
		if code == 0 {
			var ping ipc.PingResult
			if json.Unmarshal(stdout, &ping) == nil && ping.OK {
				return
			}
		}
		lastOut = strings.TrimSpace(string(stdout) + " " + string(stderr))
		if time.Now().After(deadline) {
			re.t.Fatalf("timed out waiting for syncd readiness on %q; last output: %s", re.endpoint, lastOut)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (re *recoveryEnv) runSyncctl(extraEnv []string, args ...string) (stdout, stderr []byte, exitCode int) {
	re.t.Helper()
	fullArgs := make([]string, 0, len(args)+2)
	fullArgs = append(fullArgs, "--endpoint", re.endpoint)
	fullArgs = append(fullArgs, args...)
	cmd := exec.Command(syncctlBin, fullArgs...)
	env := make([]string, len(re.baseEnv), len(re.baseEnv)+len(extraEnv))
	copy(env, re.baseEnv)
	env = append(env, extraEnv...)
	cmd.Env = env

	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return outBuf.Bytes(), errBuf.Bytes(), exitErr.ExitCode()
		}
		re.t.Fatalf("exec syncctl %v: %v", args, err)
	}
	return outBuf.Bytes(), errBuf.Bytes(), 0
}

func (re *recoveryEnv) mustSyncctl(extraEnv []string, args ...string) []byte {
	re.t.Helper()
	out, errOut, code := re.runSyncctl(extraEnv, args...)
	if code != 0 {
		re.t.Fatalf("syncctl %v exited %d\nstdout:\n%s\nstderr:\n%s", args, code, string(out), string(errOut))
	}
	return out
}

type lockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (lw *lockedWriter) Write(p []byte) (int, error) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	return lw.w.Write(p)
}

type controlledWebDAV struct {
	server *httptest.Server
	fs     webdav.FileSystem
	user   string
	pass   string

	mu            sync.Mutex
	outage503     bool
	outageHits    int
	stallGetPath  string
	stallSendSize int
	stallStarted  chan struct{}
	stallOnce     *sync.Once
	stallRelease  chan struct{}
}

func newControlledWebDAV(t *testing.T, user, pass string) *controlledWebDAV {
	t.Helper()
	memFS := webdav.NewMemFS()
	dav := &webdav.Handler{
		FileSystem: memFS,
		LockSystem: webdav.NewMemLS(),
	}
	cw := &controlledWebDAV{
		fs:   memFS,
		user: user,
		pass: pass,
	}
	cw.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u, p, ok := r.BasicAuth()
		if !ok || u != cw.user || p != cw.pass {
			w.Header().Set("WWW-Authenticate", `Basic realm="contract-dav"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		cw.mu.Lock()
		outage := cw.outage503
		if outage {
			cw.outageHits++
		}
		stallPath := cw.stallGetPath
		stallSend := cw.stallSendSize
		stallStarted := cw.stallStarted
		stallOnce := cw.stallOnce
		stallRelease := cw.stallRelease
		cw.mu.Unlock()

		if outage {
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
			return
		}

		if r.Method == http.MethodGet && stallPath != "" && r.URL.Path == stallPath {
			cw.serveStalledGet(w, r, stallSend, stallStarted, stallOnce, stallRelease)
			return
		}
		dav.ServeHTTP(w, r)
	}))
	t.Cleanup(cw.server.Close)
	return cw
}

func (cw *controlledWebDAV) serveStalledGet(w http.ResponseWriter, r *http.Request, sendBytes int, started chan struct{}, once *sync.Once, release chan struct{}) {
	f, err := cw.fs.OpenFile(r.Context(), r.URL.Path, os.O_RDONLY, 0)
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
	if sendBytes <= 0 || int64(sendBytes) >= info.Size() {
		sendBytes = int(info.Size() / 2)
	}
	prefix := make([]byte, sendBytes)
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

	if started != nil && once != nil {
		once.Do(func() {
			close(started)
		})
	}
	if release != nil {
		select {
		case <-release:
		case <-time.After(15 * time.Second):
		}
	}
}

func (cw *controlledWebDAV) setOutage(v bool) {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	cw.outage503 = v
}

func (cw *controlledWebDAV) outageCount() int {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	return cw.outageHits
}

func (cw *controlledWebDAV) armStallGet(relPath string, sendBytes int) (started, release chan struct{}) {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	started = make(chan struct{})
	release = make(chan struct{})
	cw.stallGetPath = "/" + strings.TrimPrefix(relPath, "/")
	cw.stallSendSize = sendBytes
	cw.stallStarted = started
	cw.stallRelease = release
	cw.stallOnce = &sync.Once{}
	return started, release
}

func (cw *controlledWebDAV) clearStallGet() {
	cw.mu.Lock()
	defer cw.mu.Unlock()
	cw.stallGetPath = ""
	cw.stallSendSize = 0
	cw.stallStarted = nil
	cw.stallOnce = nil
	cw.stallRelease = nil
}

func (cw *controlledWebDAV) writeRemote(t *testing.T, relPath string, data []byte) {
	t.Helper()
	ctx := context.Background()
	p := "/" + strings.TrimPrefix(relPath, "/")
	parts := strings.Split(strings.TrimPrefix(p, "/"), "/")
	cur := ""
	for i := 0; i < len(parts)-1; i++ {
		cur += "/" + parts[i]
		if err := cw.fs.Mkdir(ctx, cur, 0o755); err != nil && !errors.Is(err, os.ErrExist) {
			t.Fatalf("webdav mkdir %q: %v", cur, err)
		}
	}
	f, err := cw.fs.OpenFile(ctx, p, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		t.Fatalf("webdav open %q: %v", p, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		t.Fatalf("webdav write %q: %v", p, err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("webdav close %q: %v", p, err)
	}
}

func (cw *controlledWebDAV) assertRemoteBytes(t *testing.T, relPath string, want []byte) {
	t.Helper()
	ctx := context.Background()
	p := "/" + strings.TrimPrefix(relPath, "/")
	f, err := cw.fs.OpenFile(ctx, p, os.O_RDONLY, 0)
	if err != nil {
		t.Fatalf("open remote %q: %v", relPath, err)
	}
	defer f.Close()
	got, err := io.ReadAll(f)
	if err != nil {
		t.Fatalf("read remote %q: %v", relPath, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("remote %q mismatch: got %d bytes, want %d bytes", relPath, len(got), len(want))
	}
}

func writeContractLocal(t *testing.T, root, rel string, data []byte) {
	t.Helper()
	abs := filepath.Join(root, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(abs), 0o755); err != nil {
		t.Fatalf("mkdir %q: %v", filepath.Dir(abs), err)
	}
	if err := os.WriteFile(abs, data, 0o644); err != nil {
		t.Fatalf("write %q: %v", abs, err)
	}
}

func assertContractLocalBytes(t *testing.T, root, rel string, want []byte) {
	t.Helper()
	abs := filepath.Join(root, filepath.FromSlash(rel))
	got, err := os.ReadFile(abs)
	if err != nil {
		t.Fatalf("read local %q: %v", abs, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("local %q mismatch: got %d bytes, want %d bytes", rel, len(got), len(want))
	}
}

func assertNoStagingTmpFiles(t *testing.T, root string) {
	t.Helper()
	if err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if strings.HasPrefix(d.Name(), ".insync-alt.tmp.") {
			return fmt.Errorf("leftover staging temp file found: %s", p)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertFileHasNoSecret(t *testing.T, path, secret string, required bool) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		if !required && errors.Is(err, os.ErrNotExist) {
			return
		}
		t.Fatalf("read %q for secret scan: %v", path, err)
	}
	if bytes.Contains(data, []byte(secret)) {
		t.Fatalf("SECRET LEAK detected in %q", path)
	}
}

func TestSubprocess_NetworkOutageBackoffAndRecovery(t *testing.T) {
	re := newRecoveryEnv(t)
	dav := newControlledWebDAV(t, "alice", "outage-test-pass")
	localRoot := filepath.Join(re.rootDir, "outage-sync")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("mkdir localRoot: %v", err)
	}

	daemon := re.startSyncd("info")

	// Add WebDAV account and two-way mapping via syncctl.
	var acctRes ipc.AddWebDAVResult
	out := re.mustSyncctl([]string{"TEST_DAV_PASS=outage-test-pass"},
		"--json", "account", "add-webdav",
		"--id", "acct-outage",
		"--name", "Outage DAV",
		"--url", dav.server.URL,
		"--user", "alice",
		"--pass-env", "TEST_DAV_PASS",
	)
	if err := json.Unmarshal(out, &acctRes); err != nil {
		t.Fatalf("unmarshal add-webdav: %v\n%s", err, string(out))
	}

	var mp ipc.MappingInfo
	out = re.mustSyncctl(nil,
		"--json", "mapping", "create",
		"--id", "map-outage",
		"--account", acctRes.Account.ID,
		"--local", localRoot,
		"--mode", "two_way",
	)
	if err := json.Unmarshal(out, &mp); err != nil {
		t.Fatalf("unmarshal mapping create: %v\n%s", err, string(out))
	}

	// Sync baseline files and let the watcher debounce window drain completely
	// so no stale fsnotify trigger immediately starts a second scan after the outage scan fails.
	baseA := []byte("baseline-alpha-contents")
	baseB := []byte("baseline-beta-contents")
	writeContractLocal(t, localRoot, "alpha.txt", baseA)
	dav.writeRemote(t, "nested/beta.txt", baseB)
	re.mustSyncctl(nil, "sync", "scan", "--mapping", mp.ID)
	dav.assertRemoteBytes(t, "alpha.txt", baseA)
	assertContractLocalBytes(t, localRoot, "nested/beta.txt", baseB)
	time.Sleep(400 * time.Millisecond)
	re.mustSyncctl(nil, "sync", "scan", "--mapping", mp.ID)

	// Switch WebDAV server into persistent 503 outage -> mapping must enter degraded after backoff.
	dav.setOutage(true)
	startOutage := time.Now()
	_, scanErrOut, scanCode := re.runSyncctl(nil, "--timeout", "90s", "sync", "scan", "--mapping", mp.ID)
	outageElapsed := time.Since(startOutage)
	if scanCode == 0 {
		t.Fatalf("expected sync scan to fail during persistent 503 outage")
	}
	if dav.outageCount() < 2 {
		t.Fatalf("expected retry backoff against 503 outage, hits=%d stderr=%s", dav.outageCount(), string(scanErrOut))
	}
	t.Logf("persistent 503 outage exhausted backoff in %s across %d HTTP requests", outageElapsed, dav.outageCount())

	out = re.mustSyncctl(nil, "--json", "mapping", "list")
	var listOutage ipc.MappingListResult
	if err := json.Unmarshal(out, &listOutage); err != nil {
		t.Fatalf("unmarshal mapping list: %v", err)
	}
	if len(listOutage.Mappings) != 1 || listOutage.Mappings[0].Status != "degraded" {
		t.Fatalf("expected mapping status degraded during outage, got %+v", listOutage.Mappings)
	}
	if listOutage.Mappings[0].ConsecutiveFailures < 1 {
		t.Fatalf("expected consecutive_failures >= 1, got %+v", listOutage.Mappings[0])
	}

	// Local baseline files remain untouched during outage.
	assertContractLocalBytes(t, localRoot, "alpha.txt", baseA)
	assertContractLocalBytes(t, localRoot, "nested/beta.txt", baseB)

	// Restore WebDAV server, add new changes on both sides, and trigger retry-all.
	dav.setOutage(false)
	newLocal := []byte("created-after-outage-local")
	newRemote := []byte("created-after-outage-remote")
	writeContractLocal(t, localRoot, "after-local.txt", newLocal)
	dav.writeRemote(t, "after-remote.txt", newRemote)

	re.mustSyncctl(nil, "--timeout", "30s", "sync", "retry-all")

	out = re.mustSyncctl(nil, "--json", "mapping", "list")
	var listRecovered ipc.MappingListResult
	if err := json.Unmarshal(out, &listRecovered); err != nil {
		t.Fatalf("unmarshal recovered mapping list: %v", err)
	}
	if len(listRecovered.Mappings) != 1 || listRecovered.Mappings[0].Status != "idle" {
		t.Fatalf("expected mapping status idle after recovery, got %+v", listRecovered.Mappings)
	}
	if listRecovered.Mappings[0].ConsecutiveFailures != 0 {
		t.Fatalf("expected consecutive_failures reset to 0, got %+v", listRecovered.Mappings[0])
	}

	assertContractLocalBytes(t, localRoot, "alpha.txt", baseA)
	dav.assertRemoteBytes(t, "alpha.txt", baseA)
	assertContractLocalBytes(t, localRoot, "nested/beta.txt", baseB)
	dav.assertRemoteBytes(t, "nested/beta.txt", baseB)
	dav.assertRemoteBytes(t, "after-local.txt", newLocal)
	assertContractLocalBytes(t, localRoot, "after-remote.txt", newRemote)
	assertNoStagingTmpFiles(t, localRoot)

	// Graceful shutdown.
	re.mustSyncctl(nil, "shutdown")
	select {
	case <-daemon.done:
		if daemon.waitErr != nil {
			t.Fatalf("syncd exited with error after shutdown: %v", daemon.waitErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for syncd shutdown")
	}
}

func TestSubprocess_HardKillCrashRecoveryAndZeroSecretLeak(t *testing.T) {
	const sentinelPass = "M3_SENTINEL_PASS_9981_SECRET"

	re := newRecoveryEnv(t)
	dav := newControlledWebDAV(t, "alice", sentinelPass)
	localRoot := filepath.Join(re.rootDir, "crash-sync")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("mkdir localRoot: %v", err)
	}

	// Start first syncd instance with debug logging to stress secret redaction.
	daemon1 := re.startSyncd("debug")

	// Pass sentinel password via --pass-env (only in syncctl env, never in syncd env).
	var acctRes ipc.AddWebDAVResult
	out := re.mustSyncctl([]string{"TEST_DAV_PASS=" + sentinelPass},
		"--json", "account", "add-webdav",
		"--id", "acct-crash",
		"--name", "Crash DAV",
		"--url", dav.server.URL,
		"--user", "alice",
		"--pass-env", "TEST_DAV_PASS",
	)
	if err := json.Unmarshal(out, &acctRes); err != nil {
		t.Fatalf("unmarshal add-webdav: %v", err)
	}

	var mp ipc.MappingInfo
	out = re.mustSyncctl(nil,
		"--json", "mapping", "create",
		"--id", "map-crash",
		"--account", acctRes.Account.ID,
		"--local", localRoot,
		"--mode", "two_way",
	)
	if err := json.Unmarshal(out, &mp); err != nil {
		t.Fatalf("unmarshal mapping create: %v", err)
	}

	// Baseline sync.
	baseData := []byte("baseline-before-hard-kill")
	writeContractLocal(t, localRoot, "baseline.txt", baseData)
	re.mustSyncctl(nil, "sync", "scan", "--mapping", mp.ID)
	dav.assertRemoteBytes(t, "baseline.txt", baseData)

	// Stage a 512 KiB remote file whose GET will stall after 64 KiB so we kill syncd mid-download.
	inFlightData := bytes.Repeat([]byte{0x4D}, 512*1024)
	dav.writeRemote(t, "in-flight.bin", inFlightData)
	stallStarted, stallRelease := dav.armStallGet("in-flight.bin", 64*1024)

	scanDone := make(chan struct{})
	go func() {
		defer close(scanDone)
		_, _, _ = re.runSyncctl(nil, "--timeout", "30s", "sync", "scan", "--mapping", mp.ID)
	}()

	select {
	case <-stallStarted:
	case <-time.After(10 * time.Second):
		close(stallRelease)
		t.Fatalf("timed out waiting for in-flight GET to stall")
	}

	// Wait until the in-flight download has created a real staging temp file before hard-killing.
	var inFlightTmps []string
	tmpDeadline := time.Now().Add(2 * time.Second)
	for {
		entries, err := os.ReadDir(localRoot)
		if err != nil {
			close(stallRelease)
			t.Fatalf("ReadDir localRoot while waiting for staging temp file: %v", err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), ".insync-alt.tmp.") {
				inFlightTmps = append(inFlightTmps, filepath.Join(localRoot, e.Name()))
			}
		}
		if len(inFlightTmps) > 0 {
			break
		}
		if time.Now().After(tmpDeadline) {
			close(stallRelease)
			t.Fatalf("timed out waiting for in-flight download to create .insync-alt.tmp.* staging file in %q", localRoot)
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Drop an explicit leftover .insync-alt.tmp.<uuid> staging file alongside the real in-flight one.
	staleTmp := filepath.Join(localRoot, ".insync-alt.tmp."+uuid.NewString())
	if err := os.WriteFile(staleTmp, []byte("stale-partial-bytes"), 0o644); err != nil {
		close(stallRelease)
		t.Fatalf("write stale temp file: %v", err)
	}

	// Hard-kill syncd mid-download!
	if err := daemon1.cmd.Process.Kill(); err != nil {
		close(stallRelease)
		t.Fatalf("Process.Kill syncd: %v", err)
	}
	<-daemon1.done
	close(stallRelease)
	dav.clearStallGet()
	<-scanDone

	// Scan WAL/DB/vault/log right after hard kill (when WAL is most likely uncheckpointed).
	assertFileHasNoSecret(t, filepath.Join(re.dataDir, "state.db"), sentinelPass, true)
	assertFileHasNoSecret(t, filepath.Join(re.dataDir, "state.db-wal"), sentinelPass, false)
	assertFileHasNoSecret(t, filepath.Join(re.dataDir, "credentials.enc"), sentinelPass, true)
	assertFileHasNoSecret(t, re.logFile, sentinelPass, true)

	// Add pending local and remote files while syncd is down.
	pendingLocal := []byte("pending-local-after-kill")
	pendingRemote := []byte("pending-remote-after-kill")
	writeContractLocal(t, localRoot, "pending-local.txt", pendingLocal)
	dav.writeRemote(t, "pending-remote.txt", pendingRemote)

	// Restart fresh syncd on the exact same --data-dir and --endpoint.
	daemon2 := re.startSyncd("debug")

	// Both the real interrupted staging file(s) and the dropped stale temp file must be swept immediately.
	for _, tmpPath := range append(inFlightTmps, staleTmp) {
		if _, err := os.Lstat(tmpPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected leftover temp file %q to be cleaned up on restart, stat err=%v", tmpPath, err)
		}
	}

	// Complete pending syncs and verify byte-exact parity across all files.
	re.mustSyncctl(nil, "--timeout", "30s", "sync", "scan", "--mapping", mp.ID)

	assertContractLocalBytes(t, localRoot, "baseline.txt", baseData)
	dav.assertRemoteBytes(t, "baseline.txt", baseData)
	assertContractLocalBytes(t, localRoot, "in-flight.bin", inFlightData)
	assertContractLocalBytes(t, localRoot, "pending-local.txt", pendingLocal)
	dav.assertRemoteBytes(t, "pending-local.txt", pendingLocal)
	assertContractLocalBytes(t, localRoot, "pending-remote.txt", pendingRemote)
	assertNoStagingTmpFiles(t, localRoot)

	// Verify zero occurrences of sentinel password in IPC JSON outputs.
	acctListOut := re.mustSyncctl(nil, "--json", "account", "list")
	statusOut := re.mustSyncctl(nil, "--json", "status")
	actListOut := re.mustSyncctl(nil, "--json", "activity", "list")
	for name, body := range map[string][]byte{
		"account list":  acctListOut,
		"status":        statusOut,
		"activity list": actListOut,
	} {
		if bytes.Contains(body, []byte(sentinelPass)) {
			t.Fatalf("SECRET LEAK detected in syncctl --json %s output", name)
		}
	}

	// Graceful shutdown with exit code 0.
	re.mustSyncctl(nil, "shutdown")
	select {
	case <-daemon2.done:
		if daemon2.waitErr != nil {
			t.Fatalf("restarted syncd exited with error after shutdown: %v", daemon2.waitErr)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for restarted syncd shutdown")
	}

	// Re-scan state.db, state.db-wal (if present), credentials.enc, and syncd log after full lifecycle.
	assertFileHasNoSecret(t, filepath.Join(re.dataDir, "state.db"), sentinelPass, true)
	assertFileHasNoSecret(t, filepath.Join(re.dataDir, "state.db-wal"), sentinelPass, false)
	assertFileHasNoSecret(t, filepath.Join(re.dataDir, "credentials.enc"), sentinelPass, true)
	assertFileHasNoSecret(t, re.logFile, sentinelPass, true)
}
