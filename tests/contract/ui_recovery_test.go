package contract_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"insync-alt/internal/ui/ipcclient"
	"insync-alt/pkg/ipc"
)

func TestArchBoundary_UIPackagesIsolated(t *testing.T) {
	repoRoot, err := findRepoRoot()
	if err != nil {
		t.Fatalf("findRepoRoot: %v", err)
	}

	forbiddenImports := []string{
		"insync-alt/internal/state",
		"insync-alt/internal/watcher",
		"insync-alt/internal/engine",
		"insync-alt/internal/backend",
		"insync-alt/internal/rpc",
		"github.com/rclone/rclone",
		"modernc.org/sqlite",
		"github.com/zalando/go-keyring",
	}

	const mygoPrefix = "github.com/egoist/mygo"
	fset := token.NewFileSet()
	var violations []string
	counts := map[string]int{}

	for _, rootRel := range []string{"internal/ui", "cmd/syncui"} {
		absRoot := filepath.Join(repoRoot, filepath.FromSlash(rootRel))
		walkErr := filepath.WalkDir(absRoot, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".go") {
				return nil
			}
			counts[rootRel]++

			file, parseErr := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
			if parseErr != nil {
				return parseErr
			}

			rel, relErr := filepath.Rel(repoRoot, path)
			if relErr != nil {
				return relErr
			}
			relSlash := filepath.ToSlash(rel)

			for _, imp := range file.Imports {
				impPath, unqErr := strconv.Unquote(imp.Path.Value)
				if unqErr != nil {
					return unqErr
				}
				for _, forbidden := range forbiddenImports {
					if impPath == forbidden || strings.HasPrefix(impPath, forbidden+"/") {
						violations = append(violations, relSlash+" imports forbidden package "+impPath)
					}
				}
				if impPath == mygoPrefix || strings.HasPrefix(impPath, mygoPrefix+"/") {
					if !strings.HasPrefix(relSlash, "internal/ui/view/") {
						violations = append(violations, relSlash+" imports "+impPath+" outside internal/ui/view/")
					}
				}
			}
			return nil
		})
		if walkErr != nil {
			t.Fatalf("walk %s: %v", rootRel, walkErr)
		}
	}

	for _, rootRel := range []string{"internal/ui", "cmd/syncui"} {
		if counts[rootRel] == 0 {
			t.Fatalf("expected Go source files under %s, found 0", rootRel)
		}
	}
	if len(violations) > 0 {
		t.Fatalf("architecture boundary violations:\n%s", strings.Join(violations, "\n"))
	}
}

func TestSubprocess_SyncuiFlags(t *testing.T) {
	out, err := exec.Command(syncuiBin, "--version").CombinedOutput()
	if err != nil {
		t.Fatalf("syncui --version failed: %v\n%s", err, string(out))
	}
	if strings.TrimSpace(string(out)) == "" {
		t.Fatalf("syncui --version produced empty output")
	}

	badCmd := exec.Command(syncuiBin, "--unknown-flag")
	badOut, badErr := badCmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(badErr, &exitErr) || exitErr.ExitCode() != 2 {
		t.Fatalf("syncui --unknown-flag exit err = %v, want exit code 2\n%s", badErr, string(badOut))
	}
}

func TestSubprocess_AutostartSyncd(t *testing.T) {
	re := newRecoveryEnv(t)
	applyRecoveryEnv(t, re.baseEnv)

	var trackedPID int
	t.Cleanup(func() {
		shutdownOrKillDaemon(re, trackedPID)
	})

	// Confirm the endpoint is not yet listening before autostart.
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	if c, err := ipc.DialClient(probeCtx, re.endpoint); err == nil {
		_ = c.Close()
		probeCancel()
		t.Fatalf("expected endpoint %q not to be listening before autostart", re.endpoint)
	}
	probeCancel()

	client := ipcclient.New(ipcclient.Options{
		Endpoint:         re.endpoint,
		SyncdBin:         syncdBin,
		NoAutostart:      false,
		AutostartTimeout: 10 * time.Second,
	})
	if err := client.Start(context.Background()); err != nil {
		t.Fatalf("client.Start: %v", err)
	}
	snap := client.Snapshot()
	if !client.Connected() {
		_ = client.Close()
		t.Fatalf("expected ipcclient to connect via autostart, lastError=%q", snap.LastError)
	}
	if snap.Status.PID <= 0 {
		_ = client.Close()
		t.Fatalf("expected autostarted syncd PID > 0, got %d", snap.Status.PID)
	}
	trackedPID = snap.Status.PID

	// Closing the UI IPC client must leave syncd alive.
	if err := client.Close(); err != nil {
		t.Fatalf("client.Close: %v", err)
	}

	out := re.mustSyncctl(nil, "--timeout", "5s", "--json", "ping")
	var ping ipc.PingResult
	if err := json.Unmarshal(out, &ping); err != nil {
		t.Fatalf("unmarshal ping: %v\n%s", err, string(out))
	}
	if !ping.OK || ping.PID != trackedPID {
		t.Fatalf("ping after client.Close() = %+v, want OK=true PID=%d", ping, trackedPID)
	}

	// Graceful shutdown leaves the endpoint closed.
	re.mustSyncctl(nil, "--timeout", "5s", "shutdown")
	waitForEndpointClosed(t, re.endpoint, 10*time.Second)
	trackedPID = 0
}

type uiHelperReady struct {
	DaemonPID     int    `json:"daemon_pid"`
	ConflictID    string `json:"conflict_id"`
	ActivityCount int    `json:"activity_count"`
}

func TestSubprocess_UIKillAndReconnectRecovery(t *testing.T) {
	const sentinelPass = "M4_SENTINEL_PASS_8842_SECRET"

	re := newRecoveryEnv(t)
	dav := newControlledWebDAV(t, "alice", sentinelPass)
	localRoot := filepath.Join(re.rootDir, "ui-recovery-sync")
	if err := os.MkdirAll(localRoot, 0o755); err != nil {
		t.Fatalf("mkdir localRoot: %v", err)
	}

	daemon := re.startSyncd("debug")

	// Add WebDAV account and two-way mapping with queued conflicts.
	var acctRes ipc.AddWebDAVResult
	out := re.mustSyncctl([]string{"TEST_DAV_PASS=" + sentinelPass},
		"--json", "account", "add-webdav",
		"--id", "acct-ui-rec",
		"--name", "UI Recovery DAV",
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
		"--id", "map-ui-rec",
		"--account", acctRes.Account.ID,
		"--local", localRoot,
		"--mode", "two_way",
		"--conflict-policy", "queue",
	)
	if err := json.Unmarshal(out, &mp); err != nil {
		t.Fatalf("unmarshal mapping create: %v\n%s", err, string(out))
	}

	// Sync baseline files.
	baseData := []byte("baseline-ui-recovery")
	conflictBase := []byte("conflict-baseline")
	writeContractLocal(t, localRoot, "baseline.txt", baseData)
	writeContractLocal(t, localRoot, "conflict.txt", conflictBase)
	re.mustSyncctl(nil, "sync", "scan", "--mapping", mp.ID)
	dav.assertRemoteBytes(t, "baseline.txt", baseData)
	dav.assertRemoteBytes(t, "conflict.txt", conflictBase)

	// Pause mapping so both diverged edits land before the next scan creates a queued conflict.
	re.mustSyncctl(nil, "mapping", "pause", mp.ID)
	writeContractLocal(t, localRoot, "conflict.txt", []byte("local-diverged-content"))
	dav.writeRemote(t, "conflict.txt", []byte("remote-diverged-content"))
	re.mustSyncctl(nil, "mapping", "resume", mp.ID)
	re.mustSyncctl(nil, "sync", "scan", "--mapping", mp.ID)

	var conflictsRes ipc.ConflictListResult
	out = re.mustSyncctl(nil, "--json", "conflict", "list", "--mapping", mp.ID, "--status", "pending")
	if err := json.Unmarshal(out, &conflictsRes); err != nil {
		t.Fatalf("unmarshal conflict list: %v\n%s", err, string(out))
	}
	if len(conflictsRes.Conflicts) < 1 {
		t.Fatalf("expected at least 1 pending conflict, got %+v", conflictsRes.Conflicts)
	}

	// Stage a 512 KiB remote file whose GET stalls at 64 KiB.
	largeData := make([]byte, 512*1024)
	for i := range largeData {
		largeData[i] = byte(i % 251)
	}
	dav.writeRemote(t, "large.bin", largeData)
	stallStarted, stallRelease := dav.armStallGet("large.bin", 64*1024)
	var releaseOnce sync.Once
	releaseStall := func() {
		dav.clearStallGet()
		releaseOnce.Do(func() {
			close(stallRelease)
		})
	}
	defer releaseStall()

	type scanResult struct {
		stderr []byte
		code   int
	}
	scanDone := make(chan scanResult, 1)
	go func() {
		_, errOut, code := re.runSyncctl(nil, "--timeout", "30s", "sync", "scan", "--mapping", mp.ID)
		scanDone <- scanResult{stderr: errOut, code: code}
	}()

	select {
	case <-stallStarted:
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for large.bin GET to stall")
	}

	// Spawn real child UI helper process running ipcclient.Client.
	readyFile := filepath.Join(re.rootDir, "ui-helper-ready.json")
	helperCmd := exec.Command(os.Args[0], "-test.run=^TestHelperUIProcess$")
	helperEnv := append([]string(nil), re.baseEnv...)
	helperEnv = append(helperEnv,
		"INSYNC_ALT_UI_HELPER=1",
		"INSYNC_ALT_UI_ENDPOINT="+re.endpoint,
		"INSYNC_ALT_UI_READY_FILE="+readyFile,
	)
	helperCmd.Env = helperEnv
	var helperStderr bytes.Buffer
	var helperMu sync.Mutex
	helperCmd.Stderr = &lockedWriter{mu: &helperMu, w: &helperStderr}
	helperCmd.Stdout = &lockedWriter{mu: &helperMu, w: &helperStderr}

	if err := helperCmd.Start(); err != nil {
		t.Fatalf("start UI helper subprocess: %v", err)
	}
	helperDone := make(chan struct{})
	var helperErr error
	go func() {
		helperErr = helperCmd.Wait()
		close(helperDone)
	}()
	t.Cleanup(func() {
		select {
		case <-helperDone:
			return
		default:
		}
		_ = helperCmd.Process.Kill()
		<-helperDone
	})

	ready := waitForUIHelperReady(t, readyFile, helperDone, func() error { return helperErr }, func() string {
		helperMu.Lock()
		defer helperMu.Unlock()
		return helperStderr.String()
	}, 15*time.Second)

	// Hard-kill the UI helper process mid-transfer.
	if err := helperCmd.Process.Kill(); err != nil {
		t.Fatalf("kill UI helper subprocess: %v", err)
	}
	<-helperDone

	// Release stalled WebDAV GET so syncd finishes downloading large.bin uninterrupted.
	releaseStall()
	scanRes := <-scanDone
	if scanRes.code != 0 {
		t.Fatalf("sync scan after UI kill exited %d\nstderr:\n%s", scanRes.code, string(scanRes.stderr))
	}

	// Start fresh ipcclient.Client #2 and verify full hydration & zero interruption.
	client2 := ipcclient.New(ipcclient.Options{
		Endpoint:    re.endpoint,
		NoAutostart: true,
	})
	if err := client2.Start(context.Background()); err != nil {
		t.Fatalf("client2.Start: %v", err)
	}
	defer client2.Close()

	snap2 := client2.Snapshot()
	if !client2.Connected() {
		t.Fatalf("expected client2 to connect, lastError=%q", snap2.LastError)
	}
	if snap2.Status.PID != ready.DaemonPID {
		t.Fatalf("syncd PID changed after UI kill: got %d, want %d", snap2.Status.PID, ready.DaemonPID)
	}

	assertContractLocalBytes(t, localRoot, "large.bin", largeData)
	assertNoStagingTmpFiles(t, localRoot)

	if snap2.Status.State == "" {
		t.Fatalf("expected hydrated status state, got empty")
	}
	foundAcct := false
	for _, a := range snap2.Accounts {
		if a.ID == acctRes.Account.ID {
			foundAcct = true
			break
		}
	}
	if !foundAcct {
		t.Fatalf("expected account %q in hydrated accounts, got %+v", acctRes.Account.ID, snap2.Accounts)
	}
	foundMapping := false
	for _, m := range snap2.Mappings {
		if m.ID == mp.ID {
			foundMapping = true
			break
		}
	}
	if !foundMapping {
		t.Fatalf("expected mapping %q in hydrated mappings, got %+v", mp.ID, snap2.Mappings)
	}
	foundConflict := false
	for _, c := range snap2.Conflicts {
		if c.ID == ready.ConflictID && c.Status == "pending" {
			foundConflict = true
			break
		}
	}
	if !foundConflict {
		t.Fatalf("expected pending conflict %q in hydrated conflicts, got %+v", ready.ConflictID, snap2.Conflicts)
	}
	if len(snap2.Activities) < ready.ActivityCount {
		t.Fatalf("expected hydrated activities >= %d, got %d", ready.ActivityCount, len(snap2.Activities))
	}

	snapJSON, err := json.Marshal(snap2)
	if err != nil {
		t.Fatalf("marshal snap2: %v", err)
	}
	if bytes.Contains(snapJSON, []byte(sentinelPass)) {
		t.Fatalf("SECRET LEAK detected in hydrated UI Snapshot JSON")
	}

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

	assertFileHasNoSecret(t, filepath.Join(re.dataDir, "state.db"), sentinelPass, true)
	assertFileHasNoSecret(t, filepath.Join(re.dataDir, "state.db-wal"), sentinelPass, false)
	assertFileHasNoSecret(t, filepath.Join(re.dataDir, "credentials.enc"), sentinelPass, true)
	assertFileHasNoSecret(t, re.logFile, sentinelPass, true)
}

func TestHelperUIProcess(t *testing.T) {
	if os.Getenv("INSYNC_ALT_UI_HELPER") != "1" {
		t.Skip("helper subprocess only")
	}

	endpoint := os.Getenv("INSYNC_ALT_UI_ENDPOINT")
	readyFile := os.Getenv("INSYNC_ALT_UI_READY_FILE")
	if endpoint == "" || readyFile == "" {
		t.Fatalf("missing INSYNC_ALT_UI_ENDPOINT or INSYNC_ALT_UI_READY_FILE")
	}

	client := ipcclient.New(ipcclient.Options{
		Endpoint:    endpoint,
		NoAutostart: true,
	})
	if err := client.Start(context.Background()); err != nil {
		t.Fatalf("helper client.Start: %v", err)
	}
	defer client.Close()

	deadline := time.Now().Add(12 * time.Second)
	var ready uiHelperReady
	for {
		snap := client.Snapshot()
		hasLargeTransfer := false
		for _, tr := range snap.ActiveTransfers {
			if tr.RelPath == "large.bin" {
				hasLargeTransfer = true
				break
			}
		}
		var conflictID string
		for _, c := range snap.Conflicts {
			if c.Status == "pending" {
				conflictID = c.ID
				if c.RelPath == "conflict.txt" {
					break
				}
			}
		}
		if snap.Connected && snap.Status.PID > 0 && hasLargeTransfer && conflictID != "" && len(snap.Activities) > 0 {
			ready = uiHelperReady{
				DaemonPID:     snap.Status.PID,
				ConflictID:    conflictID,
				ActivityCount: len(snap.Activities),
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("helper timed out waiting for live state: connected=%v pid=%d transfers=%+v pending_conflicts=%d activities=%d lastErr=%q",
				snap.Connected, snap.Status.PID, snap.ActiveTransfers, snap.PendingConflictCount(), len(snap.Activities), snap.LastError)
		}
		time.Sleep(25 * time.Millisecond)
	}

	data, err := json.Marshal(ready)
	if err != nil {
		t.Fatalf("marshal ready: %v", err)
	}
	tmpPath := readyFile + ".tmp"
	if err := os.WriteFile(tmpPath, data, 0o600); err != nil {
		t.Fatalf("write ready tmp: %v", err)
	}
	if err := os.Rename(tmpPath, readyFile); err != nil {
		t.Fatalf("rename ready file: %v", err)
	}

	// Block until hard-killed by parent test.
	select {}
}

func applyRecoveryEnv(t *testing.T, baseEnv []string) {
	t.Helper()
	keys := map[string]bool{
		"HOME":                  true,
		"USERPROFILE":           true,
		"LOCALAPPDATA":          true,
		"APPDATA":               true,
		"XDG_CONFIG_HOME":       true,
		"XDG_DATA_HOME":         true,
		"XDG_RUNTIME_DIR":       true,
		"RCLONE_CONFIG":         true,
		"INSYNC_ALT_MASTER_KEY": true,
	}
	for _, kv := range baseEnv {
		k, v, ok := strings.Cut(kv, "=")
		if ok && keys[k] {
			t.Setenv(k, v)
		}
	}
}

func shutdownOrKillDaemon(re *recoveryEnv, knownPID int) {
	pid := knownPID
	out, _, code := re.runSyncctl(nil, "--timeout", "2s", "--json", "ping")
	if code == 0 {
		var ping ipc.PingResult
		if json.Unmarshal(out, &ping) == nil && ping.OK && ping.PID > 0 {
			pid = ping.PID
		}
		_, _, _ = re.runSyncctl(nil, "--timeout", "5s", "shutdown")
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
			c, err := ipc.DialClient(ctx, re.endpoint)
			cancel()
			if err != nil {
				return
			}
			_ = c.Close()
			time.Sleep(50 * time.Millisecond)
		}
	}
	if pid > 0 {
		if p, err := os.FindProcess(pid); err == nil {
			_ = p.Kill()
		}
	}
}

func waitForEndpointClosed(t *testing.T, endpoint string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
		c, err := ipc.DialClient(ctx, endpoint)
		cancel()
		if err != nil {
			return
		}
		_ = c.Close()
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for endpoint %q to close", endpoint)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func waitForUIHelperReady(t *testing.T, readyFile string, helperDone <-chan struct{}, helperErrFn func() error, stderrFn func() string, timeout time.Duration) uiHelperReady {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if data, err := os.ReadFile(readyFile); err == nil {
			var ready uiHelperReady
			if json.Unmarshal(data, &ready) == nil && ready.DaemonPID > 0 {
				return ready
			}
		}
		select {
		case <-helperDone:
			t.Fatalf("UI helper exited before ready: %v\noutput:\n%s", helperErrFn(), stderrFn())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for UI helper ready file %q\noutput:\n%s", readyFile, stderrFn())
		}
		time.Sleep(25 * time.Millisecond)
	}
}
