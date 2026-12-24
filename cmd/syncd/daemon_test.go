package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"insync-alt/pkg/ipc"
)

func testEnv(vars map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) {
		v, ok := vars[k]
		return v, ok
	}
}

func testEndpoint(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		return `\\.\pipe\insync-alt-syncd-test-` + uuid.NewString()
	}
	dir, err := os.MkdirTemp("", "ia-sd-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "syncd.sock")
}

func setTestMasterKey(t *testing.T) string {
	t.Helper()
	var key [32]byte
	if _, err := rand.Read(key[:]); err != nil {
		t.Fatalf("rand.Read: %v", err)
	}
	encoded := base64.StdEncoding.EncodeToString(key[:])
	t.Setenv("INSYNC_ALT_MASTER_KEY", encoded)
	return encoded
}

func waitForDaemon(t *testing.T, endpoint string, runErr <-chan error) *ipc.Client {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		select {
		case err := <-runErr:
			t.Fatalf("Run exited early before daemon became reachable: %v", err)
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		client, err := ipc.DialClient(ctx, endpoint)
		cancel()
		if err != nil {
			lastErr = err
			time.Sleep(25 * time.Millisecond)
			continue
		}
		var ping ipc.PingResult
		pCtx, pCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		err = client.Call(pCtx, ipc.MethodDaemonPing, nil, &ping)
		pCancel()
		if err == nil && ping.OK {
			return client
		}
		lastErr = err
		_ = client.Close()
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for daemon on %s: last error: %v", endpoint, lastErr)
	return nil
}

func TestDefaultDirs_WindowsAndLinux(t *testing.T) {
	cases := []struct {
		name      string
		goos      string
		env       map[string]string
		homeDir   string
		wantData  string
		wantConf  string
		wantError bool
	}{
		{
			name: "windows env vars",
			goos: "windows",
			env: map[string]string{
				"LOCALAPPDATA": `C:\Users\Alice\AppData\Local\`,
				"APPDATA":      `C:\Users\Alice\AppData\Roaming\`,
			},
			homeDir:  `C:\Users\Alice`,
			wantData: `C:\Users\Alice\AppData\Local\insync-alt`,
			wantConf: `C:\Users\Alice\AppData\Roaming\insync-alt`,
		},
		{
			name:     "windows home fallback",
			goos:     "windows",
			env:      map[string]string{},
			homeDir:  `C:\Users\Bob\`,
			wantData: `C:\Users\Bob\AppData\Local\insync-alt`,
			wantConf: `C:\Users\Bob\AppData\Roaming\insync-alt`,
		},
		{
			name: "linux xdg env vars",
			goos: "linux",
			env: map[string]string{
				"XDG_DATA_HOME":   "/srv/xdg/data/",
				"XDG_CONFIG_HOME": "/srv/xdg/config/",
			},
			homeDir:  "/home/alice",
			wantData: "/srv/xdg/data/insync-alt",
			wantConf: "/srv/xdg/config/insync-alt",
		},
		{
			name:     "linux home fallback",
			goos:     "linux",
			env:      map[string]string{},
			homeDir:  "/home/bob/",
			wantData: "/home/bob/.local/share/insync-alt",
			wantConf: "/home/bob/.config/insync-alt",
		},
		{
			name:      "windows missing env and home",
			goos:      "windows",
			env:       map[string]string{},
			homeDir:   "",
			wantError: true,
		},
		{
			name:      "linux missing env and home",
			goos:      "linux",
			env:       map[string]string{},
			homeDir:   "",
			wantError: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dataDir, confDir, err := DefaultDirs(tc.goos, testEnv(tc.env), tc.homeDir)
			if tc.wantError {
				if err == nil {
					t.Fatalf("expected error, got dataDir=%q confDir=%q", dataDir, confDir)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if dataDir != tc.wantData {
				t.Errorf("dataDir = %q, want %q", dataDir, tc.wantData)
			}
			if confDir != tc.wantConf {
				t.Errorf("confDir = %q, want %q", confDir, tc.wantConf)
			}
		})
	}
}

func TestAcquireInstanceLock(t *testing.T) {
	lockPath := filepath.Join(t.TempDir(), "syncd.lock")

	lock1, err := AcquireInstanceLock(lockPath)
	if err != nil {
		t.Fatalf("first AcquireInstanceLock failed: %v", err)
	}

	if lock2, err := AcquireInstanceLock(lockPath); err == nil {
		_ = lock2.Release()
		t.Fatal("second AcquireInstanceLock succeeded while first lock was held")
	} else if !errors.Is(err, ErrInstanceLocked) {
		t.Fatalf("second AcquireInstanceLock error = %v, want ErrInstanceLocked", err)
	}

	if err := lock1.Release(); err != nil {
		t.Fatalf("first Release failed: %v", err)
	}
	if err := lock1.Release(); err != nil {
		t.Fatalf("idempotent Release failed: %v", err)
	}

	lock3, err := AcquireInstanceLock(lockPath)
	if err != nil {
		t.Fatalf("re-acquire after Release failed: %v", err)
	}
	if err := lock3.Release(); err != nil {
		t.Fatalf("third Release failed: %v", err)
	}
}

func TestDaemonRun_PingAndGracefulShutdown(t *testing.T) {
	masterKey := setTestMasterKey(t)
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	configDir := filepath.Join(tmp, "config")
	logFile := filepath.Join(tmp, "logs", "syncd.log")
	endpoint := testEndpoint(t)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runErr := make(chan error, 1)
	go func() {
		runErr <- Run(ctx, Config{
			DataDir:   dataDir,
			ConfigDir: configDir,
			Endpoint:  endpoint,
			LogLevel:  "debug",
			LogFile:   logFile,
			Version:   "test-1.0",
		})
	}()

	client := waitForDaemon(t, endpoint, runErr)
	defer func() { _ = client.Close() }()

	lockPath := filepath.Join(dataDir, "syncd.lock")
	if held, err := AcquireInstanceLock(lockPath); err == nil {
		_ = held.Release()
		t.Fatal("syncd.lock was not held while daemon was running")
	} else if !errors.Is(err, ErrInstanceLocked) {
		t.Fatalf("expected ErrInstanceLocked while daemon running, got %v", err)
	}

	var ping ipc.PingResult
	if err := client.Call(context.Background(), ipc.MethodDaemonPing, nil, &ping); err != nil {
		t.Fatalf("daemon.ping: %v", err)
	}
	if !ping.OK {
		t.Fatalf("ping.OK = false, want true")
	}
	if ping.Version != "test-1.0" {
		t.Errorf("ping.Version = %q, want %q", ping.Version, "test-1.0")
	}
	if ping.PID != os.Getpid() {
		t.Errorf("ping.PID = %d, want %d", ping.PID, os.Getpid())
	}

	var status ipc.DaemonStatusResult
	if err := client.Call(context.Background(), ipc.MethodDaemonStatus, nil, &status); err != nil {
		t.Fatalf("daemon.status: %v", err)
	}
	if status.DataDir != dataDir {
		t.Errorf("status.DataDir = %q, want %q", status.DataDir, dataDir)
	}
	if status.Endpoint != endpoint {
		t.Errorf("status.Endpoint = %q, want %q", status.Endpoint, endpoint)
	}
	if status.Version != "test-1.0" {
		t.Errorf("status.Version = %q, want %q", status.Version, "test-1.0")
	}

	var shutdown ipc.ShutdownResult
	if err := client.Call(context.Background(), ipc.MethodDaemonShutdown, nil, &shutdown); err != nil {
		t.Fatalf("daemon.shutdown: %v", err)
	}
	if !shutdown.Stopping {
		t.Fatalf("shutdown.Stopping = false, want true")
	}

	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("Run returned error after graceful shutdown: %v", err)
		}
	case <-time.After(12 * time.Second):
		cancel()
		t.Fatal("timed out waiting for Run to exit after daemon.shutdown")
	}

	reacquired, err := AcquireInstanceLock(lockPath)
	if err != nil {
		t.Fatalf("syncd.lock was not released after shutdown: %v", err)
	}
	_ = reacquired.Release()

	logBytes, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read log file: %v", err)
	}
	logText := string(logBytes)
	if strings.TrimSpace(logText) == "" {
		t.Fatal("expected structured logs in log file, got empty file")
	}
	if strings.Contains(logText, masterKey) {
		t.Fatal("log file leaked master key")
	}
	firstLine := strings.SplitN(strings.TrimSpace(logText), "\n", 2)[0]
	var rec map[string]any
	if err := json.Unmarshal([]byte(firstLine), &rec); err != nil {
		t.Fatalf("first log line is not valid JSON: %v (line=%q)", err, firstLine)
	}
}

func TestDaemonRun_CorruptDBRecoveryLogsNotice(t *testing.T) {
	setTestMasterKey(t)
	tmp := t.TempDir()
	dataDir := filepath.Join(tmp, "data")
	configDir := filepath.Join(tmp, "config")
	logFile := filepath.Join(tmp, "syncd.log")
	endpoint := testEndpoint(t)

	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	dbPath := filepath.Join(dataDir, "state.db")
	if err := os.WriteFile(dbPath, []byte("not a valid sqlite database header"), 0o600); err != nil {
		t.Fatalf("WriteFile corrupt db: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runErr := make(chan error, 1)
	go func() {
		runErr <- Run(ctx, Config{
			DataDir:   dataDir,
			ConfigDir: configDir,
			Endpoint:  endpoint,
			LogLevel:  "info",
			LogFile:   logFile,
		})
	}()

	client := waitForDaemon(t, endpoint, runErr)
	defer func() { _ = client.Close() }()

	backups, err := filepath.Glob(filepath.Join(dataDir, "state.db.corrupt.*"))
	if err != nil {
		t.Fatalf("Glob backups: %v", err)
	}
	if len(backups) == 0 {
		t.Fatalf("expected state.db.corrupt.* backup in %s", dataDir)
	}

	var actResp ipc.ActivityListResult
	if err := client.Call(context.Background(), ipc.MethodActivityList, ipc.ActivityListParams{Limit: 20}, &actResp); err != nil {
		t.Fatalf("activity.list: %v", err)
	}
	foundNotice := false
	for _, ev := range actResp.Activities {
		msg := strings.ToLower(ev.Message)
		if ev.Kind == "warning" && strings.Contains(msg, "corrupt") && strings.Contains(msg, "recover") {
			foundNotice = true
			break
		}
	}
	if !foundNotice {
		t.Fatalf("expected corruption recovery warning in activity.list, got %+v", actResp.Activities)
	}

	var shutdown ipc.ShutdownResult
	if err := client.Call(context.Background(), ipc.MethodDaemonShutdown, nil, &shutdown); err != nil {
		t.Fatalf("daemon.shutdown: %v", err)
	}
	if !shutdown.Stopping {
		t.Fatalf("shutdown.Stopping = false, want true")
	}

	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("Run returned error after shutdown: %v", err)
		}
	case <-time.After(12 * time.Second):
		cancel()
		t.Fatal("timed out waiting for Run to exit after daemon.shutdown")
	}

	logBytes, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read log file: %v", err)
	}
	logLower := strings.ToLower(string(logBytes))
	if !strings.Contains(logLower, "corrupt") {
		t.Fatalf("expected corruption warning in log file, got %s", fmt.Sprintf("%q", logLower))
	}
}
