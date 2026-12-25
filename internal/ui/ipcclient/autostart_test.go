package ipcclient

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"insync-alt/pkg/ipc"
)

func TestMain(m *testing.M) {
	if os.Getenv("INSYNC_ALT_TEST_SYNCD_STUB") == "1" {
		os.Exit(runHelperSyncdStub(os.Args[1:]))
	}
	os.Exit(m.Run())
}

func runHelperSyncdStub(args []string) int {
	var endpoint string
	for i := 0; i < len(args); i++ {
		if args[i] == "--endpoint" && i+1 < len(args) {
			endpoint = args[i+1]
			i++
		} else if strings.HasPrefix(args[i], "--endpoint=") {
			endpoint = strings.TrimPrefix(args[i], "--endpoint=")
		}
	}
	if endpoint == "" {
		return 2
	}

	if pidFile := os.Getenv("INSYNC_ALT_TEST_SYNCD_PIDFILE"); pidFile != "" {
		_ = os.WriteFile(pidFile, []byte(strconv.Itoa(os.Getpid())), 0o600)
	}

	ln, err := ipc.Listen(endpoint)
	if err != nil {
		return 3
	}
	defer func() { _ = ln.Close() }()

	for {
		conn, err := ln.Accept()
		if err != nil {
			return 0
		}
		go serveStubConn(conn, endpoint)
	}
}

func serveStubConn(conn interface {
	Read([]byte) (int, error)
	Write([]byte) (int, error)
	Close() error
}, endpoint string) {
	codec := ipc.NewCodec(conn)
	defer func() { _ = codec.Close() }()
	for {
		raw, err := codec.ReadRawFrame()
		if err != nil {
			return
		}
		var req ipc.Request
		if err := json.Unmarshal(raw, &req); err != nil {
			continue
		}
		var res any
		switch req.Method {
		case ipc.MethodDaemonPing:
			res = ipc.PingResult{OK: true, Version: "stub", PID: os.Getpid(), ServerTime: time.Now().UTC()}
		case ipc.MethodDaemonSubscribe:
			res = ipc.SubscribeResult{Subscribed: true}
		case ipc.MethodDaemonStatus:
			res = ipc.DaemonStatusResult{State: "idle", Version: "stub", PID: os.Getpid(), Endpoint: endpoint}
		case ipc.MethodAccountList:
			res = ipc.AccountListResult{}
		case ipc.MethodMappingList:
			res = ipc.MappingListResult{}
		case ipc.MethodConflictList:
			res = ipc.ConflictListResult{}
		case ipc.MethodActivityList:
			res = ipc.ActivityListResult{}
		default:
			res = struct{}{}
		}
		data, _ := json.Marshal(res)
		if err := codec.WriteJSON(ipc.Response{
			JSONRPC: ipc.JSONRPCVersion,
			ID:      req.ID,
			Result:  data,
		}); err != nil {
			return
		}
	}
}

func testEndpoint(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		return `\\.\pipe\insync-alt-test-` + uuid.NewString()
	}
	return filepath.Join(t.TempDir(), "syncd.sock")
}

func writeFakeBinary(t *testing.T, path string) {
	t.Helper()
	if err := os.WriteFile(path, []byte("fake"), 0o755); err != nil {
		t.Fatalf("write fake binary %s: %v", path, err)
	}
}

func TestAutostartSpawnsDetachedAndHandlesMissingBinary(t *testing.T) {
	binName := "syncd"
	if runtime.GOOS == "windows" {
		binName = "syncd.exe"
	}

	// (a) Verify ResolveSyncdBinary preference order: explicit -> sibling -> PATH.
	t.Run("ResolvePreferenceOrder", func(t *testing.T) {
		dir := t.TempDir()
		explicit := filepath.Join(dir, "explicit-"+binName)
		writeFakeBinary(t, explicit)

		pathDir := t.TempDir()
		pathBin := filepath.Join(pathDir, binName)
		writeFakeBinary(t, pathBin)
		t.Setenv("PATH", pathDir)

		exe, err := os.Executable()
		if err != nil {
			t.Fatalf("os.Executable failed: %v", err)
		}
		sibling := filepath.Join(filepath.Dir(exe), binName)
		writeFakeBinary(t, sibling)
		t.Cleanup(func() { _ = os.Remove(sibling) })

		got, err := ResolveSyncdBinary(explicit)
		if err != nil {
			t.Fatalf("explicit resolve failed: %v", err)
		}
		if got != explicit {
			t.Fatalf("expected explicit %q, got %q", explicit, got)
		}

		got, err = ResolveSyncdBinary("")
		if err != nil {
			t.Fatalf("sibling resolve failed: %v", err)
		}
		if got != sibling {
			t.Fatalf("expected sibling %q, got %q", sibling, got)
		}

		if err := os.Remove(sibling); err != nil {
			t.Fatalf("remove sibling failed: %v", err)
		}
		got, err = ResolveSyncdBinary("")
		if err != nil {
			t.Fatalf("PATH resolve failed: %v", err)
		}
		if !strings.EqualFold(filepath.Clean(got), filepath.Clean(pathBin)) {
			t.Fatalf("expected PATH %q, got %q", pathBin, got)
		}

		t.Setenv("PATH", t.TempDir())
		if _, err := ResolveSyncdBinary(""); err == nil {
			t.Fatal("expected error when syncd is absent everywhere")
		}
	})

	// (b) Autostart spawns detached helper process, connects & hydrates, and survives client.Close().
	t.Run("SpawnsDetachedAndSurvivesClose", func(t *testing.T) {
		endpoint := testEndpoint(t)
		pidFile := filepath.Join(t.TempDir(), "stub.pid")
		t.Setenv("INSYNC_ALT_TEST_SYNCD_STUB", "1")
		t.Setenv("INSYNC_ALT_TEST_SYNCD_PIDFILE", pidFile)

		var childPID int
		t.Cleanup(func() {
			if childPID <= 0 {
				if raw, err := os.ReadFile(pidFile); err == nil {
					if pid, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil {
						childPID = pid
					}
				}
			}
			if childPID > 0 {
				if proc, err := os.FindProcess(childPID); err == nil {
					_ = proc.Kill()
					_, _ = proc.Wait()
				}
			}
		})

		c := New(Options{
			Endpoint:         endpoint,
			SyncdBin:         os.Args[0],
			NoAutostart:      false,
			AutostartTimeout: 5 * time.Second,
			ReconnectBase:    50 * time.Millisecond,
			ReconnectMax:     200 * time.Millisecond,
		})

		if err := c.Start(context.Background()); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		snap := c.Snapshot()
		if !snap.Connected || snap.Status.Version != "stub" {
			t.Fatalf("expected connected stub snapshot, got %+v", snap)
		}
		childPID = snap.Status.PID
		if childPID <= 0 || childPID == os.Getpid() {
			t.Fatalf("expected separate child PID, got %d (self=%d)", childPID, os.Getpid())
		}

		// Close client; spawned stub MUST remain alive and reachable.
		if err := c.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		probeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		probeClient, err := ipc.DialClient(probeCtx, endpoint)
		if err != nil {
			t.Fatalf("expected stub process to survive client.Close(), dial failed: %v", err)
		}
		var ping ipc.PingResult
		if err := probeClient.Call(probeCtx, ipc.MethodDaemonPing, nil, &ping); err != nil {
			_ = probeClient.Close()
			t.Fatalf("ping surviving stub failed: %v", err)
		}
		_ = probeClient.Close()
		if !ping.OK || ping.PID != childPID {
			t.Fatalf("unexpected ping from surviving stub: %+v (want PID %d)", ping, childPID)
		}
	})

	// (c) Missing binary records a clear LastError without panicking.
	t.Run("MissingBinaryRecordsLastError", func(t *testing.T) {
		endpoint := testEndpoint(t)
		missing := filepath.Join(t.TempDir(), "does-not-exist-"+binName)
		c := New(Options{
			Endpoint:         endpoint,
			SyncdBin:         missing,
			NoAutostart:      false,
			AutostartTimeout: 500 * time.Millisecond,
			ReconnectBase:    100 * time.Millisecond,
			ReconnectMax:     200 * time.Millisecond,
		})
		if err := c.Start(context.Background()); err != nil {
			t.Fatalf("Start should return nil in disconnected-retrying mode, got: %v", err)
		}
		defer func() { _ = c.Close() }()

		snap := c.Snapshot()
		if snap.Connected {
			t.Fatal("expected Connected=false when binary is missing")
		}
		if snap.LastError == "" || !strings.Contains(strings.ToLower(snap.LastError), "syncd") {
			t.Fatalf("expected clear LastError mentioning syncd, got %q", snap.LastError)
		}
	})
}
