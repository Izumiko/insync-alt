//go:build linux

package ipc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestLinuxDefaultEndpointEnvAndFallback(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "/run/user/1234")
	ep, err := DefaultEndpoint()
	if err != nil {
		t.Fatalf("DefaultEndpoint with XDG_RUNTIME_DIR: %v", err)
	}
	want := filepath.Join("/run/user/1234", "insync-alt", "syncd.sock")
	if ep != want {
		t.Fatalf("expected %q, got %q", want, ep)
	}

	t.Setenv("XDG_RUNTIME_DIR", "")
	ep, err = DefaultEndpoint()
	if err != nil {
		t.Fatalf("DefaultEndpoint fallback: %v", err)
	}
	wantFallback := fmt.Sprintf("/tmp/insync-alt-%d/syncd.sock", os.Getuid())
	if ep != wantFallback {
		t.Fatalf("expected %q, got %q", wantFallback, ep)
	}
}

func TestLinuxListenPermissionsAndStaleSocket(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "sockdir")
	ep := filepath.Join(dir, "syncd.sock")

	ln, err := Listen(ep)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}

	dirInfo, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if perm := dirInfo.Mode().Perm(); perm != 0o700 {
		t.Fatalf("expected dir perm 0700, got %o", perm)
	}

	sockInfo, err := os.Lstat(ep)
	if err != nil {
		t.Fatalf("lstat socket: %v", err)
	}
	if perm := sockInfo.Mode().Perm(); perm != 0o600 {
		t.Fatalf("expected socket perm 0600, got %o", perm)
	}

	// Second Listen while active must return ErrEndpointInUse.
	if ln2, err := Listen(ep); err == nil {
		_ = ln2.Close()
		t.Fatalf("expected ErrEndpointInUse on active socket")
	} else if !errors.Is(err, ErrEndpointInUse) {
		t.Fatalf("expected ErrEndpointInUse, got %v", err)
	}

	// Dial round-trip (ignore empty probe connection from the second Listen).
	done := make(chan error, 1)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				done <- err
				return
			}
			buf := make([]byte, 4)
			n, err := conn.Read(buf)
			if err != nil || n == 0 {
				_ = conn.Close()
				continue
			}
			_, err = conn.Write(buf[:n])
			_ = conn.Close()
			done <- err
			return
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	conn, err := Dial(ctx, ep)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if _, err := conn.Write([]byte("pong")); err != nil {
		t.Fatalf("Write: %v", err)
	}
	buf := make([]byte, 4)
	if _, err := conn.Read(buf); err != nil {
		t.Fatalf("Read: %v", err)
	}
	_ = conn.Close()
	if err := <-done; err != nil {
		t.Fatalf("accept/echo: %v", err)
	}
	if string(buf) != "pong" {
		t.Fatalf("expected pong, got %q", string(buf))
	}

	if err := ln.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Create a stale socket file by binding and not unlinking via raw syscall/listener trick.
	stalePath := filepath.Join(dir, "stale.sock")
	rawLn, err := net.Listen("unix", stalePath)
	if err != nil {
		t.Fatalf("raw listen: %v", err)
	}
	if ul, ok := rawLn.(*net.UnixListener); ok {
		ul.SetUnlinkOnClose(false)
	}
	if err := rawLn.Close(); err != nil {
		t.Fatalf("raw close: %v", err)
	}

	lnStale, err := Listen(stalePath)
	if err != nil {
		t.Fatalf("Listen over stale socket failed: %v", err)
	}
	_ = lnStale.Close()

	// Refuse to unlink a regular file at endpoint path.
	regPath := filepath.Join(dir, "regular.sock")
	if err := os.WriteFile(regPath, []byte("keep-me"), 0o600); err != nil {
		t.Fatalf("write regular file: %v", err)
	}
	if lnReg, err := Listen(regPath); err == nil {
		_ = lnReg.Close()
		t.Fatalf("expected Listen to refuse regular file")
	}
	data, err := os.ReadFile(regPath)
	if err != nil {
		t.Fatalf("regular file was deleted or unreadable: %v", err)
	}
	if string(data) != "keep-me" {
		t.Fatalf("regular file content modified: %q", string(data))
	}
}

func TestLinuxListenPreservesExistingSharedDirMode(t *testing.T) {
	base := t.TempDir()

	sharedDir := filepath.Join(base, "shared-parent")
	if err := os.Mkdir(sharedDir, 0o755); err != nil {
		t.Fatalf("mkdir sharedDir: %v", err)
	}
	if err := os.Chmod(sharedDir, 0o755); err != nil {
		t.Fatalf("chmod sharedDir: %v", err)
	}
	sharedEP := filepath.Join(sharedDir, "syncd.sock")
	lnShared, err := Listen(sharedEP)
	if err != nil {
		t.Fatalf("Listen shared: %v", err)
	}
	defer lnShared.Close()

	fi, err := os.Stat(sharedDir)
	if err != nil {
		t.Fatalf("stat sharedDir: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o755 {
		t.Fatalf("sharedDir perm = %o, want 0755", perm)
	}
	sfi, err := os.Lstat(sharedEP)
	if err != nil {
		t.Fatalf("lstat sharedEP: %v", err)
	}
	if perm := sfi.Mode().Perm(); perm != 0o600 {
		t.Fatalf("sharedEP perm = %o, want 0600", perm)
	}

	dedicatedDir := filepath.Join(base, fmt.Sprintf("insync-alt-%d", os.Getuid()))
	if err := os.Mkdir(dedicatedDir, 0o755); err != nil {
		t.Fatalf("mkdir dedicatedDir: %v", err)
	}
	if err := os.Chmod(dedicatedDir, 0o755); err != nil {
		t.Fatalf("chmod dedicatedDir: %v", err)
	}
	dedicatedEP := filepath.Join(dedicatedDir, "syncd.sock")
	lnDedicated, err := Listen(dedicatedEP)
	if err != nil {
		t.Fatalf("Listen dedicated: %v", err)
	}
	defer lnDedicated.Close()

	dfi, err := os.Stat(dedicatedDir)
	if err != nil {
		t.Fatalf("stat dedicatedDir: %v", err)
	}
	if perm := dfi.Mode().Perm(); perm != 0o700 {
		t.Fatalf("dedicatedDir perm = %o, want 0700", perm)
	}

	newDir := filepath.Join(base, "newly-created")
	newEP := filepath.Join(newDir, "syncd.sock")
	lnNew, err := Listen(newEP)
	if err != nil {
		t.Fatalf("Listen newDir: %v", err)
	}
	defer lnNew.Close()

	nfi, err := os.Stat(newDir)
	if err != nil {
		t.Fatalf("stat newDir: %v", err)
	}
	if perm := nfi.Mode().Perm(); perm != 0o700 {
		t.Fatalf("newDir perm = %o, want 0700", perm)
	}
}

type fakeTimeoutError struct{}

func (fakeTimeoutError) Error() string   { return "i/o timeout" }
func (fakeTimeoutError) Timeout() bool   { return true }
func (fakeTimeoutError) Temporary() bool { return true }

func TestLinuxPrepareSocketPath_StaleOnlyUnlink(t *testing.T) {
	t.Run("classifySocketProbeError", func(t *testing.T) {
		tests := []struct {
			name        string
			dialErr     error
			wantStale   bool
			wantIs      error
			wantErrText string
		}{
			{
				name:      "econnrefused is stale",
				dialErr:   &net.OpError{Op: "dial", Net: "unix", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ECONNREFUSED}},
				wantStale: true,
			},
			{
				name:      "enoent is stale",
				dialErr:   &net.OpError{Op: "dial", Net: "unix", Err: &os.SyscallError{Syscall: "connect", Err: syscall.ENOENT}},
				wantStale: true,
			},
			{
				name:      "permission denied fails closed",
				dialErr:   &net.OpError{Op: "dial", Net: "unix", Err: &os.SyscallError{Syscall: "connect", Err: syscall.EACCES}},
				wantStale: false,
				wantIs:    os.ErrPermission,
			},
			{
				name:      "eagain returns endpoint in use",
				dialErr:   &net.OpError{Op: "dial", Net: "unix", Err: &os.SyscallError{Syscall: "connect", Err: syscall.EAGAIN}},
				wantStale: false,
				wantIs:    ErrEndpointInUse,
			},
			{
				name:      "ewouldblock returns endpoint in use",
				dialErr:   &net.OpError{Op: "dial", Net: "unix", Err: &os.SyscallError{Syscall: "connect", Err: syscall.EWOULDBLOCK}},
				wantStale: false,
				wantIs:    ErrEndpointInUse,
			},
			{
				name:      "deadline exceeded returns endpoint in use",
				dialErr:   context.DeadlineExceeded,
				wantStale: false,
				wantIs:    ErrEndpointInUse,
			},
			{
				name:      "net timeout returns endpoint in use",
				dialErr:   &net.OpError{Op: "dial", Net: "unix", Err: fakeTimeoutError{}},
				wantStale: false,
				wantIs:    ErrEndpointInUse,
			},
			{
				name:        "eintr fails closed without unlinking",
				dialErr:     &net.OpError{Op: "dial", Net: "unix", Err: &os.SyscallError{Syscall: "connect", Err: syscall.EINTR}},
				wantStale:   false,
				wantIs:      syscall.EINTR,
				wantErrText: "probe socket",
			},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				stale, err := classifySocketProbeError("/tmp/test.sock", tc.dialErr)
				if stale != tc.wantStale {
					t.Fatalf("stale = %v, want %v (err=%v)", stale, tc.wantStale, err)
				}
				if tc.wantStale && err != nil {
					t.Fatalf("expected nil error for stale socket, got %v", err)
				}
				if tc.wantIs != nil && !errors.Is(err, tc.wantIs) {
					t.Fatalf("errors.Is(%v, %v) = false", err, tc.wantIs)
				}
				if tc.wantErrText != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErrText)) {
					t.Fatalf("expected error containing %q, got %v", tc.wantErrText, err)
				}
			})
		}
	})

	t.Run("preserves socket file on non-stale errors", func(t *testing.T) {
		dir := t.TempDir()
		sockPath := filepath.Join(dir, "live.sock")
		rawLn, err := net.Listen("unix", sockPath)
		if err != nil {
			t.Fatalf("raw listen: %v", err)
		}
		defer rawLn.Close()

		nonStaleErrs := []struct {
			name    string
			dialErr error
			wantIs  error
		}{
			{name: "eagain", dialErr: syscall.EAGAIN, wantIs: ErrEndpointInUse},
			{name: "timeout", dialErr: fakeTimeoutError{}, wantIs: ErrEndpointInUse},
			{name: "permission", dialErr: os.ErrPermission, wantIs: os.ErrPermission},
			{name: "eintr", dialErr: syscall.EINTR, wantIs: syscall.EINTR},
		}
		for _, tc := range nonStaleErrs {
			t.Run(tc.name, func(t *testing.T) {
				err := prepareSocketPath(sockPath, func(string, string, time.Duration) (net.Conn, error) {
					return nil, tc.dialErr
				})
				if !errors.Is(err, tc.wantIs) {
					t.Fatalf("expected error matching %v, got %v", tc.wantIs, err)
				}
				if _, statErr := os.Lstat(sockPath); statErr != nil {
					t.Fatalf("socket file was unexpectedly removed on %s: %v", tc.name, statErr)
				}
			})
		}

		// Confirm ECONNREFUSED unlinks a stale socket file.
		stalePath := filepath.Join(dir, "stale.sock")
		staleLn, err := net.Listen("unix", stalePath)
		if err != nil {
			t.Fatalf("stale listen: %v", err)
		}
		if ul, ok := staleLn.(*net.UnixListener); ok {
			ul.SetUnlinkOnClose(false)
		}
		if err := staleLn.Close(); err != nil {
			t.Fatalf("stale close: %v", err)
		}
		if err := prepareSocketPath(stalePath, func(string, string, time.Duration) (net.Conn, error) {
			return nil, syscall.ECONNREFUSED
		}); err != nil {
			t.Fatalf("expected stale socket cleanup to succeed, got %v", err)
		}
		if _, statErr := os.Lstat(stalePath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected stale socket to be removed, lstat err=%v", statErr)
		}
	})
}
