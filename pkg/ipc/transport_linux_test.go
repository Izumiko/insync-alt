//go:build linux

package ipc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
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
