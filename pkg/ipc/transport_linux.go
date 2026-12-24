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
	"sync"
)

// DefaultEndpoint returns the per-user Unix domain socket endpoint.
func DefaultEndpoint() (string, error) {
	if dir := strings.TrimSpace(os.Getenv("XDG_RUNTIME_DIR")); dir != "" {
		return filepath.Join(dir, "insync-alt", "syncd.sock"), nil
	}
	return filepath.Join("/tmp", fmt.Sprintf("insync-alt-%d", os.Getuid()), "syncd.sock"), nil
}

// Listen creates a 0600 Unix domain socket inside a 0700 directory, safely cleaning up stale sockets.
func Listen(endpoint string) (net.Listener, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return nil, errors.New("ipc: endpoint must not be empty")
	}

	dir := filepath.Dir(endpoint)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("ipc: create socket directory: %w", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, fmt.Errorf("ipc: chmod socket directory: %w", err)
	}

	if fi, err := os.Lstat(endpoint); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("ipc: refusing to remove non-socket path %q", endpoint)
		}
		if conn, dialErr := net.DialTimeout("unix", endpoint, dialProbeTimeout); dialErr == nil {
			_ = conn.Close()
			return nil, ErrEndpointInUse
		} else if errors.Is(dialErr, os.ErrPermission) {
			return nil, fmt.Errorf("ipc: socket %q inaccessible: %w", endpoint, dialErr)
		}
		if err := os.Remove(endpoint); err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("ipc: remove stale socket: %w", err)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("ipc: stat socket path: %w", err)
	}

	ln, err := net.Listen("unix", endpoint)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(endpoint, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(endpoint)
		return nil, fmt.Errorf("ipc: chmod socket: %w", err)
	}
	return &unixListener{
		Listener: ln,
		path:     endpoint,
	}, nil
}

// Dial connects to the Unix domain socket at endpoint respecting ctx cancellation.
func Dial(ctx context.Context, endpoint string) (net.Conn, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return nil, errors.New("ipc: endpoint must not be empty")
	}
	var d net.Dialer
	return d.DialContext(ctx, "unix", endpoint)
}

type unixListener struct {
	net.Listener
	path      string
	closeOnce sync.Once
	closeErr  error
}

func (l *unixListener) Close() error {
	l.closeOnce.Do(func() {
		l.closeErr = l.Listener.Close()
		if err := os.Remove(l.path); err != nil && !errors.Is(err, os.ErrNotExist) && l.closeErr == nil {
			l.closeErr = err
		}
	})
	return l.closeErr
}
