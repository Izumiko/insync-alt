//go:build !windows

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
)

// InstanceLock holds an exclusive OS-level file lock ensuring a single syncd instance per dataDir.
type InstanceLock struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	released bool
}

// AcquireInstanceLock acquires a non-blocking exclusive flock on lockPath.
// The lock file is left on disk after Release to avoid inode replacement races between concurrent starters.
func AcquireInstanceLock(lockPath string) (*InstanceLock, error) {
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return nil, fmt.Errorf("syncd: create lock directory: %w", err)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("syncd: open lock file %q: %w", lockPath, err)
	}

	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%w: %s", ErrInstanceLocked, lockPath)
		}
		return nil, fmt.Errorf("syncd: lock %q: %w", lockPath, err)
	}

	return &InstanceLock{
		file: f,
		path: lockPath,
	}, nil
}

// Release unlocks and closes the underlying lock file handle. Calling Release more than once is safe.
func (l *InstanceLock) Release() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.released {
		return nil
	}
	l.released = true

	unlockErr := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	closeErr := l.file.Close()
	return errors.Join(unlockErr, closeErr)
}
