//go:build windows

package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/windows"
)

// InstanceLock holds an exclusive OS-level file lock ensuring a single syncd instance per dataDir.
type InstanceLock struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	released bool
}

// AcquireInstanceLock acquires a non-blocking exclusive byte-range lock on lockPath.
// The lock file is left on disk after Release to avoid open/unlink races between concurrent starters.
func AcquireInstanceLock(lockPath string) (*InstanceLock, error) {
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return nil, fmt.Errorf("syncd: create lock directory: %w", err)
	}
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("syncd: open lock file %q: %w", lockPath, err)
	}

	var ol windows.Overlapped
	flags := uint32(windows.LOCKFILE_EXCLUSIVE_LOCK | windows.LOCKFILE_FAIL_IMMEDIATELY)
	if err := windows.LockFileEx(windows.Handle(f.Fd()), flags, 0, 1, 0, &ol); err != nil {
		_ = f.Close()
		if errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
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

	var ol windows.Overlapped
	unlockErr := windows.UnlockFileEx(windows.Handle(l.file.Fd()), 0, 1, 0, &ol)
	closeErr := l.file.Close()
	return errors.Join(unlockErr, closeErr)
}
