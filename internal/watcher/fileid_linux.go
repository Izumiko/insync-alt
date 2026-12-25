//go:build linux

package watcher

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"
)

// FileID returns a device-scoped inode identifier preserved across renames.
func FileID(path string) (string, error) {
	if path == "" {
		return "", errors.New("watcher: empty path")
	}
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		return "", fmt.Errorf("watcher: lstat %q: %w", path, err)
	}
	return fmt.Sprintf("%x:%x", st.Dev, st.Ino), nil
}
