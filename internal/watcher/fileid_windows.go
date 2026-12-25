//go:build windows

package watcher

import (
	"errors"
	"fmt"

	"golang.org/x/sys/windows"
)

// FileID returns a volume-scoped file or directory identifier preserved across renames.
func FileID(path string) (string, error) {
	if path == "" {
		return "", errors.New("watcher: empty path")
	}
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return "", fmt.Errorf("watcher: encode path %q: %w", path, err)
	}
	h, err := windows.CreateFile(
		p,
		0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil,
		windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT,
		0,
	)
	if err != nil {
		return "", fmt.Errorf("watcher: open %q: %w", path, err)
	}
	defer windows.CloseHandle(h)

	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		return "", fmt.Errorf("watcher: get file info %q: %w", path, err)
	}
	return fmt.Sprintf("%x:%x:%x", info.VolumeSerialNumber, info.FileIndexHigh, info.FileIndexLow), nil
}
