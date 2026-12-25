//go:build windows

package ipcclient

import (
	"syscall"

	"golang.org/x/sys/windows"
)

const syncdBinaryName = "syncd.exe"

func detachedSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{
		CreationFlags: windows.CREATE_NEW_PROCESS_GROUP | windows.CREATE_NO_WINDOW,
		HideWindow:    true,
	}
}
