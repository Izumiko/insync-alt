//go:build !windows

package ipcclient

import "syscall"

const syncdBinaryName = "syncd"

func detachedSysProcAttr() *syscall.SysProcAttr {
	return &syscall.SysProcAttr{
		Setsid: true,
	}
}
