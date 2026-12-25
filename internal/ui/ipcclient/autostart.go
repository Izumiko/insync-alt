package ipcclient

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// ResolveSyncdBinary locates the syncd executable by checking explicit, then the
// sibling directory of the current executable, then PATH.
func ResolveSyncdBinary(explicit string) (string, error) {
	if trimmed := strings.TrimSpace(explicit); trimmed != "" {
		info, err := os.Stat(trimmed)
		if err != nil {
			return "", fmt.Errorf("ipcclient: syncd binary %q not found: %w", trimmed, err)
		}
		if info.IsDir() {
			return "", fmt.Errorf("ipcclient: syncd binary %q is a directory", trimmed)
		}
		return trimmed, nil
	}

	if exe, err := os.Executable(); err == nil {
		candidate := filepath.Join(filepath.Dir(exe), syncdBinaryName)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate, nil
		}
	}

	if found, err := exec.LookPath("syncd"); err == nil {
		return found, nil
	}
	return "", fmt.Errorf("ipcclient: syncd binary not found beside executable or in PATH")
}

func autostartSyncd(bin, endpoint string) error {
	cmd := exec.Command(bin, "--endpoint", endpoint)
	cmd.Stdin = nil
	cmd.Stdout = nil
	cmd.Stderr = nil
	cmd.SysProcAttr = detachedSysProcAttr()
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("ipcclient: start syncd %q: %w", bin, err)
	}
	_ = cmd.Process.Release()
	return nil
}
