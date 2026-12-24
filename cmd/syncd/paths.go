package main

import (
	"fmt"
	"os"
	"path"
	"strings"
)

const appDirName = "insync-alt"

// DefaultDirs resolves OS-appropriate default data and configuration directories.
// On Windows it checks LOCALAPPDATA and APPDATA before falling back to homeDir.
// On Unix platforms it checks XDG_DATA_HOME and XDG_CONFIG_HOME before falling back to homeDir.
func DefaultDirs(goos string, lookupEnv func(string) (string, bool), homeDir string) (dataDir, configDir string, err error) {
	if lookupEnv == nil {
		lookupEnv = os.LookupEnv
	}

	envOrEmpty := func(name string) string {
		v, ok := lookupEnv(name)
		if !ok {
			return ""
		}
		return strings.TrimSpace(v)
	}
	home := strings.TrimSpace(homeDir)

	if goos == "windows" {
		if base := envOrEmpty("LOCALAPPDATA"); base != "" {
			dataDir = joinWindowsPath(base, appDirName)
		} else if home != "" {
			dataDir = joinWindowsPath(home, "AppData", "Local", appDirName)
		} else {
			return "", "", fmt.Errorf("syncd: cannot determine default data directory for %s: LOCALAPPDATA and home directory are empty", goos)
		}

		if base := envOrEmpty("APPDATA"); base != "" {
			configDir = joinWindowsPath(base, appDirName)
		} else if home != "" {
			configDir = joinWindowsPath(home, "AppData", "Roaming", appDirName)
		} else {
			return "", "", fmt.Errorf("syncd: cannot determine default config directory for %s: APPDATA and home directory are empty", goos)
		}
		return dataDir, configDir, nil
	}

	if base := envOrEmpty("XDG_DATA_HOME"); base != "" {
		dataDir = joinUnixPath(base, appDirName)
	} else if home != "" {
		dataDir = joinUnixPath(home, ".local", "share", appDirName)
	} else {
		return "", "", fmt.Errorf("syncd: cannot determine default data directory for %s: XDG_DATA_HOME and home directory are empty", goos)
	}

	if base := envOrEmpty("XDG_CONFIG_HOME"); base != "" {
		configDir = joinUnixPath(base, appDirName)
	} else if home != "" {
		configDir = joinUnixPath(home, ".config", appDirName)
	} else {
		return "", "", fmt.Errorf("syncd: cannot determine default config directory for %s: XDG_CONFIG_HOME and home directory are empty", goos)
	}
	return dataDir, configDir, nil
}

func joinWindowsPath(base string, elems ...string) string {
	trimmed := strings.TrimRight(base, `\/`)
	parts := make([]string, 0, len(elems)+1)
	parts = append(parts, trimmed)
	for _, elem := range elems {
		parts = append(parts, strings.Trim(elem, `\/`))
	}
	return strings.Join(parts, `\`)
}

func joinUnixPath(base string, elems ...string) string {
	parts := make([]string, 0, len(elems)+1)
	parts = append(parts, strings.TrimRight(base, "/"))
	parts = append(parts, elems...)
	return path.Join(parts...)
}
