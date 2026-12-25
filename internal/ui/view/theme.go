package view

import (
	"os"
	"path/filepath"
	"strings"

	"github.com/egoist/mygo"
)

const (
	ThemeSystem = "system"
	ThemeLight  = "light"
	ThemeDark   = "dark"
)

var themeModes = []string{ThemeSystem, ThemeLight, ThemeDark}

func normalizeThemeMode(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ThemeLight:
		return ThemeLight
	case ThemeDark:
		return ThemeDark
	default:
		return ThemeSystem
	}
}

func friendlyThemeMode(raw string) string {
	switch normalizeThemeMode(raw) {
	case ThemeLight:
		return tr("theme.light")
	case ThemeDark:
		return tr("theme.dark")
	default:
		return tr("theme.system")
	}
}

func themePrefPath(dir string) string {
	return filepath.Join(dir, "theme")
}

func loadThemePreferenceFromDir(dir string) string {
	if strings.TrimSpace(dir) == "" {
		return ThemeSystem
	}
	data, err := os.ReadFile(themePrefPath(dir))
	if err != nil {
		return ThemeSystem
	}
	return normalizeThemeMode(string(data))
}

func saveThemePreferenceToDir(dir, mode string) error {
	if strings.TrimSpace(dir) == "" {
		return nil
	}
	norm := normalizeThemeMode(mode)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	return os.WriteFile(themePrefPath(dir), []byte(norm+"\n"), 0o644)
}

func defaultThemePrefDir() string {
	dir, err := mygo.App.Path(mygo.PathUserData)
	if err != nil {
		return ""
	}
	return dir
}
