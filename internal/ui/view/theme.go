package view

import (
	"strings"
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
