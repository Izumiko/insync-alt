package view

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/egoist/mygo"
	"github.com/egoist/mygo/i18n"
)

const uiConfigFileName = "config.json"

type uiConfig struct {
	Locale string `json:"locale"`
	Theme  string `json:"theme"`
}

func defaultUIConfig() uiConfig {
	return uiConfig{
		Locale: "",
		Theme:  ThemeSystem,
	}
}

func normalizeLocalePreference(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	norm := i18n.Normalize(trimmed)
	if norm == "" {
		return ""
	}
	switch i18n.Base(norm) {
	case "zh":
		return LocaleZh
	case "en":
		return LocaleEn
	default:
		return ""
	}
}

func normalizeUIConfig(cfg uiConfig) uiConfig {
	return uiConfig{
		Locale: normalizeLocalePreference(cfg.Locale),
		Theme:  normalizeThemeMode(cfg.Theme),
	}
}

func uiConfigPath(dir string) string {
	return filepath.Join(dir, uiConfigFileName)
}

func defaultUIConfigDir() string {
	dir, err := mygo.App.Path(mygo.PathUserData)
	if err != nil {
		return ""
	}
	return dir
}

func loadUIConfigFromDir(dir string) uiConfig {
	if strings.TrimSpace(dir) == "" {
		return defaultUIConfig()
	}
	data, err := os.ReadFile(uiConfigPath(dir))
	if err != nil {
		return defaultUIConfig()
	}
	var cfg uiConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		return defaultUIConfig()
	}
	return normalizeUIConfig(cfg)
}

func saveUIConfigToDir(dir string, cfg uiConfig) error {
	if strings.TrimSpace(dir) == "" {
		return nil
	}
	norm := normalizeUIConfig(cfg)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(norm, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')

	target := uiConfigPath(dir)
	tmp := target + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

type uiConfigStore struct {
	mu  sync.Mutex
	dir string
}

func newUIConfigStore(dir string) *uiConfigStore {
	return &uiConfigStore{dir: strings.TrimSpace(dir)}
}

func (s *uiConfigStore) update(fn func(*uiConfig)) error {
	if s == nil || s.dir == "" || fn == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	cfg := loadUIConfigFromDir(s.dir)
	fn(&cfg)
	return saveUIConfigToDir(s.dir, cfg)
}
