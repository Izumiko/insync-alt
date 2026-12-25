package view

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestNormalizeLocalePreference(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{in: "", want: ""},
		{in: "   ", want: ""},
		{in: "en", want: LocaleEn},
		{in: "en-US", want: LocaleEn},
		{in: " EN_GB ", want: LocaleEn},
		{in: "zh", want: LocaleZh},
		{in: "zh-CN", want: LocaleZh},
		{in: "zh-Hans", want: LocaleZh},
		{in: "zh_CN.UTF-8", want: LocaleZh},
		{in: "fr", want: ""},
		{in: "invalid-locale-???", want: ""},
	}
	for _, tc := range cases {
		if got := normalizeLocalePreference(tc.in); got != tc.want {
			t.Fatalf("normalizeLocalePreference(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestUIConfigPersistenceRoundTrip(t *testing.T) {
	if got := loadUIConfigFromDir(""); got != defaultUIConfig() {
		t.Fatalf("loadUIConfigFromDir(\"\") = %+v, want %+v", got, defaultUIConfig())
	}

	dir := t.TempDir()
	if got := loadUIConfigFromDir(dir); got != defaultUIConfig() {
		t.Fatalf("missing config.json = %+v, want %+v", got, defaultUIConfig())
	}

	if err := os.WriteFile(filepath.Join(dir, uiConfigFileName), []byte("{corrupt json"), 0o644); err != nil {
		t.Fatalf("write corrupt config: %v", err)
	}
	if got := loadUIConfigFromDir(dir); got != defaultUIConfig() {
		t.Fatalf("corrupt config.json = %+v, want %+v", got, defaultUIConfig())
	}

	want := uiConfig{Locale: LocaleZh, Theme: ThemeDark}
	if err := saveUIConfigToDir(dir, want); err != nil {
		t.Fatalf("saveUIConfigToDir: %v", err)
	}
	if got := loadUIConfigFromDir(dir); got != want {
		t.Fatalf("loaded after save = %+v, want %+v", got, want)
	}

	if err := saveUIConfigToDir(dir, uiConfig{Locale: "fr", Theme: "sepia"}); err != nil {
		t.Fatalf("saveUIConfigToDir(invalid): %v", err)
	}
	if got := loadUIConfigFromDir(dir); got != defaultUIConfig() {
		t.Fatalf("loaded after invalid save = %+v, want %+v", got, defaultUIConfig())
	}
}

func TestUIConfigStorePreservesOtherFieldsAndWritesOnlyConfigJSON(t *testing.T) {
	dir := t.TempDir()
	store := newUIConfigStore(dir)

	if err := store.update(func(c *uiConfig) {
		c.Theme = ThemeDark
	}); err != nil {
		t.Fatalf("update theme: %v", err)
	}
	if got := loadUIConfigFromDir(dir); got != (uiConfig{Locale: "", Theme: ThemeDark}) {
		t.Fatalf("after theme update = %+v, want {Locale:\"\", Theme:dark}", got)
	}

	if err := store.update(func(c *uiConfig) {
		c.Locale = LocaleZh
	}); err != nil {
		t.Fatalf("update locale: %v", err)
	}
	if got := loadUIConfigFromDir(dir); got != (uiConfig{Locale: LocaleZh, Theme: ThemeDark}) {
		t.Fatalf("after locale update = %+v, want {Locale:zh-Hans, Theme:dark}", got)
	}

	if err := store.update(func(c *uiConfig) {
		c.Theme = ThemeLight
	}); err != nil {
		t.Fatalf("update theme second time: %v", err)
	}
	if got := loadUIConfigFromDir(dir); got != (uiConfig{Locale: LocaleZh, Theme: ThemeLight}) {
		t.Fatalf("after second theme update = %+v, want {Locale:zh-Hans, Theme:light}", got)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%q): %v", dir, err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	if !slices.Equal(names, []string{uiConfigFileName}) {
		t.Fatalf("directory entries = %v, want only [%s]", names, uiConfigFileName)
	}
}
