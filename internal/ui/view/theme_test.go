package view

import (
	"slices"
	"sync"
	"testing"

	"insync-alt/pkg/ipc"
)

func TestNormalizeThemeMode(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{in: "", want: ThemeSystem},
		{in: "   ", want: ThemeSystem},
		{in: "system", want: ThemeSystem},
		{in: " SYSTEM ", want: ThemeSystem},
		{in: "light", want: ThemeLight},
		{in: " Light ", want: ThemeLight},
		{in: "dark", want: ThemeDark},
		{in: " DARK ", want: ThemeDark},
		{in: "sepia", want: ThemeSystem},
	}
	for _, tc := range cases {
		if got := normalizeThemeMode(tc.in); got != tc.want {
			t.Fatalf("normalizeThemeMode(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestThemePreferencePersistenceRoundTrip(t *testing.T) {
	dir := t.TempDir()

	if got := loadThemePreferenceFromDir(""); got != ThemeSystem {
		t.Fatalf("loadThemePreferenceFromDir(\"\") = %q, want %q", got, ThemeSystem)
	}
	if got := loadThemePreferenceFromDir(dir); got != ThemeSystem {
		t.Fatalf("missing preference file = %q, want %q", got, ThemeSystem)
	}

	if err := saveThemePreferenceToDir(dir, ThemeDark); err != nil {
		t.Fatalf("saveThemePreferenceToDir(dark): %v", err)
	}
	if got := loadThemePreferenceFromDir(dir); got != ThemeDark {
		t.Fatalf("loaded after dark save = %q, want %q", got, ThemeDark)
	}

	if err := saveThemePreferenceToDir(dir, ThemeLight); err != nil {
		t.Fatalf("saveThemePreferenceToDir(light): %v", err)
	}
	if got := loadThemePreferenceFromDir(dir); got != ThemeLight {
		t.Fatalf("loaded after light save = %q, want %q", got, ThemeLight)
	}

	if err := saveThemePreferenceToDir(dir, "unknown-mode"); err != nil {
		t.Fatalf("saveThemePreferenceToDir(unknown-mode): %v", err)
	}
	if got := loadThemePreferenceFromDir(dir); got != ThemeSystem {
		t.Fatalf("loaded after invalid save = %q, want %q", got, ThemeSystem)
	}
}

func TestDashboardHeaderThemeSelector(t *testing.T) {
	var (
		mu        sync.Mutex
		gotThemes []string
	)
	h := newViewTestHarness(t, TabOverview, Options{
		InitialTheme: ThemeSystem,
		SetTheme: func(mode string) {
			mu.Lock()
			gotThemes = append(gotThemes, mode)
			mu.Unlock()
		},
	}, func(req ipc.Request) (any, *ipc.RPCError) {
		switch req.Method {
		case ipc.MethodDaemonSubscribe:
			return ipc.SubscribeResult{Subscribed: true}, nil
		case ipc.MethodDaemonStatus:
			return ipc.DaemonStatusResult{State: "idle"}, nil
		case ipc.MethodAccountList:
			return ipc.AccountListResult{}, nil
		case ipc.MethodMappingList:
			return ipc.MappingListResult{}, nil
		case ipc.MethodConflictList:
			return ipc.ConflictListResult{}, nil
		case ipc.MethodActivityList:
			return ipc.ActivityListResult{}, nil
		default:
			return nil, &ipc.RPCError{Code: ipc.CodeMethodNotFound, Message: req.Method}
		}
	})
	t.Cleanup(func() {
		h.tt.SetDark(false)
		h.tt.SetLocale("")
	})
	h.tt.SetLocale(LocaleEn)
	h.tt.Frame()

	if !h.tt.HasExactText("System") {
		t.Fatalf("expected initial System theme label in header; texts=%v", h.tt.Texts())
	}

	h.selectOption("Theme", "Dark")
	h.tt.SetDark(true)
	h.tt.Frame()
	if !h.tt.HasExactText("Dark") {
		t.Fatalf("expected Dark theme label after selection; texts=%v", h.tt.Texts())
	}

	h.selectOption("Theme", "Light")
	h.tt.SetDark(false)
	h.tt.Frame()
	if !h.tt.HasExactText("Light") {
		t.Fatalf("expected Light theme label after selection; texts=%v", h.tt.Texts())
	}

	h.selectOption("Theme", "System")
	h.tt.Frame()
	if !h.tt.HasExactText("System") {
		t.Fatalf("expected System theme label after selection; texts=%v", h.tt.Texts())
	}

	mu.Lock()
	got := slices.Clone(gotThemes)
	mu.Unlock()
	want := []string{ThemeDark, ThemeLight, ThemeSystem}
	if !slices.Equal(got, want) {
		t.Fatalf("SetTheme calls = %v, want %v", got, want)
	}

	h.assertCleanGraph()
}
