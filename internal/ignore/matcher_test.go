package ignore_test

import (
	"testing"

	"insync-alt/internal/ignore"
)

func TestDefaultIgnores(t *testing.T) {
	rules := ignore.DefaultRules()
	if len(rules) == 0 {
		t.Fatal("DefaultRules returned empty slice")
	}

	m, err := ignore.NewMatcher(nil)
	if err != nil {
		t.Fatalf("NewMatcher(nil) error: %v", err)
	}

	ignored := []struct {
		path  string
		isDir bool
	}{
		{".insync-alt.tmp.123", false},
		{"sub/.insync-alt.tmp.abc", false},
		{".dropbox", false},
		{".dropbox.attr", false},
		{"~$report.docx", false},
		{"docs/~$notes.xlsx", false},
		{".~lock", false},
		{".DS_Store", false},
		{"sub/.ds_store", false},
		{"Thumbs.db", false},
		{"sub/thumbs.db", false},
		{"desktop.ini", false},
		{"sub/DESKTOP.INI", false},
	}
	for _, tc := range ignored {
		if !m.ShouldIgnore(tc.path, tc.isDir) {
			t.Errorf("ShouldIgnore(%q, %v) = false, want true", tc.path, tc.isDir)
		}
	}

	notIgnored := []struct {
		path  string
		isDir bool
	}{
		{"Cargo.lock", false},
		{"package-lock.json", false},
		{"go.sum", false},
		{"src/Cargo.lock", false},
		{"README.md", false},
	}
	for _, tc := range notIgnored {
		if m.ShouldIgnore(tc.path, tc.isDir) {
			t.Errorf("ShouldIgnore(%q, %v) = true, want false", tc.path, tc.isDir)
		}
	}
}

func TestCustomGitignoreRules(t *testing.T) {
	m, err := ignore.NewMatcher([]string{
		"*.log",
		"build/",
		"docs/drafts/",
		"!important.log",
		"!.insync-alt.tmp.*",
	})
	if err != nil {
		t.Fatalf("NewMatcher error: %v", err)
	}

	cases := []struct {
		path  string
		isDir bool
		want  bool
	}{
		{"app.log", false, true},
		{"sub/app.log", false, true},
		{"important.log", false, false},
		{"sub/important.log", false, false},
		{"build", true, true},
		{"build/out.bin", false, true},
		{"build", false, false},
		{"docs/drafts", true, true},
		{"docs/drafts/a.md", false, true},
		{"other/docs/drafts/a.md", false, false},
		{".insync-alt.tmp.123", false, true},
		{"nested/.insync-alt.tmp.999", false, true},
	}
	for _, tc := range cases {
		if got := m.ShouldIgnore(tc.path, tc.isDir); got != tc.want {
			t.Errorf("ShouldIgnore(%q, %v) = %v, want %v", tc.path, tc.isDir, got, tc.want)
		}
	}
}
