package ignore_test

import (
	"context"
	"os"
	"path/filepath"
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

func TestGitignoreLayersPrecedenceAndBOM(t *testing.T) {
	m, err := ignore.NewMatcherWithOptions(ignore.Options{
		GlobalRules:      []string{"*.bak", "global_only/"},
		MappingRules:     []string{"!.env", "!sub/force.log", "!reopened/"},
		RespectGitignore: true,
		GitignoreFiles: map[string][]string{
			"": {
				"\uFEFF# root gitignore",
				"*.log",
				".env",
				"dist/",
				"reopened/",
			},
			"sub": {
				"!keep.log",
				"/local_only.txt",
				"docs/drafts/",
				"force.log",
			},
			"star_dir": {
				"*",
			},
		},
	})
	if err != nil {
		t.Fatalf("NewMatcherWithOptions: %v", err)
	}

	cases := []struct {
		path  string
		isDir bool
		want  bool
	}{
		// Root .gitignore with BOM.
		{".gitignore", false, false},
		{"app.log", false, true},
		{"other/app.log", false, true},
		// Standalone !keep.log in sub/.gitignore negates parent *.log only inside sub/.
		{"sub/keep.log", false, false},
		{"other/keep.log", false, true},
		// Anchored /local_only.txt and docs/drafts/ relative to sub/.
		{"sub/local_only.txt", false, true},
		{"sub/deep/local_only.txt", false, false},
		{"sub/docs/drafts", true, true},
		{"sub/docs/drafts/a.md", false, true},
		{"sub/other/docs/drafts", true, false},
		// Mapping rules can override .gitignore (e.g. !.env, !sub/force.log, !reopened/).
		{".env", false, false},
		{"sub/force.log", false, false},
		{"reopened", true, false},
		{"reopened/ok.txt", false, false},
		// Git directory pruning: !dist/a.js would not help if dist/ is ignored; dist is ignored here.
		{"dist", true, true},
		{"dist/a.js", false, true},
		// sub/.gitignore with "*" never ignores "star_dir" itself, only its children.
		{"star_dir", true, false},
		{"star_dir/file.txt", false, true},
		// Global rules apply unless negated by .gitignore or mapping rules; defaults still apply.
		{"a.bak", false, true},
		{"global_only", true, true},
		{".DS_Store", false, true},
	}
	for _, tc := range cases {
		if got := m.ShouldIgnore(tc.path, tc.isDir); got != tc.want {
			t.Errorf("ShouldIgnore(%q, %v) = %v, want %v", tc.path, tc.isDir, got, tc.want)
		}
	}

	// Verify Git directory pruning when mapping negates child file without negating parent dir.
	mPrune, err := ignore.NewMatcherWithOptions(ignore.Options{
		RespectGitignore: true,
		GitignoreFiles:   map[string][]string{"": {"dist/"}},
		MappingRules:     []string{"!dist/a.js"},
	})
	if err != nil {
		t.Fatalf("NewMatcherWithOptions(prune): %v", err)
	}
	if !mPrune.ShouldIgnore("dist/a.js", false) {
		t.Fatal("expected dist/a.js to stay ignored when parent dir dist/ is ignored")
	}
}

func TestSyncignoreMarkersAndOverrides(t *testing.T) {
	m, err := ignore.NewMatcherWithOptions(ignore.Options{
		RespectSyncignore: true,
		SyncignoreDirs:    []string{"locked"},
		MappingRules:      []string{"!locked/", "!locked/important.txt"},
	})
	if err != nil {
		t.Fatalf("NewMatcherWithOptions: %v", err)
	}

	for _, tc := range []struct {
		path  string
		isDir bool
		want  bool
	}{
		{"locked", true, true},
		{"locked/.syncignore", false, true},
		{"locked/important.txt", false, true},
		{"locked/sub/file.txt", false, true},
		{"normal", true, false},
		{"normal/file.txt", false, false},
	} {
		if got := m.ShouldIgnore(tc.path, tc.isDir); got != tc.want {
			t.Errorf("ShouldIgnore(%q, %v) = %v, want %v", tc.path, tc.isDir, got, tc.want)
		}
	}
	if !m.IsSyncignoreDir("locked") || m.IsSyncignoreDir("normal") {
		t.Fatalf("unexpected IsSyncignoreDir results")
	}
	if !m.IsControlFile("locked/.syncignore") || m.IsControlFile("locked/.gitignore") {
		t.Fatalf("unexpected IsControlFile results when RespectSyncignore=true, RespectGitignore=false")
	}

	// Root .syncignore ignores everything.
	mRoot, err := ignore.NewMatcherWithOptions(ignore.Options{
		RespectSyncignore: true,
		SyncignoreDirs:    []string{""},
	})
	if err != nil {
		t.Fatalf("NewMatcherWithOptions(root): %v", err)
	}
	if !mRoot.IsSyncignoreDir("") {
		t.Fatal("expected root dir to be marked .syncignore")
	}
	if !mRoot.ShouldIgnore("anything.txt", false) || !mRoot.ShouldIgnore("sub", true) {
		t.Fatal("expected root .syncignore to ignore all children")
	}
}

func TestLoadMatcher_PrunesAndTracksEquality(t *testing.T) {
	root := t.TempDir()
	mustWrite := func(rel, content string) {
		t.Helper()
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("MkdirAll(%s): %v", rel, err)
		}
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatalf("WriteFile(%s): %v", rel, err)
		}
	}

	mustWrite(".gitignore", "build/\n*.tmp\n")
	mustWrite("build/.gitignore", "!keep.txt\n")
	mustWrite("build/keep.txt", "ignored because build/ is pruned\n")
	mustWrite("src/main.go", "package main\n")
	mustWrite("src/.gitignore", "*.gen.go\n")
	mustWrite("src/a.gen.go", "generated\n")
	mustWrite("secret/.syncignore", "")
	mustWrite("secret/sub/.gitignore", "!reveal.txt\n")
	mustWrite("secret/sub/reveal.txt", "must stay ignored\n")
	// A directory literally named .syncignore must NOT act as a file marker.
	if err := os.MkdirAll(filepath.Join(root, "dirmarker", ".syncignore"), 0o755); err != nil {
		t.Fatalf("MkdirAll dirmarker/.syncignore: %v", err)
	}
	mustWrite("dirmarker/ok.txt", "keep\n")

	opts := ignore.Options{
		RespectGitignore:  true,
		RespectSyncignore: true,
		MappingRules:      []string{"!dirmarker/ok.txt"},
	}
	m1, err := ignore.LoadMatcher(context.Background(), root, opts)
	if err != nil {
		t.Fatalf("LoadMatcher 1: %v", err)
	}
	m2, err := ignore.LoadMatcher(context.Background(), root, opts)
	if err != nil {
		t.Fatalf("LoadMatcher 2: %v", err)
	}
	if !m1.Equal(m2) {
		t.Fatal("expected identical LoadMatcher calls to be Equal")
	}

	for _, tc := range []struct {
		path  string
		isDir bool
		want  bool
	}{
		{"src/main.go", false, false},
		{"src/a.gen.go", false, true},
		{"build", true, true},
		{"build/keep.txt", false, true},
		{"secret", true, true},
		{"secret/sub/reveal.txt", false, true},
		{"dirmarker", true, false},
		{"dirmarker/ok.txt", false, false},
	} {
		if got := m1.ShouldIgnore(tc.path, tc.isDir); got != tc.want {
			t.Errorf("ShouldIgnore(%q, %v) = %v, want %v", tc.path, tc.isDir, got, tc.want)
		}
	}

	// Mutate .gitignore and verify Equal() becomes false and IsFreshGitignore detects the change.
	origInfo, err := os.Stat(filepath.Join(root, "src", ".gitignore"))
	if err != nil {
		t.Fatalf("Stat(src/.gitignore): %v", err)
	}
	if !m1.IsFreshGitignore("src/.gitignore", origInfo.Size(), origInfo.ModTime().UTC().UnixNano()) {
		t.Fatal("expected IsFreshGitignore=true for unchanged src/.gitignore")
	}
	mustWrite("src/.gitignore", "*.gen.go\n*.local\n")
	newInfo, err := os.Stat(filepath.Join(root, "src", ".gitignore"))
	if err != nil {
		t.Fatalf("Stat(updated src/.gitignore): %v", err)
	}
	if m1.IsFreshGitignore("src/.gitignore", newInfo.Size(), newInfo.ModTime().UTC().UnixNano()) {
		t.Fatal("expected IsFreshGitignore=false after src/.gitignore modification")
	}
	m3, err := ignore.LoadMatcher(context.Background(), root, opts)
	if err != nil {
		t.Fatalf("LoadMatcher 3: %v", err)
	}
	if m1.Equal(m3) {
		t.Fatal("expected Equal() = false after .gitignore modification")
	}
}
