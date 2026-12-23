package pathutil_test

import (
	"testing"
	"time"

	"insync-alt/internal/pathutil"
)

func TestNormalizeRelPath_NFCAndSlashes(t *testing.T) {
	got, err := pathutil.NormalizeRelPath("Cafe\u0301\\doc.txt")
	if err != nil {
		t.Fatalf("NormalizeRelPath unexpected error: %v", err)
	}
	want := "Caf\u00e9/doc.txt"
	if got != want {
		t.Fatalf("NormalizeRelPath got %q (%x), want %q (%x)", got, []byte(got), want, []byte(want))
	}

	got2, err := pathutil.NormalizeRelPath("./sub/dir\\file.txt")
	if err != nil {
		t.Fatalf("NormalizeRelPath unexpected error: %v", err)
	}
	if got2 != "sub/dir/file.txt" {
		t.Fatalf("NormalizeRelPath got %q, want %q", got2, "sub/dir/file.txt")
	}

	invalid := []string{
		"",
		".",
		"..",
		"../secret",
		"a/../b",
		"/abs",
		"C:\\abs",
		"c:/abs",
		"\\\\server\\share",
	}
	for _, in := range invalid {
		if out, err := pathutil.NormalizeRelPath(in); err == nil {
			t.Errorf("NormalizeRelPath(%q) succeeded with %q, expected error", in, out)
		}
	}
}

func TestNormKey(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"Sub/Report.TXT", "sub/report.txt"},
		{"Cafe\u0301/DOC.TXT", "caf\u00e9/doc.txt"},
	}
	for _, tc := range cases {
		if got := pathutil.NormKey(tc.in); got != tc.want {
			t.Errorf("NormKey(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestPathsOverlap(t *testing.T) {
	cases := []struct {
		a, b            string
		caseInsensitive bool
		want            bool
	}{
		{"D:\\Sync", "D:\\Sync", true, true},
		{"D:\\Sync", "d:\\sync\\work", true, true},
		{"d:\\sync\\work", "D:\\Sync", true, true},
		{"D:\\Sync\\", "d:\\sync", true, true},
		{"D:\\Sync", "D:\\Sync2", true, false},
		{"D:\\", "D:\\Sync", true, true},
		{"/home/user/Sync", "/home/user/Sync/sub", false, true},
		{"/home/user/Sync", "/home/user/sync/sub", false, false},
		{"/home/user/Sync", "/home/user/Sync2", false, false},
		{"/", "/sync", false, true},
		{"", "D:\\Sync", true, false},
	}
	for _, tc := range cases {
		if got := pathutil.PathsOverlap(tc.a, tc.b, tc.caseInsensitive); got != tc.want {
			t.Errorf("PathsOverlap(%q, %q, %v) = %v, want %v", tc.a, tc.b, tc.caseInsensitive, got, tc.want)
		}
	}
}

func TestConflictNames(t *testing.T) {
	ts := time.Date(2026, 12, 23, 14, 5, 9, 0, time.UTC)

	got := pathutil.LocalConflictName("notes/todo.md", "devbox", ts, nil)
	want := "notes/todo (conflict devbox 2026-12-23 140509).md"
	if got != want {
		t.Fatalf("LocalConflictName = %q, want %q", got, want)
	}

	existing := map[string]bool{
		"notes/todo (conflict devbox 2026-12-23 140509).md":   true,
		"notes/todo (conflict devbox 2026-12-23 140509)_2.md": true,
	}
	got2 := pathutil.LocalConflictName("notes/todo.md", "devbox", ts, func(p string) bool {
		return existing[p]
	})
	want2 := "notes/todo (conflict devbox 2026-12-23 140509)_3.md"
	if got2 != want2 {
		t.Fatalf("LocalConflictName collision = %q, want %q", got2, want2)
	}

	gotExtless := pathutil.LocalConflictName("Makefile", "devbox", ts, nil)
	wantExtless := "Makefile (conflict devbox 2026-12-23 140509)"
	if gotExtless != wantExtless {
		t.Fatalf("LocalConflictName extensionless = %q, want %q", gotExtless, wantExtless)
	}

	gotSanitized := pathutil.LocalConflictName("todo.md", "dev:box/1*?", ts, nil)
	for i := 0; i < len(gotSanitized); i++ {
		if gotSanitized[i] == ':' {
			t.Fatalf("LocalConflictName contains colon: %q", gotSanitized)
		}
	}

	gotCloud := pathutil.CloudConflictName("notes/todo.md", ts, nil)
	wantCloud := "notes/todo (cloud conflict 2026-12-23 140509).md"
	if gotCloud != wantCloud {
		t.Fatalf("CloudConflictName = %q, want %q", gotCloud, wantCloud)
	}

	cloudExisting := map[string]bool{
		"notes/todo (cloud conflict 2026-12-23 140509).md": true,
	}
	gotCloud2 := pathutil.CloudConflictName("notes/todo.md", ts, func(p string) bool {
		return cloudExisting[p]
	})
	wantCloud2 := "notes/todo (cloud conflict 2026-12-23 140509)_2.md"
	if gotCloud2 != wantCloud2 {
		t.Fatalf("CloudConflictName collision = %q, want %q", gotCloud2, wantCloud2)
	}

	for _, c := range []string{got, got2, gotExtless, gotSanitized, gotCloud, gotCloud2} {
		for i := 0; i < len(c); i++ {
			if c[i] == ':' {
				t.Errorf("conflict name %q contains ':'", c)
			}
		}
	}
}

func TestIsStagingTempName(t *testing.T) {
	if !pathutil.IsStagingTempName(".insync-alt.tmp.abc") {
		t.Errorf("expected .insync-alt.tmp.abc to be staging temp name")
	}
	if pathutil.IsStagingTempName("file.tmp") {
		t.Errorf("expected file.tmp not to be staging temp name")
	}
	if pathutil.IsStagingTempName(".insync-alt.tmp.") {
		t.Errorf("expected .insync-alt.tmp. without uuid not to be staging temp name")
	}
}
