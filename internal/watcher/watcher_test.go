package watcher

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"testing/fstest"
	"time"

	"insync-alt/internal/ignore"
)

func TestFileID_PreservedAcrossRename(t *testing.T) {
	root := t.TempDir()
	aPath := filepath.Join(root, "a.txt")
	content := []byte("hello insync-alt file id")
	if err := os.WriteFile(aPath, content, 0o644); err != nil {
		t.Fatalf("WriteFile(a.txt): %v", err)
	}

	id1, err := FileID(aPath)
	if err != nil {
		t.Fatalf("FileID(a.txt): %v", err)
	}
	if id1 == "" {
		t.Fatal("FileID(a.txt) returned empty string")
	}

	subDir := filepath.Join(root, "sub")
	if err := os.MkdirAll(subDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(sub): %v", err)
	}
	dirID, err := FileID(subDir)
	if err != nil {
		t.Fatalf("FileID(sub): %v", err)
	}
	if dirID == "" {
		t.Fatal("FileID(sub) returned empty string")
	}

	bPath := filepath.Join(subDir, "b.txt")
	if err := os.Rename(aPath, bPath); err != nil {
		t.Fatalf("Rename(a.txt -> sub/b.txt): %v", err)
	}

	id2, err := FileID(bPath)
	if err != nil {
		t.Fatalf("FileID(sub/b.txt): %v", err)
	}
	if id1 != id2 {
		t.Fatalf("FileID changed across rename: before=%q after=%q", id1, id2)
	}

	gotHash, err := ComputeSHA256(bPath)
	if err != nil {
		t.Fatalf("ComputeSHA256(sub/b.txt): %v", err)
	}
	sum := sha256.Sum256(content)
	wantHash := hex.EncodeToString(sum[:])
	if gotHash != wantHash {
		t.Fatalf("ComputeSHA256 = %q, want %q", gotHash, wantHash)
	}
}

type faultTestFS struct {
	base            fstest.MapFS
	permDeniedPaths map[string]bool
	permReadDir     map[string]bool
	panicReadDir    map[string]bool
}

func (f *faultTestFS) Open(name string) (fs.File, error) {
	if f.permDeniedPaths[name] {
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrPermission}
	}
	return f.base.Open(name)
}

func (f *faultTestFS) Stat(name string) (fs.FileInfo, error) {
	if f.permDeniedPaths[name] {
		return nil, &fs.PathError{Op: "stat", Path: name, Err: fs.ErrPermission}
	}
	return f.base.Stat(name)
}

func (f *faultTestFS) ReadDir(name string) ([]fs.DirEntry, error) {
	if f.panicReadDir[name] {
		return nil, errors.New("unexpected ReadDir into symlink loop")
	}
	if f.permReadDir[name] {
		return nil, &fs.PathError{Op: "readdir", Path: name, Err: fs.ErrPermission}
	}
	entries, err := f.base.ReadDir(name)
	if err != nil {
		return nil, err
	}
	out := make([]fs.DirEntry, 0, len(entries))
	for _, entry := range entries {
		full := entry.Name()
		if name != "." && name != "" {
			full = name + "/" + entry.Name()
		}
		if f.permDeniedPaths[full] {
			out = append(out, permDirEntry{DirEntry: entry, path: full})
			continue
		}
		out = append(out, entry)
	}
	return out, nil
}

type permDirEntry struct {
	fs.DirEntry
	path string
}

func (p permDirEntry) Info() (fs.FileInfo, error) {
	return nil, &fs.PathError{Op: "stat", Path: p.path, Err: fs.ErrPermission}
}

func TestScanLocalTree_SkipsSymlinkLoopsAndRecordsWarnings(t *testing.T) {
	matcher, err := ignore.NewMatcher([]string{"*.log", "ignored_dir/"})
	if err != nil {
		t.Fatalf("NewMatcher: %v", err)
	}

	t.Run("deterministic_fs_symlink_cycle_and_permission_warnings", func(t *testing.T) {
		fsys := &faultTestFS{
			base: fstest.MapFS{
				"keep":                 {Mode: fs.ModeDir | 0o755},
				"keep/doc.txt":         {Data: []byte("valid"), Mode: 0o644},
				"keep/Cargo.lock":      {Data: []byte("lock"), Mode: 0o644},
				"loop":                 {Mode: fs.ModeDir | fs.ModeSymlink | 0o777},
				"loop/nested.txt":      {Data: []byte("never"), Mode: 0o644},
				"filelink":             {Mode: fs.ModeSymlink | 0o777},
				".insync-alt.tmp.999":  {Data: []byte("tmp"), Mode: 0o644},
				"ignored_dir":          {Mode: fs.ModeDir | 0o755},
				"ignored_dir/skip.txt": {Data: []byte("skip"), Mode: 0o644},
				"app.log":              {Data: []byte("log"), Mode: 0o644},
				"secret":               {Mode: fs.ModeDir | 0o755},
				"secret/locked.txt":    {Data: []byte("nope"), Mode: 0o644},
				"locked_dir":           {Mode: fs.ModeDir | 0o755},
			},
			permDeniedPaths: map[string]bool{
				"secret/locked.txt": true,
			},
			permReadDir: map[string]bool{
				"locked_dir": true,
			},
			panicReadDir: map[string]bool{
				"loop": true,
			},
		}

		entries, warnings, err := scanFS(context.Background(), fsys, matcher, nil)
		if err != nil {
			t.Fatalf("scanFS returned unexpected error: %v", err)
		}

		gotPaths := make(map[string]LocalEntry, len(entries))
		for _, e := range entries {
			gotPaths[e.RelPath] = e
			if e.ContentHash != "" {
				t.Errorf("expected stat-only scan with empty ContentHash for %q, got %q", e.RelPath, e.ContentHash)
			}
		}

		for _, want := range []string{"keep", "keep/doc.txt", "keep/Cargo.lock", "secret", "locked_dir"} {
			if _, ok := gotPaths[want]; !ok {
				t.Errorf("missing expected entry %q in scan output: %+v", want, gotPaths)
			}
		}
		for _, unwanted := range []string{
			"loop",
			"loop/nested.txt",
			"filelink",
			".insync-alt.tmp.999",
			"ignored_dir",
			"ignored_dir/skip.txt",
			"app.log",
			"secret/locked.txt",
		} {
			if _, ok := gotPaths[unwanted]; ok {
				t.Errorf("unexpected entry %q present in scan output", unwanted)
			}
		}

		var sawSymlinkWarn, sawPermFileWarn, sawPermDirWarn bool
		for _, w := range warnings {
			switch w.RelPath {
			case "loop", "filelink":
				sawSymlinkWarn = true
			case "secret/locked.txt":
				if errors.Is(w.Err, fs.ErrPermission) {
					sawPermFileWarn = true
				}
			case "locked_dir":
				if errors.Is(w.Err, fs.ErrPermission) {
					sawPermDirWarn = true
				}
			}
		}
		if !sawSymlinkWarn || !sawPermFileWarn || !sawPermDirWarn {
			t.Fatalf("expected symlink + file permission + dir permission warnings, got: %+v", warnings)
		}
	})

	t.Run("real_disk_scan_symlinks_and_ignores", func(t *testing.T) {
		root := t.TempDir()
		validDir := filepath.Join(root, "docs")
		if err := os.MkdirAll(validDir, 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		if err := os.WriteFile(filepath.Join(validDir, "notes.txt"), []byte("notes"), 0o644); err != nil {
			t.Fatalf("WriteFile(notes.txt): %v", err)
		}
		if err := os.WriteFile(filepath.Join(root, "Cargo.lock"), []byte("lock"), 0o644); err != nil {
			t.Fatalf("WriteFile(Cargo.lock): %v", err)
		}
		if err := os.WriteFile(filepath.Join(root, ".insync-alt.tmp.abc"), []byte("tmp"), 0o644); err != nil {
			t.Fatalf("WriteFile(tmp): %v", err)
		}
		if err := os.MkdirAll(filepath.Join(root, "ignored_dir"), 0o755); err != nil {
			t.Fatalf("MkdirAll(ignored_dir): %v", err)
		}
		if err := os.WriteFile(filepath.Join(root, "ignored_dir", "a.txt"), []byte("x"), 0o644); err != nil {
			t.Fatalf("WriteFile(ignored_dir/a.txt): %v", err)
		}

		// Exercise real os.Symlink loop when host privileges permit.
		symLoop := filepath.Join(root, "sym_loop")
		symCreated := false
		if err := os.Symlink(root, symLoop); err == nil {
			symCreated = true
			t.Cleanup(func() { _ = os.Remove(symLoop) })
		}

		// Exercise real Windows directory junction loop (works without admin privilege).
		junctionCreated := false
		if runtime.GOOS == "windows" {
			juncLoop := filepath.Join(root, "junc_loop")
			cmd := exec.Command("cmd", "/c", "mklink", "/J", juncLoop, root)
			if out, err := cmd.CombinedOutput(); err == nil {
				junctionCreated = true
				t.Cleanup(func() { _ = os.Remove(juncLoop) })
			} else {
				t.Logf("mklink /J skipped: %v (%s)", err, string(out))
			}
		}

		entries, warnings, err := ScanLocalTree(context.Background(), root, matcher)
		if err != nil {
			t.Fatalf("ScanLocalTree: %v", err)
		}

		got := make(map[string]LocalEntry, len(entries))
		for _, e := range entries {
			got[e.RelPath] = e
			if e.LocalFileID == "" {
				t.Errorf("expected non-empty LocalFileID for %q", e.RelPath)
			}
			if e.ContentHash != "" {
				t.Errorf("expected empty ContentHash on stat-only scan for %q, got %q", e.RelPath, e.ContentHash)
			}
		}

		for _, want := range []string{"docs", "docs/notes.txt", "Cargo.lock"} {
			if _, ok := got[want]; !ok {
				t.Errorf("missing expected real entry %q in %+v", want, got)
			}
		}
		for _, unwanted := range []string{".insync-alt.tmp.abc", "ignored_dir", "ignored_dir/a.txt", "sym_loop", "junc_loop"} {
			if _, ok := got[unwanted]; ok {
				t.Errorf("unexpected entry %q in scan output", unwanted)
			}
		}

		if symCreated || junctionCreated {
			if len(warnings) == 0 {
				t.Error("expected warning when skipping real symlink/junction loop")
			}
		}
	})
}

func collectEventsFor(ch <-chan Event, window time.Duration) []Event {
	var out []Event
	timer := time.NewTimer(window)
	defer timer.Stop()
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				return out
			}
			out = append(out, ev)
		case <-timer.C:
			return out
		}
	}
}

func waitForMatchingEvent(t *testing.T, ch <-chan Event, timeout time.Duration, match func(Event) bool) (Event, []Event) {
	t.Helper()
	var seen []Event
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatalf("events channel closed early; seen=%+v", seen)
			}
			seen = append(seen, ev)
			if match(ev) {
				return ev, seen
			}
		case <-deadline.C:
			t.Fatalf("timed out waiting for matching event after %s; seen=%+v", timeout, seen)
			return Event{}, seen
		}
	}
}

func TestWatcher_DebounceAndCoalesceEditDelete(t *testing.T) {
	root := t.TempDir()
	matcher, err := ignore.NewMatcher(nil)
	if err != nil {
		t.Fatalf("NewMatcher: %v", err)
	}

	w, err := New(root, matcher, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("watcher.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Watcher.Start: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// 1. Rapid 10x writes to doc.txt within 100ms -> single settled Create/Modify.
	docPath := filepath.Join(root, "doc.txt")
	for i := 0; i < 10; i++ {
		if err := os.WriteFile(docPath, []byte{byte('a' + i)}, 0o644); err != nil {
			t.Fatalf("WriteFile(doc.txt #%d): %v", i, err)
		}
		time.Sleep(8 * time.Millisecond)
	}

	ev, extra := waitForMatchingEvent(t, w.Events(), 3*time.Second, func(e Event) bool {
		return e.RelPath == "doc.txt"
	})
	if ev.Kind != EventCreate && ev.Kind != EventModify {
		t.Fatalf("doc.txt event kind = %q, want create or modify", ev.Kind)
	}
	if ev.FileID == "" {
		t.Fatal("expected non-empty FileID on doc.txt event")
	}
	// Ensure no duplicate events arrive after settling.
	tail := collectEventsFor(w.Events(), 700*time.Millisecond)
	docCount := 0
	for _, e := range append(extra, tail...) {
		if e.RelPath == "doc.txt" {
			docCount++
		}
	}
	if docCount != 1 {
		t.Fatalf("expected single settled event for doc.txt, got %d (first=%+v tail=%+v)", docCount, ev, tail)
	}

	// 2. Create -> Remove within 500ms debounce window -> single EventDelete (no stray create/modify).
	tmpDoc := filepath.Join(root, "transient.txt")
	if err := os.WriteFile(tmpDoc, []byte("short lived"), 0o644); err != nil {
		t.Fatalf("WriteFile(transient.txt): %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if err := os.Remove(tmpDoc); err != nil {
		t.Fatalf("Remove(transient.txt): %v", err)
	}

	// 3. Staging temp file -> zero events.
	stagePath := filepath.Join(root, ".insync-alt.tmp.1")
	if err := os.WriteFile(stagePath, []byte("staging"), 0o644); err != nil {
		t.Fatalf("WriteFile(staging): %v", err)
	}
	if err := os.Remove(stagePath); err != nil {
		t.Fatalf("Remove(staging): %v", err)
	}

	windowEvents := collectEventsFor(w.Events(), 1500*time.Millisecond)
	var transientEvents []Event
	for _, e := range windowEvents {
		if e.RelPath == ".insync-alt.tmp.1" {
			t.Fatalf("staging file emitted unexpected event: %+v", e)
		}
		if e.RelPath == "transient.txt" {
			transientEvents = append(transientEvents, e)
		}
	}
	if len(transientEvents) != 1 || transientEvents[0].Kind != EventDelete {
		t.Fatalf("expected single EventDelete for transient.txt, got: %+v", transientEvents)
	}
}

func TestWatcher_IgnoresSubdirAndWatchesNewSubdir(t *testing.T) {
	root := t.TempDir()
	matcher, err := ignore.NewMatcher([]string{"ignored_sub/", "*.log"})
	if err != nil {
		t.Fatalf("NewMatcher: %v", err)
	}

	w, err := New(root, matcher, 200*time.Millisecond)
	if err != nil {
		t.Fatalf("watcher.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Watcher.Start: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// Create ignored subdir + file inside it + ignored .log file -> zero events.
	ignDir := filepath.Join(root, "ignored_sub")
	if err := os.MkdirAll(ignDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(ignored_sub): %v", err)
	}
	if err := os.WriteFile(filepath.Join(ignDir, "secret.txt"), []byte("ignored"), 0o644); err != nil {
		t.Fatalf("WriteFile(ignored_sub/secret.txt): %v", err)
	}
	if err := os.WriteFile(filepath.Join(root, "debug.log"), []byte("log"), 0o644); err != nil {
		t.Fatalf("WriteFile(debug.log): %v", err)
	}

	// Create a new non-ignored subdir and nested file inside it.
	newSub := filepath.Join(root, "projects", "alpha")
	if err := os.MkdirAll(newSub, 0o755); err != nil {
		t.Fatalf("MkdirAll(projects/alpha): %v", err)
	}
	nestedFile := filepath.Join(newSub, "readme.md")
	if err := os.WriteFile(nestedFile, []byte("hello"), 0o644); err != nil {
		t.Fatalf("WriteFile(projects/alpha/readme.md): %v", err)
	}

	var got []Event
	got = append(got, collectEventsFor(w.Events(), 1200*time.Millisecond)...)
	var sawNested bool
	for _, e := range got {
		if e.RelPath == "ignored_sub" || e.RelPath == "ignored_sub/secret.txt" || e.RelPath == "debug.log" {
			t.Fatalf("ignored path emitted event: %+v", e)
		}
		if e.RelPath == "projects/alpha/readme.md" && (e.Kind == EventCreate || e.Kind == EventModify) {
			sawNested = true
		}
	}
	if !sawNested {
		t.Fatalf("expected nested file event for projects/alpha/readme.md, got: %+v", got)
	}

	// Also confirm subsequent writes inside the newly-watched subdir emit events.
	if err := os.WriteFile(nestedFile, []byte("hello updated"), 0o644); err != nil {
		t.Fatalf("WriteFile(update): %v", err)
	}
	ev, _ := waitForMatchingEvent(t, w.Events(), 2*time.Second, func(e Event) bool {
		return e.RelPath == "projects/alpha/readme.md"
	})
	if ev.Kind != EventModify && ev.Kind != EventCreate {
		t.Fatalf("unexpected kind on nested update: %+v", ev)
	}
}

func TestWatcher_RenameAndLifecycle(t *testing.T) {
	if _, err := New(filepath.Join(t.TempDir(), "missing"), nil, 0); err == nil {
		t.Fatal("expected error for nonexistent root")
	}

	root := t.TempDir()
	wNoStart, err := New(root, nil, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := wNoStart.Close(); err != nil {
		t.Fatalf("Close without Start: %v", err)
	}
	if err := wNoStart.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if err := wNoStart.Start(context.Background()); err == nil {
		t.Fatal("expected Start after Close to fail")
	}

	w, err := New(root, nil, 150*time.Millisecond)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := w.Start(ctx); err == nil {
		t.Fatal("expected second Start to fail")
	}
	t.Cleanup(func() { _ = w.Close() })

	aPath := filepath.Join(root, "alpha.txt")
	if err := os.WriteFile(aPath, []byte("rename me"), 0o644); err != nil {
		t.Fatalf("WriteFile(alpha.txt): %v", err)
	}
	created, _ := waitForMatchingEvent(t, w.Events(), 2*time.Second, func(e Event) bool {
		return e.RelPath == "alpha.txt"
	})
	if created.FileID == "" {
		t.Fatal("expected non-empty FileID on created alpha.txt")
	}

	bPath := filepath.Join(root, "beta.txt")
	if err := os.Rename(aPath, bPath); err != nil {
		t.Fatalf("Rename(alpha.txt -> beta.txt): %v", err)
	}
	renamed, seen := waitForMatchingEvent(t, w.Events(), 2*time.Second, func(e Event) bool {
		return e.RelPath == "beta.txt"
	})
	if renamed.Kind != EventRename || renamed.OldRelPath != "alpha.txt" || renamed.FileID != created.FileID {
		t.Fatalf("unexpected rename event: got %+v, want kind=rename old=alpha.txt fid=%q", renamed, created.FileID)
	}
	for _, e := range append(seen, collectEventsFor(w.Events(), 300*time.Millisecond)...) {
		if e.RelPath == "alpha.txt" && e.Kind == EventDelete {
			t.Fatalf("unexpected stray delete for renamed alpha.txt: %+v", e)
		}
	}
}
