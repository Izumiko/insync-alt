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
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/fsnotify/fsnotify"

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

func TestWatcher_IgnoredDirDeleteTrailingSlash(t *testing.T) {
	root := t.TempDir()
	matcher, err := ignore.NewMatcher([]string{"ignored_dir/", "file_or_dir/"})
	if err != nil {
		t.Fatalf("NewMatcher: %v", err)
	}

	preIgnored := filepath.Join(root, "ignored_dir")
	if err := os.MkdirAll(preIgnored, 0o755); err != nil {
		t.Fatalf("MkdirAll(preIgnored): %v", err)
	}
	if err := os.WriteFile(filepath.Join(preIgnored, "existing.txt"), []byte("ignore"), 0o644); err != nil {
		t.Fatalf("WriteFile(existing.txt): %v", err)
	}

	w, err := New(root, matcher, 150*time.Millisecond)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() { _ = w.Close() })

	// Deleting a pre-existing directory matched by trailing-slash rule must emit zero events.
	if err := os.RemoveAll(preIgnored); err != nil {
		t.Fatalf("RemoveAll(preIgnored): %v", err)
	}
	if evs := collectEventsFor(w.Events(), 450*time.Millisecond); len(evs) != 0 {
		t.Fatalf("expected zero events when deleting pre-existing ignored dir, got: %+v", evs)
	}

	// Creating then deleting a directory matched by trailing-slash rule must emit zero events.
	if err := os.MkdirAll(preIgnored, 0o755); err != nil {
		t.Fatalf("MkdirAll(runtime ignored_dir): %v", err)
	}
	if err := os.WriteFile(filepath.Join(preIgnored, "new.txt"), []byte("ignore"), 0o644); err != nil {
		t.Fatalf("WriteFile(new.txt): %v", err)
	}
	time.Sleep(80 * time.Millisecond)
	if err := os.RemoveAll(preIgnored); err != nil {
		t.Fatalf("RemoveAll(runtime ignored_dir): %v", err)
	}
	if evs := collectEventsFor(w.Events(), 450*time.Millisecond); len(evs) != 0 {
		t.Fatalf("expected zero events when deleting runtime-created ignored dir, got: %+v", evs)
	}

	// A regular file sharing the same name as a directory-only rule ("file_or_dir/") is NOT ignored
	// and must still emit EventDelete when removed.
	filePath := filepath.Join(root, "file_or_dir")
	if err := os.WriteFile(filePath, []byte("not a dir"), 0o644); err != nil {
		t.Fatalf("WriteFile(file_or_dir): %v", err)
	}
	created, _ := waitForMatchingEvent(t, w.Events(), 2*time.Second, func(e Event) bool {
		return e.RelPath == "file_or_dir" && (e.Kind == EventCreate || e.Kind == EventModify)
	})
	if created.IsDir {
		t.Fatalf("expected IsDir=false for regular file file_or_dir: %+v", created)
	}
	if err := os.Remove(filePath); err != nil {
		t.Fatalf("Remove(file_or_dir): %v", err)
	}
	deleted, _ := waitForMatchingEvent(t, w.Events(), 2*time.Second, func(e Event) bool {
		return e.RelPath == "file_or_dir" && e.Kind == EventDelete
	})
	if deleted.IsDir {
		t.Fatalf("expected IsDir=false on delete of regular file file_or_dir: %+v", deleted)
	}
}

func TestWatcher_PendingRenameVanishAndSubdirDelete(t *testing.T) {
	t.Run("real_rename_then_immediate_remove", func(t *testing.T) {
		root := t.TempDir()
		w, err := New(root, nil, 250*time.Millisecond)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := w.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = w.Close() })

		aPath := filepath.Join(root, "a.txt")
		if err := os.WriteFile(aPath, []byte("origin"), 0o644); err != nil {
			t.Fatalf("WriteFile(a.txt): %v", err)
		}
		waitForMatchingEvent(t, w.Events(), 2*time.Second, func(e Event) bool {
			return e.RelPath == "a.txt"
		})

		bPath := filepath.Join(root, "b.txt")
		if err := os.Rename(aPath, bPath); err != nil {
			t.Fatalf("Rename(a.txt -> b.txt): %v", err)
		}
		time.Sleep(30 * time.Millisecond)
		if err := os.Remove(bPath); err != nil {
			t.Fatalf("Remove(b.txt): %v", err)
		}

		evs := collectEventsFor(w.Events(), 900*time.Millisecond)
		var sawDeleteA bool
		for _, e := range evs {
			if e.RelPath == "b.txt" {
				t.Fatalf("unexpected event for vanished rename destination b.txt: %+v (all=%+v)", e, evs)
			}
			if e.RelPath == "a.txt" && e.Kind == EventDelete {
				sawDeleteA = true
			}
		}
		if !sawDeleteA {
			t.Fatalf("expected EventDelete for a.txt, got: %+v", evs)
		}
	})

	t.Run("real_rename_into_subdir_then_remove_subdir", func(t *testing.T) {
		root := t.TempDir()
		subDir := filepath.Join(root, "sub")
		if err := os.MkdirAll(subDir, 0o755); err != nil {
			t.Fatalf("MkdirAll(sub): %v", err)
		}
		srcPath := filepath.Join(root, "src.txt")
		if err := os.WriteFile(srcPath, []byte("moving"), 0o644); err != nil {
			t.Fatalf("WriteFile(src.txt): %v", err)
		}

		w, err := New(root, nil, 250*time.Millisecond)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := w.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = w.Close() })

		// Seed src.txt knownFileID via a quick touch so rename pairs cleanly.
		if err := os.WriteFile(srcPath, []byte("moving-2"), 0o644); err != nil {
			t.Fatalf("WriteFile(src.txt update): %v", err)
		}
		waitForMatchingEvent(t, w.Events(), 2*time.Second, func(e Event) bool {
			return e.RelPath == "src.txt"
		})

		dstPath := filepath.Join(subDir, "dst.txt")
		if err := os.Rename(srcPath, dstPath); err != nil {
			t.Fatalf("Rename(src.txt -> sub/dst.txt): %v", err)
		}
		time.Sleep(30 * time.Millisecond)
		if err := os.RemoveAll(subDir); err != nil {
			t.Fatalf("RemoveAll(sub): %v", err)
		}

		evs := collectEventsFor(w.Events(), 900*time.Millisecond)
		var sawDeleteSrc, sawDeleteSub bool
		for _, e := range evs {
			if e.RelPath == "sub/dst.txt" {
				t.Fatalf("unexpected event for sub/dst.txt inside deleted subdir: %+v (all=%+v)", e, evs)
			}
			if e.RelPath == "src.txt" && e.Kind == EventDelete {
				sawDeleteSrc = true
			}
			if e.RelPath == "sub" && e.Kind == EventDelete && e.IsDir {
				sawDeleteSub = true
			}
		}
		if !sawDeleteSrc || !sawDeleteSub {
			t.Fatalf("expected EventDelete for src.txt and sub, got: %+v", evs)
		}
	})

	t.Run("deterministic_vanish_before_remove_event", func(t *testing.T) {
		root := t.TempDir()
		debounce := 100 * time.Millisecond
		w, err := New(root, nil, debounce)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = w.Close() })

		ctx := context.Background()
		drainEvents := func() []Event {
			var out []Event
			for {
				select {
				case ev := <-w.eventsCh:
					out = append(out, ev)
				default:
					return out
				}
			}
		}

		// Case 1: rename A -> B vanishes on disk in phaseDebounce before Remove(B) arrives.
		a1 := filepath.Join(root, "a1.txt")
		b1 := filepath.Join(root, "b1.txt")
		if err := os.WriteFile(a1, []byte("one"), 0o644); err != nil {
			t.Fatalf("WriteFile(a1): %v", err)
		}
		fidA1, err := FileID(a1)
		if err != nil {
			t.Fatalf("FileID(a1): %v", err)
		}
		w.knownFileID["a1.txt"] = fidA1

		t0 := time.Now()
		if err := os.Rename(a1, b1); err != nil {
			t.Fatalf("Rename(a1 -> b1): %v", err)
		}
		w.handleFSEvent(ctx, fsnotify.Event{Name: a1, Op: fsnotify.Rename}, t0)
		w.handleFSEvent(ctx, fsnotify.Event{Name: b1, Op: fsnotify.Create}, t0.Add(time.Millisecond))

		// Remove b1 before Remove event is processed, then run flushReady at debounce deadline.
		if err := os.Remove(b1); err != nil {
			t.Fatalf("Remove(b1): %v", err)
		}
		t1 := t0.Add(debounce + time.Millisecond)
		if !w.flushReady(ctx, t1) {
			t.Fatal("flushReady returned false")
		}
		// Delayed Remove(b1) arrives after vanish detection; must be suppressed.
		w.handleFSEvent(ctx, fsnotify.Event{Name: b1, Op: fsnotify.Remove}, t1.Add(time.Millisecond))
		if !w.flushReady(ctx, t1.Add(debounce+2*time.Millisecond)) {
			t.Fatal("flushReady returned false after vanish debounce")
		}
		evs := drainEvents()
		if len(evs) != 1 || evs[0].RelPath != "a1.txt" || evs[0].Kind != EventDelete {
			t.Fatalf("phaseDebounce vanish: got %+v, want single EventDelete(a1.txt)", evs)
		}

		// Case 2: rename A2 -> B2 enters phaseStabilizing, then vanishes before FileID re-check.
		a2 := filepath.Join(root, "a2.txt")
		b2 := filepath.Join(root, "b2.txt")
		if err := os.WriteFile(a2, []byte("two"), 0o644); err != nil {
			t.Fatalf("WriteFile(a2): %v", err)
		}
		fidA2, err := FileID(a2)
		if err != nil {
			t.Fatalf("FileID(a2): %v", err)
		}
		w.knownFileID["a2.txt"] = fidA2

		t2 := t1.Add(time.Second)
		if err := os.Rename(a2, b2); err != nil {
			t.Fatalf("Rename(a2 -> b2): %v", err)
		}
		w.handleFSEvent(ctx, fsnotify.Event{Name: a2, Op: fsnotify.Rename}, t2)
		w.handleFSEvent(ctx, fsnotify.Event{Name: b2, Op: fsnotify.Create}, t2.Add(time.Millisecond))

		// Advance past debounce -> b2 enters phaseStabilizing.
		t3 := t2.Add(debounce + 2*time.Millisecond)
		if !w.flushReady(ctx, t3) {
			t.Fatal("flushReady returned false entering stabilizing")
		}
		if p := w.pending["b2.txt"]; p == nil || p.phase != phaseStabilizing {
			t.Fatalf("expected b2.txt in phaseStabilizing, got %+v", p)
		}

		// Delete b2 before stability deadline fires.
		if err := os.Remove(b2); err != nil {
			t.Fatalf("Remove(b2): %v", err)
		}
		t4 := t3.Add(w.stability + time.Millisecond)
		if !w.flushReady(ctx, t4) {
			t.Fatal("flushReady returned false in stabilizing vanish")
		}
		w.handleFSEvent(ctx, fsnotify.Event{Name: b2, Op: fsnotify.Remove}, t4.Add(time.Millisecond))
		if !w.flushReady(ctx, t4.Add(debounce+2*time.Millisecond)) {
			t.Fatal("flushReady returned false after stabilizing vanish debounce")
		}
		evs2 := drainEvents()
		if len(evs2) != 1 || evs2[0].RelPath != "a2.txt" || evs2[0].Kind != EventDelete {
			t.Fatalf("phaseStabilizing vanish: got %+v, want single EventDelete(a2.txt)", evs2)
		}

		// Case 3: removeWatchedTree rewrites pending rename into deleted subdir and clears created child.
		sub := filepath.Join(root, "dir")
		if err := os.MkdirAll(sub, 0o755); err != nil {
			t.Fatalf("MkdirAll(dir): %v", err)
		}
		w.watchedDirs["dir"] = struct{}{}
		xPath := filepath.Join(root, "x.txt")
		if err := os.WriteFile(xPath, []byte("x"), 0o644); err != nil {
			t.Fatalf("WriteFile(x): %v", err)
		}
		fidX, err := FileID(xPath)
		if err != nil {
			t.Fatalf("FileID(x): %v", err)
		}
		w.knownFileID["x.txt"] = fidX

		t5 := t4.Add(time.Second)
		yPath := filepath.Join(sub, "y.txt")
		zPath := filepath.Join(sub, "z.txt")
		if err := os.Rename(xPath, yPath); err != nil {
			t.Fatalf("Rename(x -> dir/y): %v", err)
		}
		if err := os.WriteFile(zPath, []byte("z"), 0o644); err != nil {
			t.Fatalf("WriteFile(dir/z): %v", err)
		}
		w.handleFSEvent(ctx, fsnotify.Event{Name: xPath, Op: fsnotify.Rename}, t5)
		w.handleFSEvent(ctx, fsnotify.Event{Name: yPath, Op: fsnotify.Create}, t5.Add(time.Millisecond))
		w.handleFSEvent(ctx, fsnotify.Event{Name: zPath, Op: fsnotify.Create}, t5.Add(2*time.Millisecond))

		if err := os.RemoveAll(sub); err != nil {
			t.Fatalf("RemoveAll(dir): %v", err)
		}
		t6 := t5.Add(10 * time.Millisecond)
		w.handleFSEvent(ctx, fsnotify.Event{Name: sub, Op: fsnotify.Remove}, t6)
		// Delayed child remove arrives after removeWatchedTree; suppressed for y.txt.
		w.handleFSEvent(ctx, fsnotify.Event{Name: yPath, Op: fsnotify.Remove}, t6.Add(time.Millisecond))

		if !w.flushReady(ctx, t6.Add(debounce+2*time.Millisecond)) {
			t.Fatal("flushReady returned false after dir delete")
		}
		evs3 := drainEvents()
		if len(evs3) != 2 {
			t.Fatalf("expected 2 events (dir delete + x.txt delete), got: %+v", evs3)
		}
		if evs3[0].RelPath != "dir" || evs3[0].Kind != EventDelete || !evs3[0].IsDir {
			t.Fatalf("unexpected first event: %+v", evs3[0])
		}
		if evs3[1].RelPath != "x.txt" || evs3[1].Kind != EventDelete {
			t.Fatalf("unexpected second event: %+v", evs3[1])
		}
		if len(w.pending) != 0 {
			t.Fatalf("expected empty pending map after flush, got: %+v", w.pending)
		}
	})

	t.Run("deterministic_vanished_renamed_dir", func(t *testing.T) {
		root := t.TempDir()
		matcher, err := ignore.NewMatcher([]string{"ignored_sub/"})
		if err != nil {
			t.Fatalf("NewMatcher: %v", err)
		}
		debounce := 100 * time.Millisecond
		w, err := New(root, matcher, debounce)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = w.Close() })

		ctx := context.Background()
		drainEvents := func() []Event {
			var out []Event
			for {
				select {
				case ev := <-w.eventsCh:
					out = append(out, ev)
				default:
					return out
				}
			}
		}

		dirA := filepath.Join(root, "dirA")
		if err := os.MkdirAll(filepath.Join(dirA, "ignored_sub"), 0o755); err != nil {
			t.Fatalf("MkdirAll(dirA/ignored_sub): %v", err)
		}
		moveIn := filepath.Join(root, "moveIn.txt")
		if err := os.WriteFile(moveIn, []byte("move in"), 0o644); err != nil {
			t.Fatalf("WriteFile(moveIn): %v", err)
		}

		if err := w.walkAndWatch(ctx, w.absRoot, "", false, time.Time{}); err != nil {
			t.Fatalf("walkAndWatch: %v", err)
		}
		fidDirA, err := FileID(dirA)
		if err != nil {
			t.Fatalf("FileID(dirA): %v", err)
		}
		w.knownFileID["dirA"] = fidDirA
		fidMoveIn, err := FileID(moveIn)
		if err != nil {
			t.Fatalf("FileID(moveIn): %v", err)
		}
		w.knownFileID["moveIn.txt"] = fidMoveIn

		dirB := filepath.Join(root, "dirB")
		t0 := time.Now()
		if err := os.Rename(dirA, dirB); err != nil {
			t.Fatalf("Rename(dirA -> dirB): %v", err)
		}
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirA, Op: fsnotify.Rename}, t0)
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirB, Op: fsnotify.Create}, t0.Add(time.Millisecond))
		// Track a nested watched subdir + knownFileID under dirB to verify subtree cleanup too.
		w.watchedDirs["dirB/nested"] = struct{}{}
		w.knownFileID["dirB/nested"] = "nested-fid"

		movedInside := filepath.Join(dirB, "moved.txt")
		if err := os.Rename(moveIn, movedInside); err != nil {
			t.Fatalf("Rename(moveIn -> dirB/moved.txt): %v", err)
		}
		w.handleFSEvent(ctx, fsnotify.Event{Name: moveIn, Op: fsnotify.Rename}, t0.Add(2*time.Millisecond))
		w.handleFSEvent(ctx, fsnotify.Event{Name: movedInside, Op: fsnotify.Create}, t0.Add(3*time.Millisecond))

		if p := w.pending["dirB"]; p == nil || p.kind != EventRename || p.oldRelPath != "dirA" || !p.isDir {
			t.Fatalf("expected pending EventRename dirA -> dirB, got %+v", p)
		}

		// Delete dirB on disk BEFORE Remove("dirB") event arrives.
		if err := os.RemoveAll(dirB); err != nil {
			t.Fatalf("RemoveAll(dirB): %v", err)
		}
		t1 := t0.Add(debounce + time.Millisecond)
		if !w.flushReady(ctx, t1) {
			t.Fatal("flushReady returned false")
		}
		// Delayed OS Remove events arrive after vanish detection.
		w.handleFSEvent(ctx, fsnotify.Event{Name: movedInside, Op: fsnotify.Remove}, t1.Add(time.Millisecond))
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirB, Op: fsnotify.Remove}, t1.Add(2*time.Millisecond))

		if !w.flushReady(ctx, t1.Add(debounce+5*time.Millisecond)) {
			t.Fatal("flushReady returned false after vanish debounce")
		}

		evs := drainEvents()
		var sawDirADel, sawMoveInDel bool
		for _, e := range evs {
			if e.RelPath == "dirB" || strings.HasPrefix(e.RelPath, "dirB/") {
				t.Fatalf("unexpected event for vanished renamed dirB: %+v (all=%+v)", e, evs)
			}
			if e.RelPath == "dirA" && e.Kind == EventDelete && e.IsDir {
				sawDirADel = true
			}
			if e.RelPath == "moveIn.txt" && e.Kind == EventDelete {
				sawMoveInDel = true
			}
		}
		if !sawDirADel || !sawMoveInDel {
			t.Fatalf("expected EventDelete for dirA and moveIn.txt, got: %+v", evs)
		}

		for _, leaked := range []string{"dirB", "dirB/nested"} {
			if _, ok := w.watchedDirs[leaked]; ok {
				t.Fatalf("dir %q leaked in watchedDirs", leaked)
			}
		}
		if _, ok := w.ignoredDirs["dirB/ignored_sub"]; ok {
			t.Fatal("dirB/ignored_sub leaked in ignoredDirs")
		}
		for k := range w.knownFileID {
			if k == "dirB" || strings.HasPrefix(k, "dirB/") {
				t.Fatalf("key %q leaked in knownFileID", k)
			}
		}
		if len(w.pending) != 0 {
			t.Fatalf("expected empty pending map, got: %+v", w.pending)
		}

		// Recreating dirB and dirB/new.txt must re-watch dirB and emit events.
		if err := os.MkdirAll(dirB, 0o755); err != nil {
			t.Fatalf("MkdirAll(recreated dirB): %v", err)
		}
		newFile := filepath.Join(dirB, "new.txt")
		if err := os.WriteFile(newFile, []byte("recreated"), 0o644); err != nil {
			t.Fatalf("WriteFile(dirB/new.txt): %v", err)
		}
		t2 := t1.Add(time.Second)
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirB, Op: fsnotify.Create}, t2)
		if _, watched := w.watchedDirs["dirB"]; !watched {
			t.Fatal("expected recreated dirB to be re-added to watchedDirs")
		}
		if !w.flushReady(ctx, t2.Add(debounce+time.Millisecond)) {
			t.Fatal("flushReady returned false for recreated dirB")
		}
		if !w.flushReady(ctx, t2.Add(debounce+w.stability+2*time.Millisecond)) {
			t.Fatal("flushReady returned false for recreated dirB/new.txt stability")
		}
		evs2 := drainEvents()
		var sawRecreatedDir, sawRecreatedFile bool
		for _, e := range evs2 {
			if e.RelPath == "dirB" && e.Kind == EventCreate && e.IsDir {
				sawRecreatedDir = true
			}
			if e.RelPath == "dirB/new.txt" && e.Kind == EventCreate && !e.IsDir {
				sawRecreatedFile = true
			}
		}
		if !sawRecreatedDir || !sawRecreatedFile {
			t.Fatalf("expected EventCreate for recreated dirB and dirB/new.txt, got: %+v", evs2)
		}
	})

	t.Run("deterministic_duplicate_move_self_after_create", func(t *testing.T) {
		root := t.TempDir()
		debounce := 100 * time.Millisecond
		w, err := New(root, nil, debounce)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = w.Close() })

		ctx := context.Background()
		drainEvents := func() []Event {
			var out []Event
			for {
				select {
				case ev := <-w.eventsCh:
					out = append(out, ev)
				default:
					return out
				}
			}
		}

		// Part A: normal rename with delayed duplicate IN_MOVE_SELF must not emit bogus delete.
		dirA := filepath.Join(root, "dirA")
		dirB := filepath.Join(root, "dirB")
		if err := os.MkdirAll(dirA, 0o755); err != nil {
			t.Fatalf("MkdirAll(dirA): %v", err)
		}
		if err := w.walkAndWatch(ctx, w.absRoot, "", false, time.Time{}); err != nil {
			t.Fatalf("walkAndWatch: %v", err)
		}
		if err := os.Rename(dirA, dirB); err != nil {
			t.Fatalf("Rename(dirA -> dirB): %v", err)
		}

		t0 := time.Now()
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirA, Op: fsnotify.Rename}, t0)
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirB, Op: fsnotify.Create}, t0.Add(time.Millisecond))
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirA, Op: fsnotify.Rename}, t0.Add(2*time.Millisecond))

		if p, ok := w.pending["dirA"]; ok {
			t.Fatalf("unexpected pending[dirA] after duplicate move-self: %+v", p)
		}
		if p := w.pending["dirB"]; p == nil || p.kind != EventRename || p.oldRelPath != "dirA" || !p.isDir {
			t.Fatalf("expected pending EventRename dirA -> dirB, got %+v", p)
		}
		if !w.flushReady(ctx, t0.Add(debounce+3*time.Millisecond)) {
			t.Fatal("flushReady returned false for dirA -> dirB")
		}
		evs := drainEvents()
		if len(evs) != 1 || evs[0].RelPath != "dirB" || evs[0].OldRelPath != "dirA" || evs[0].Kind != EventRename || !evs[0].IsDir {
			t.Fatalf("expected single EventRename(dirA -> dirB), got: %+v", evs)
		}

		// Part B: vanished renamed dir with duplicate IN_MOVE_SELF must emit only dirC delete (IsDir=true).
		dirC := filepath.Join(root, "dirC")
		dirD := filepath.Join(root, "dirD")
		if err := os.MkdirAll(dirC, 0o755); err != nil {
			t.Fatalf("MkdirAll(dirC): %v", err)
		}
		if err := w.walkAndWatch(ctx, dirC, "dirC", false, time.Time{}); err != nil {
			t.Fatalf("walkAndWatch(dirC): %v", err)
		}
		if err := os.Rename(dirC, dirD); err != nil {
			t.Fatalf("Rename(dirC -> dirD): %v", err)
		}

		t1 := t0.Add(time.Second)
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirC, Op: fsnotify.Rename}, t1)
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirD, Op: fsnotify.Create}, t1.Add(time.Millisecond))
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirC, Op: fsnotify.Rename}, t1.Add(2*time.Millisecond))

		if err := os.RemoveAll(dirD); err != nil {
			t.Fatalf("RemoveAll(dirD): %v", err)
		}
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirD, Op: fsnotify.Remove}, t1.Add(10*time.Millisecond))
		if !w.flushReady(ctx, t1.Add(debounce+15*time.Millisecond)) {
			t.Fatal("flushReady returned false for vanished dirD")
		}
		evs2 := drainEvents()
		if len(evs2) != 1 || evs2[0].RelPath != "dirC" || evs2[0].Kind != EventDelete || !evs2[0].IsDir {
			t.Fatalf("expected single EventDelete(dirC, IsDir=true), got: %+v", evs2)
		}

		// Part C: recreating dirC clears suppressedDeletes so a subsequent delete within 2*debounce emits.
		t2 := t1.Add(debounce + 20*time.Millisecond)
		if err := os.MkdirAll(dirC, 0o755); err != nil {
			t.Fatalf("MkdirAll(recreated dirC): %v", err)
		}
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirC, Op: fsnotify.Create}, t2)
		if _, suppressed := w.suppressedDeletes["dirC"]; suppressed {
			t.Fatal("expected suppressedDeletes[dirC] to be cleared on recreation")
		}
		if err := os.RemoveAll(dirC); err != nil {
			t.Fatalf("RemoveAll(recreated dirC): %v", err)
		}
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirC, Op: fsnotify.Remove}, t2.Add(5*time.Millisecond))
		if !w.flushReady(ctx, t2.Add(debounce+10*time.Millisecond)) {
			t.Fatal("flushReady returned false for recreated dirC delete")
		}
		evs3 := drainEvents()
		if len(evs3) != 1 || evs3[0].RelPath != "dirC" || evs3[0].Kind != EventDelete || !evs3[0].IsDir {
			t.Fatalf("expected EventDelete(dirC, IsDir=true) after recreation, got: %+v", evs3)
		}
	})

	t.Run("deterministic_duplicate_rename_before_create", func(t *testing.T) {
		root := t.TempDir()
		debounce := 100 * time.Millisecond
		w, err := New(root, nil, debounce)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		t.Cleanup(func() { _ = w.Close() })

		ctx := context.Background()
		drainEvents := func() []Event {
			var out []Event
			for {
				select {
				case ev := <-w.eventsCh:
					out = append(out, ev)
				default:
					return out
				}
			}
		}

		dirA := filepath.Join(root, "dirA")
		dirB := filepath.Join(root, "dirB")
		if err := os.MkdirAll(dirA, 0o755); err != nil {
			t.Fatalf("MkdirAll(dirA): %v", err)
		}
		if err := w.walkAndWatch(ctx, w.absRoot, "", false, time.Time{}); err != nil {
			t.Fatalf("walkAndWatch: %v", err)
		}
		if err := os.Rename(dirA, dirB); err != nil {
			t.Fatalf("Rename(dirA -> dirB): %v", err)
		}

		t0 := time.Now()
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirA, Op: fsnotify.Rename}, t0)
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirA, Op: fsnotify.Rename}, t0.Add(time.Millisecond))
		w.handleFSEvent(ctx, fsnotify.Event{Name: dirB, Op: fsnotify.Create}, t0.Add(2*time.Millisecond))

		if p, ok := w.pending["dirA"]; ok {
			t.Fatalf("unexpected pending[dirA] after rename correlation: %+v", p)
		}
		if p := w.pending["dirB"]; p == nil || p.kind != EventRename || p.oldRelPath != "dirA" || !p.isDir {
			t.Fatalf("expected pending EventRename dirA -> dirB, got %+v", p)
		}
		if !w.flushReady(ctx, t0.Add(debounce+5*time.Millisecond)) {
			t.Fatal("flushReady returned false")
		}
		evs := drainEvents()
		if len(evs) != 1 || evs[0].RelPath != "dirB" || evs[0].OldRelPath != "dirA" || evs[0].Kind != EventRename || !evs[0].IsDir {
			t.Fatalf("expected single EventRename(dirA -> dirB), got: %+v", evs)
		}
	})

	t.Run("real_vanished_renamed_dir_and_recreate", func(t *testing.T) {
		root := t.TempDir()
		w, err := New(root, nil, 250*time.Millisecond)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := w.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = w.Close() })

		dirA := filepath.Join(root, "dirA")
		if err := os.MkdirAll(dirA, 0o755); err != nil {
			t.Fatalf("MkdirAll(dirA): %v", err)
		}
		waitForMatchingEvent(t, w.Events(), 2*time.Second, func(e Event) bool {
			return e.RelPath == "dirA" && e.Kind == EventCreate && e.IsDir
		})

		dirB := filepath.Join(root, "dirB")
		if err := os.Rename(dirA, dirB); err != nil {
			t.Fatalf("Rename(dirA -> dirB): %v", err)
		}
		time.Sleep(30 * time.Millisecond)
		if err := os.RemoveAll(dirB); err != nil {
			t.Fatalf("RemoveAll(dirB): %v", err)
		}

		evs := collectEventsFor(w.Events(), 900*time.Millisecond)
		var sawDeleteDirA bool
		for _, e := range evs {
			if e.RelPath == "dirB" {
				t.Fatalf("unexpected event for vanished renamed dirB: %+v (all=%+v)", e, evs)
			}
			if e.RelPath == "dirA" && e.Kind == EventDelete && e.IsDir {
				sawDeleteDirA = true
			}
		}
		if !sawDeleteDirA {
			t.Fatalf("expected EventDelete(dirA), got: %+v", evs)
		}

		// Recreate dirB and write dirB/new.txt to confirm live watching resumes cleanly.
		if err := os.MkdirAll(dirB, 0o755); err != nil {
			t.Fatalf("MkdirAll(recreated dirB): %v", err)
		}
		if err := os.WriteFile(filepath.Join(dirB, "new.txt"), []byte("hello"), 0o644); err != nil {
			t.Fatalf("WriteFile(dirB/new.txt): %v", err)
		}
		ev, _ := waitForMatchingEvent(t, w.Events(), 2*time.Second, func(e Event) bool {
			return e.RelPath == "dirB/new.txt"
		})
		if ev.Kind != EventCreate && ev.Kind != EventModify {
			t.Fatalf("unexpected event kind for recreated dirB/new.txt: %+v", ev)
		}
	})
}

func TestWatcher_ContinuousWriteFlood_AllowsCloseAndFlushesOverdue(t *testing.T) {
	root := t.TempDir()
	debounce := 80 * time.Millisecond
	w, err := New(root, nil, debounce)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = w.Close() }()

	// Create settled.txt once; it must settle and flush even while churn.txt is flooded continuously.
	settledPath := filepath.Join(root, "settled.txt")
	if err := os.WriteFile(settledPath, []byte("stable-payload"), 0o644); err != nil {
		t.Fatalf("WriteFile(settled.txt): %v", err)
	}

	churnPath := filepath.Join(root, "churn.txt")
	stopFlood := make(chan struct{})
	floodDone := make(chan struct{})
	go func() {
		defer close(floodDone)
		for i := 0; ; i++ {
			select {
			case <-stopFlood:
				return
			default:
			}
			_ = os.WriteFile(churnPath, []byte{byte(i)}, 0o644)
			// Also inject raw fsnotify events to guarantee zero select idle gaps in run().
			w.fswMu.Lock()
			if !w.fswClosed && len(w.fswEventsQ) < w.maxFSWQueue {
				w.fswEventsQ = append(w.fswEventsQ, fsnotify.Event{Name: churnPath, Op: fsnotify.Write})
			}
			w.fswMu.Unlock()
			w.signalFSW()
			time.Sleep(2 * time.Millisecond)
		}
	}()
	defer func() {
		close(stopFlood)
		<-floodDone
	}()

	ev, _ := waitForMatchingEvent(t, w.Events(), 3*time.Second, func(e Event) bool {
		return e.RelPath == "settled.txt"
	})
	if ev.Kind != EventCreate && ev.Kind != EventModify {
		t.Fatalf("unexpected settled.txt event kind: %+v", ev)
	}

	// Close() must return promptly even under continuous event churn.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- w.Close()
	}()
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close() returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close() starved under continuous event flood")
	}
}

func TestWatcher_QueueOverflowEmitsScanWarningAndHonorsContextCancel(t *testing.T) {
	t.Run("queue overflow emits ScanWarning", func(t *testing.T) {
		root := t.TempDir()
		w, err := New(root, nil, 50*time.Millisecond)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		w.maxFSWQueue = 2

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		w.startFSWPump()
		if err := w.walkAndWatch(ctx, w.absRoot, "", false, time.Time{}); err != nil {
			_ = w.Close()
			t.Fatalf("walkAndWatch: %v", err)
		}

		// Push more events than maxFSWQueue before run() begins draining.
		dummy := filepath.Join(root, "burst.txt")
		for i := 0; i < 10; i++ {
			select {
			case w.fsw.Events <- fsnotify.Event{Name: dummy, Op: fsnotify.Write}:
			case <-time.After(time.Second):
				_ = w.Close()
				t.Fatal("timed out sending to fsnotify.Events")
			}
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			w.fswMu.Lock()
			ov := w.fswEventsOverflow
			w.fswMu.Unlock()
			if ov {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		w.mu.Lock()
		w.started = true
		w.wg.Add(1)
		w.mu.Unlock()
		go w.run(ctx)
		defer func() { _ = w.Close() }()

		select {
		case warn, ok := <-w.Warnings():
			if !ok {
				t.Fatal("Warnings channel closed without overflow warning")
			}
			if !strings.Contains(warn.Reason, "overflow") {
				t.Fatalf("unexpected warning reason %q, want overflow", warn.Reason)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for overflow ScanWarning")
		}
	})

	t.Run("context cancel stops run promptly under churn", func(t *testing.T) {
		root := t.TempDir()
		w, err := New(root, nil, 50*time.Millisecond)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		if err := w.Start(ctx); err != nil {
			cancel()
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = w.Close() }()

		churnPath := filepath.Join(root, "cancel_churn.txt")
		stopFlood := make(chan struct{})
		floodDone := make(chan struct{})
		go func() {
			defer close(floodDone)
			for {
				select {
				case <-stopFlood:
					return
				default:
				}
				w.fswMu.Lock()
				if !w.fswClosed && len(w.fswEventsQ) < w.maxFSWQueue {
					w.fswEventsQ = append(w.fswEventsQ, fsnotify.Event{Name: churnPath, Op: fsnotify.Write})
				}
				w.fswMu.Unlock()
				w.signalFSW()
				time.Sleep(time.Millisecond)
			}
		}()
		defer func() {
			close(stopFlood)
			<-floodDone
		}()

		time.Sleep(30 * time.Millisecond)
		cancel()

		select {
		case _, ok := <-w.Events():
			if ok {
				for range w.Events() {
				}
			}
		case <-time.After(2 * time.Second):
			t.Fatal("watcher.run() did not exit promptly after ctx cancel under churn")
		}
	})
}

func TestScanAndWatch_IgnoredSymlinkEmitsZeroWarnings(t *testing.T) {
	matcher, err := ignore.NewMatcher([]string{"node_modules/"})
	if err != nil {
		t.Fatalf("NewMatcher: %v", err)
	}

	t.Run("scanFS skips ignored symlink without warning", func(t *testing.T) {
		fsys := fstest.MapFS{
			"src":                  {Mode: fs.ModeDir | 0o755},
			"src/main.go":          {Data: []byte("package main"), Mode: 0o644},
			"node_modules":         {Mode: fs.ModeDir | 0o755},
			"node_modules/.bin":    {Mode: fs.ModeDir | 0o755},
			"node_modules/.bin/go": {Mode: fs.ModeSymlink | 0o777},
			"node_modules/symdir":  {Mode: fs.ModeDir | fs.ModeSymlink | 0o777},
		}
		entries, warnings, err := scanFS(context.Background(), fsys, matcher, nil)
		if err != nil {
			t.Fatalf("scanFS: %v", err)
		}
		if len(warnings) != 0 {
			t.Fatalf("expected zero warnings for ignored symlinks, got %+v", warnings)
		}
		if len(entries) != 2 {
			t.Fatalf("expected 2 non-ignored entries, got %+v", entries)
		}
	})

	t.Run("walkAndWatch skips ignored symlink/junction without warning", func(t *testing.T) {
		root := t.TempDir()
		nm := filepath.Join(root, "node_modules")
		if err := os.MkdirAll(filepath.Join(nm, ".bin"), 0o755); err != nil {
			t.Fatalf("MkdirAll: %v", err)
		}
		target := filepath.Join(root, "target.txt")
		if err := os.WriteFile(target, []byte("ok"), 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		created := false
		if err := os.Symlink(target, filepath.Join(nm, ".bin", "tool")); err == nil {
			created = true
		} else if runtime.GOOS == "windows" {
			junc := filepath.Join(nm, "junc")
			if out, jErr := exec.Command("cmd", "/c", "mklink", "/J", junc, filepath.Join(root, "node_modules")).CombinedOutput(); jErr == nil {
				created = true
				t.Cleanup(func() { _ = os.Remove(junc) })
			} else {
				t.Logf("mklink /J skipped: %v (%s)", jErr, string(out))
			}
		}
		if !created {
			t.Skip("symlink/junction creation unavailable on this host")
		}

		// Also create an ignored symlink directly at top-level so walkAndWatch hits the entry itself.
		topMatcher, err := ignore.NewMatcher([]string{"ignored_link", "node_modules/"})
		if err != nil {
			t.Fatalf("NewMatcher(topMatcher): %v", err)
		}
		topLink := filepath.Join(root, "ignored_link")
		if err := os.Symlink(target, topLink); err != nil && runtime.GOOS == "windows" {
			_ = exec.Command("cmd", "/c", "mklink", "/J", topLink, nm).Run()
		}

		w, err := New(root, topMatcher, 50*time.Millisecond)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		if err := w.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = w.Close() }()

		select {
		case warn := <-w.Warnings():
			t.Fatalf("unexpected warning for ignored symlink/junction: %+v", warn)
		case <-time.After(50 * time.Millisecond):
		}
	})
}

func TestWatcher_OverflowWarningDeliveredAfterFullWarningsCh(t *testing.T) {
	root := t.TempDir()
	w, err := New(root, nil, 50*time.Millisecond)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	w.maxFSWQueue = 2

	// Completely saturate warningsCh (cap 128) before run() processes the overflow batch.
	for i := 0; i < cap(w.warningsCh); i++ {
		w.warningsCh <- ScanWarning{Reason: "filler"}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w.startFSWPump()
	if err := w.walkAndWatch(ctx, w.absRoot, "", false, time.Time{}); err != nil {
		_ = w.Close()
		t.Fatalf("walkAndWatch: %v", err)
	}

	dummy := filepath.Join(root, "burst.txt")
	for i := 0; i < 10; i++ {
		select {
		case w.fsw.Events <- fsnotify.Event{Name: dummy, Op: fsnotify.Write}:
		case <-time.After(time.Second):
			_ = w.Close()
			t.Fatal("timed out sending to fsnotify.Events")
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		w.fswMu.Lock()
		ov := w.fswEventsOverflow
		w.fswMu.Unlock()
		if ov {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	w.mu.Lock()
	w.started = true
	w.wg.Add(1)
	w.mu.Unlock()
	go w.run(ctx)
	defer func() { _ = w.Close() }()

	// Wait briefly while warningsCh is still full so run() hits the full-channel path.
	time.Sleep(50 * time.Millisecond)

	var (
		fillerCount int
		sawOverflow bool
	)
	timeout := time.After(2 * time.Second)
	for !sawOverflow {
		select {
		case warn, ok := <-w.Warnings():
			if !ok {
				t.Fatalf("Warnings closed before overflow warning delivered (fillers=%d)", fillerCount)
			}
			if strings.Contains(warn.Reason, "overflow") {
				sawOverflow = true
			} else {
				fillerCount++
			}
		case <-timeout:
			t.Fatalf("timed out waiting for sticky overflow warning (fillers=%d)", fillerCount)
		}
	}
	if fillerCount != cap(w.warningsCh) {
		t.Fatalf("received %d filler warnings before overflow, want %d", fillerCount, cap(w.warningsCh))
	}
}

func TestWatcher_PreExistingFileRenameEmitsEventRename(t *testing.T) {
	root := t.TempDir()
	oldPath := filepath.Join(root, "existing.txt")
	if err := os.WriteFile(oldPath, []byte("pre-existing content"), 0o644); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	w, err := New(root, nil, 80*time.Millisecond)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = w.Close() }()

	newPath := filepath.Join(root, "renamed.txt")
	if err := os.Rename(oldPath, newPath); err != nil {
		t.Fatalf("Rename: %v", err)
	}

	ev, _ := waitForMatchingEvent(t, w.Events(), 3*time.Second, func(e Event) bool {
		return e.RelPath == "renamed.txt"
	})
	if ev.Kind != EventRename || ev.OldRelPath != "existing.txt" {
		t.Fatalf("got event %+v, want EventRename from existing.txt -> renamed.txt", ev)
	}
}

func TestScanAndWatch_GitignoreAndSyncignore(t *testing.T) {
	t.Run("ScanLocalTree handles .gitignore and root/subdir .syncignore", func(t *testing.T) {
		root := t.TempDir()
		if err := os.WriteFile(filepath.Join(root, ".gitignore"), []byte("*.log\nignored/\n"), 0o644); err != nil {
			t.Fatalf("WriteFile(.gitignore): %v", err)
		}
		if err := os.WriteFile(filepath.Join(root, "app.log"), []byte("log"), 0o644); err != nil {
			t.Fatalf("WriteFile(app.log): %v", err)
		}
		if err := os.WriteFile(filepath.Join(root, "keep.txt"), []byte("ok"), 0o644); err != nil {
			t.Fatalf("WriteFile(keep.txt): %v", err)
		}
		if err := os.MkdirAll(filepath.Join(root, "ignored"), 0o755); err != nil {
			t.Fatalf("MkdirAll(ignored): %v", err)
		}
		if err := os.WriteFile(filepath.Join(root, "ignored", "x.txt"), []byte("x"), 0o644); err != nil {
			t.Fatalf("WriteFile(ignored/x.txt): %v", err)
		}
		if err := os.MkdirAll(filepath.Join(root, "locked"), 0o755); err != nil {
			t.Fatalf("MkdirAll(locked): %v", err)
		}
		if err := os.WriteFile(filepath.Join(root, "locked", ".syncignore"), nil, 0o644); err != nil {
			t.Fatalf("WriteFile(.syncignore): %v", err)
		}
		if err := os.WriteFile(filepath.Join(root, "locked", "secret.txt"), []byte("s"), 0o644); err != nil {
			t.Fatalf("WriteFile(secret.txt): %v", err)
		}

		matcher, err := ignore.LoadMatcher(context.Background(), root, ignore.Options{
			RespectGitignore:  true,
			RespectSyncignore: true,
		})
		if err != nil {
			t.Fatalf("LoadMatcher: %v", err)
		}
		entries, warnings, err := ScanLocalTree(context.Background(), root, matcher)
		if err != nil {
			t.Fatalf("ScanLocalTree: %v", err)
		}
		if len(warnings) != 0 {
			t.Fatalf("unexpected warnings: %+v", warnings)
		}
		var rels []string
		for _, e := range entries {
			rels = append(rels, e.RelPath)
		}
		if len(rels) != 2 || rels[0] != ".gitignore" || rels[1] != "keep.txt" {
			t.Fatalf("ScanLocalTree rels = %v, want [.gitignore keep.txt]", rels)
		}

		// Root .syncignore excludes everything.
		if err := os.WriteFile(filepath.Join(root, ".syncignore"), nil, 0o644); err != nil {
			t.Fatalf("WriteFile(root .syncignore): %v", err)
		}
		rootMatcher, err := ignore.LoadMatcher(context.Background(), root, ignore.Options{
			RespectGitignore:  true,
			RespectSyncignore: true,
		})
		if err != nil {
			t.Fatalf("LoadMatcher(root): %v", err)
		}
		entries, _, err = ScanLocalTree(context.Background(), root, rootMatcher)
		if err != nil {
			t.Fatalf("ScanLocalTree(root .syncignore): %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("expected 0 entries with root .syncignore, got %+v", entries)
		}
	})

	t.Run("Watcher shallow-watches .syncignore dir and updates watches dynamically", func(t *testing.T) {
		root := t.TempDir()
		lockedDir := filepath.Join(root, "locked")
		lockedSub := filepath.Join(lockedDir, "sub")
		if err := os.MkdirAll(lockedSub, 0o755); err != nil {
			t.Fatalf("MkdirAll(locked/sub): %v", err)
		}
		syncignorePath := filepath.Join(lockedDir, ".syncignore")
		if err := os.WriteFile(syncignorePath, nil, 0o644); err != nil {
			t.Fatalf("WriteFile(.syncignore): %v", err)
		}
		if err := os.WriteFile(filepath.Join(lockedSub, "old.txt"), []byte("old"), 0o644); err != nil {
			t.Fatalf("WriteFile(old.txt): %v", err)
		}

		opts := ignore.Options{
			RespectGitignore:  true,
			RespectSyncignore: true,
			CaseInsensitive:   runtime.GOOS == "windows",
		}
		matcher, err := ignore.LoadMatcher(context.Background(), root, opts)
		if err != nil {
			t.Fatalf("LoadMatcher: %v", err)
		}

		w, err := New(root, matcher, 50*time.Millisecond)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := w.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = w.Close() }()

		// Regular edits inside locked/ and locked/sub/ must emit ZERO events.
		if err := os.WriteFile(filepath.Join(lockedDir, "inside.txt"), []byte("ignored"), 0o644); err != nil {
			t.Fatalf("WriteFile(inside.txt): %v", err)
		}
		if err := os.WriteFile(filepath.Join(lockedSub, "nested.txt"), []byte("ignored"), 0o644); err != nil {
			t.Fatalf("WriteFile(nested.txt): %v", err)
		}
		if evs := collectEventsFor(w.Events(), 200*time.Millisecond); len(evs) != 0 {
			t.Fatalf("expected zero events inside .syncignore dir, got %+v", evs)
		}

		// Removing locked/.syncignore must emit EventDelete for locked/.syncignore.
		if err := os.Remove(syncignorePath); err != nil {
			t.Fatalf("Remove(.syncignore): %v", err)
		}
		ev, _ := waitForMatchingEvent(t, w.Events(), 3*time.Second, func(e Event) bool {
			return e.RelPath == "locked/.syncignore" && e.Kind == EventDelete
		})
		if ev.IsDir {
			t.Fatalf("expected non-dir EventDelete for locked/.syncignore, got %+v", ev)
		}

		// UpdateMatcher with reloaded rules attaches watches to locked/ and locked/sub/.
		nextMatcher, err := ignore.LoadMatcher(context.Background(), root, opts)
		if err != nil {
			t.Fatalf("LoadMatcher(after delete): %v", err)
		}
		if err := w.UpdateMatcher(ctx, nextMatcher); err != nil {
			t.Fatalf("UpdateMatcher: %v", err)
		}
		if err := os.WriteFile(filepath.Join(lockedSub, "unignored.txt"), []byte("now synced"), 0o644); err != nil {
			t.Fatalf("WriteFile(unignored.txt): %v", err)
		}
		waitForMatchingEvent(t, w.Events(), 3*time.Second, func(e Event) bool {
			return e.RelPath == "locked/sub/unignored.txt" && e.Kind == EventCreate
		})

		// Re-add .syncignore and call UpdateMatcher: child watches must be dropped again.
		if err := os.WriteFile(syncignorePath, nil, 0o644); err != nil {
			t.Fatalf("WriteFile(re-add .syncignore): %v", err)
		}
		waitForMatchingEvent(t, w.Events(), 3*time.Second, func(e Event) bool {
			return e.RelPath == "locked/.syncignore" && e.Kind == EventCreate
		})
		reloadedMatcher, err := ignore.LoadMatcher(context.Background(), root, opts)
		if err != nil {
			t.Fatalf("LoadMatcher(re-add): %v", err)
		}
		if err := w.UpdateMatcher(ctx, reloadedMatcher); err != nil {
			t.Fatalf("UpdateMatcher(re-add): %v", err)
		}
		if err := os.WriteFile(filepath.Join(lockedSub, "ignored_again.txt"), []byte("skip"), 0o644); err != nil {
			t.Fatalf("WriteFile(ignored_again.txt): %v", err)
		}
		if evs := collectEventsFor(w.Events(), 200*time.Millisecond); len(evs) != 0 {
			t.Fatalf("expected zero events after re-adding .syncignore, got %+v", evs)
		}
	})

	t.Run("UpdateMatcher re-attaches watches when .gitignore rule removed", func(t *testing.T) {
		root := t.TempDir()
		giPath := filepath.Join(root, ".gitignore")
		if err := os.WriteFile(giPath, []byte("gen/\n"), 0o644); err != nil {
			t.Fatalf("WriteFile(.gitignore): %v", err)
		}
		genDir := filepath.Join(root, "gen")
		if err := os.MkdirAll(genDir, 0o755); err != nil {
			t.Fatalf("MkdirAll(gen): %v", err)
		}

		opts := ignore.Options{
			RespectGitignore: true,
			CaseInsensitive:  runtime.GOOS == "windows",
		}
		m1, err := ignore.LoadMatcher(context.Background(), root, opts)
		if err != nil {
			t.Fatalf("LoadMatcher 1: %v", err)
		}
		w, err := New(root, m1, 50*time.Millisecond)
		if err != nil {
			t.Fatalf("New: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		if err := w.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		defer func() { _ = w.Close() }()

		if err := os.WriteFile(filepath.Join(genDir, "a.txt"), []byte("ignored"), 0o644); err != nil {
			t.Fatalf("WriteFile(gen/a.txt): %v", err)
		}
		if evs := collectEventsFor(w.Events(), 200*time.Millisecond); len(evs) != 0 {
			t.Fatalf("expected zero events inside gitignored dir, got %+v", evs)
		}

		if err := os.WriteFile(giPath, []byte(""), 0o644); err != nil {
			t.Fatalf("WriteFile(clear .gitignore): %v", err)
		}
		waitForMatchingEvent(t, w.Events(), 3*time.Second, func(e Event) bool {
			return e.RelPath == ".gitignore"
		})
		m2, err := ignore.LoadMatcher(context.Background(), root, opts)
		if err != nil {
			t.Fatalf("LoadMatcher 2: %v", err)
		}
		if err := w.UpdateMatcher(ctx, m2); err != nil {
			t.Fatalf("UpdateMatcher: %v", err)
		}
		if err := os.WriteFile(filepath.Join(genDir, "b.txt"), []byte("synced"), 0o644); err != nil {
			t.Fatalf("WriteFile(gen/b.txt): %v", err)
		}
		waitForMatchingEvent(t, w.Events(), 3*time.Second, func(e Event) bool {
			return e.RelPath == "gen/b.txt" && e.Kind == EventCreate
		})
	})
}
