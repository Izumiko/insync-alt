package mockdrive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"insync-alt/internal/backend"
)

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func TestMockDrive_UploadDownloadMoveDelete(t *testing.T) {
	ctx := context.Background()
	drive := New(backend.Capabilities{
		SupportsChangeNotify: true,
		SupportsServerMove:   true,
		SupportsHash:         true,
		CaseSensitive:        true,
	})

	payload := []byte("hello deterministic mockdrive")
	modTime := time.Date(2026, 5, 1, 10, 20, 30, 0, time.UTC)

	var uploadCalls int
	var lastUploadWritten, lastUploadTotal int64
	uploaded, err := drive.Upload(ctx, "Docs/note.txt", bytes.NewReader(payload), int64(len(payload)), modTime, func(written, total int64) {
		uploadCalls++
		lastUploadWritten = written
		lastUploadTotal = total
	})
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if uploaded.RemoteID == "" {
		t.Fatal("expected non-empty RemoteID")
	}
	if uploaded.RelPath != "Docs/note.txt" || uploaded.NormKey != "docs/note.txt" {
		t.Fatalf("unexpected paths: %+v", uploaded)
	}
	if uploaded.ContentHash != sha256Hex(payload) {
		t.Fatalf("ContentHash = %q, want %q", uploaded.ContentHash, sha256Hex(payload))
	}
	if uploaded.ETag == "" {
		t.Fatal("expected non-empty ETag")
	}
	if uploaded.Size != int64(len(payload)) {
		t.Fatalf("Size = %d, want %d", uploaded.Size, len(payload))
	}
	if !uploaded.ModTime.Equal(modTime) {
		t.Fatalf("ModTime = %v, want %v", uploaded.ModTime, modTime)
	}
	if uploadCalls == 0 || lastUploadWritten != int64(len(payload)) || lastUploadTotal != int64(len(payload)) {
		t.Fatalf("unexpected upload progress: calls=%d written=%d total=%d", uploadCalls, lastUploadWritten, lastUploadTotal)
	}

	// Re-uploading at the same path preserves RemoteID while updating content and ETag.
	payload2 := []byte("updated deterministic mockdrive content")
	reuploaded, err := drive.Upload(ctx, "Docs/note.txt", bytes.NewReader(payload2), int64(len(payload2)), modTime.Add(time.Minute), nil)
	if err != nil {
		t.Fatalf("re-Upload failed: %v", err)
	}
	if reuploaded.RemoteID != uploaded.RemoteID {
		t.Fatalf("RemoteID changed on overwrite: got %q, want %q", reuploaded.RemoteID, uploaded.RemoteID)
	}
	if reuploaded.ContentHash != sha256Hex(payload2) {
		t.Fatalf("updated ContentHash = %q, want %q", reuploaded.ContentHash, sha256Hex(payload2))
	}
	if reuploaded.ETag == uploaded.ETag {
		t.Fatal("expected ETag to change on overwrite")
	}

	// Move preserves RemoteID and updates RelPath.
	moved, err := drive.Move(ctx, "Docs/note.txt", "Archive/renamed.txt")
	if err != nil {
		t.Fatalf("Move failed: %v", err)
	}
	if moved.RemoteID != uploaded.RemoteID {
		t.Fatalf("Move changed RemoteID: got %q, want %q", moved.RemoteID, uploaded.RemoteID)
	}
	if moved.RelPath != "Archive/renamed.txt" || moved.NormKey != "archive/renamed.txt" {
		t.Fatalf("unexpected moved paths: %+v", moved)
	}
	if _, err := drive.Stat(ctx, "Docs/note.txt"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("Stat old path err = %v, want ErrNotFound", err)
	}

	// Download streams exact bytes and invokes ProgressFunc.
	var buf bytes.Buffer
	var dlCalls int
	var lastDLWritten, lastDLTotal int64
	downloaded, err := drive.Download(ctx, "Archive/renamed.txt", &buf, func(written, total int64) {
		dlCalls++
		lastDLWritten = written
		lastDLTotal = total
	})
	if err != nil {
		t.Fatalf("Download failed: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), payload2) {
		t.Fatalf("downloaded bytes = %q, want %q", buf.String(), string(payload2))
	}
	if downloaded.RemoteID != uploaded.RemoteID {
		t.Fatalf("Download RemoteID = %q, want %q", downloaded.RemoteID, uploaded.RemoteID)
	}
	if dlCalls == 0 || lastDLWritten != int64(len(payload2)) || lastDLTotal != int64(len(payload2)) {
		t.Fatalf("unexpected download progress: calls=%d written=%d total=%d", dlCalls, lastDLWritten, lastDLTotal)
	}

	// List returns deterministic sorted entries.
	listed, err := drive.List(ctx, "")
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(listed) < 3 {
		t.Fatalf("expected at least 3 entries (Docs, Archive, Archive/renamed.txt), got %d: %+v", len(listed), listed)
	}

	// Delete removes entry and subsequent Stat returns ErrNotFound.
	if err := drive.Delete(ctx, "Archive/renamed.txt"); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, err := drive.Stat(ctx, "Archive/renamed.txt"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("Stat after Delete err = %v, want ErrNotFound", err)
	}
}

func TestMockDrive_FaultInjection(t *testing.T) {
	ctx := context.Background()
	drive := New(backend.Capabilities{
		SupportsChangeNotify: true,
		SupportsServerMove:   true,
		SupportsHash:         true,
	})

	rateErr := &backend.ErrRateLimit{RetryAfter: 250 * time.Millisecond}
	drive.InjectError("upload", "a.txt", rateErr)

	_, err := drive.Upload(ctx, "a.txt", bytes.NewReader([]byte("x")), 1, time.Now().UTC(), nil)
	var gotRL *backend.ErrRateLimit
	if !errors.As(err, &gotRL) {
		t.Fatalf("expected *backend.ErrRateLimit, got %v", err)
	}
	if gotRL.RetryAfter != 250*time.Millisecond {
		t.Fatalf("RetryAfter = %v, want 250ms", gotRL.RetryAfter)
	}

	drive.InjectError("upload", "a.txt", backend.ErrTransient)
	_, err = drive.Upload(ctx, "a.txt", bytes.NewReader([]byte("x")), 1, time.Now().UTC(), nil)
	if !errors.Is(err, backend.ErrTransient) {
		t.Fatalf("expected backend.ErrTransient, got %v", err)
	}

	drive.ClearError("upload", "a.txt")
	if _, err := drive.Upload(ctx, "a.txt", bytes.NewReader([]byte("x")), 1, time.Now().UTC(), nil); err != nil {
		t.Fatalf("Upload after ClearError failed: %v", err)
	}

	drive.InjectError("stat", "*", backend.ErrAuthRequired)
	if _, err := drive.Stat(ctx, "a.txt"); !errors.Is(err, backend.ErrAuthRequired) {
		t.Fatalf("Stat wildcard err = %v, want ErrAuthRequired", err)
	}
	drive.ClearError("stat", "*")

	drive.InjectError("delete", "a.txt", backend.ErrPermissionDenied)
	if err := drive.Delete(ctx, "a.txt"); !errors.Is(err, backend.ErrPermissionDenied) {
		t.Fatalf("Delete err = %v, want ErrPermissionDenied", err)
	}
	drive.ClearError("delete", "a.txt")

	// SetLatency respects context cancellation.
	drive.SetLatency("stat", 500*time.Millisecond)
	cancelCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, err := drive.Stat(cancelCtx, "a.txt"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Stat with latency timeout err = %v, want DeadlineExceeded", err)
	}
}

func TestMockDrive_WatchChangesAndCaseCollision(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	drive := New(backend.Capabilities{
		SupportsChangeNotify: true,
		SupportsServerMove:   true,
		SupportsHash:         true,
		CaseSensitive:        true,
	})

	ch, err := drive.WatchChanges(ctx)
	if err != nil {
		t.Fatalf("WatchChanges failed: %v", err)
	}

	modTime := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	if _, err := drive.SimulateEdit("notes/todo.md", []byte("- item 1"), modTime); err != nil {
		t.Fatalf("SimulateEdit failed: %v", err)
	}
	if _, err := drive.SimulateRename("notes/todo.md", "notes/done.md"); err != nil {
		t.Fatalf("SimulateRename failed: %v", err)
	}
	if err := drive.SimulateDelete("notes/done.md"); err != nil {
		t.Fatalf("SimulateDelete failed: %v", err)
	}

	readEvent := func() backend.ChangeEvent {
		t.Helper()
		select {
		case ev, ok := <-ch:
			if !ok {
				t.Fatal("WatchChanges channel closed unexpectedly")
			}
			return ev
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for ChangeEvent")
			return backend.ChangeEvent{}
		}
	}

	evEdit := readEvent()
	if evEdit.RelPath != "notes/todo.md" || evEdit.IsDir {
		t.Fatalf("unexpected edit event: %+v", evEdit)
	}

	evRename1 := readEvent()
	evRename2 := readEvent()
	renamePaths := map[string]bool{evRename1.RelPath: true, evRename2.RelPath: true}
	if !renamePaths["notes/todo.md"] || !renamePaths["notes/done.md"] {
		t.Fatalf("unexpected rename events: %+v, %+v", evRename1, evRename2)
	}

	evDel := readEvent()
	if evDel.RelPath != "notes/done.md" || evDel.IsDir {
		t.Fatalf("unexpected delete event: %+v", evDel)
	}

	// Case collision stores two distinct RemoteIDs when CaseSensitive=true.
	entryA, entryB, err := drive.SimulateCaseCollision(
		"Docs/ReadMe.txt",
		"docs/readme.txt",
		[]byte("UPPER"),
		[]byte("lower"),
	)
	if err != nil {
		t.Fatalf("SimulateCaseCollision failed: %v", err)
	}
	if entryA.RemoteID == "" || entryB.RemoteID == "" || entryA.RemoteID == entryB.RemoteID {
		t.Fatalf("expected two distinct RemoteIDs, got %q and %q", entryA.RemoteID, entryB.RemoteID)
	}
	if entryA.NormKey != entryB.NormKey || entryA.NormKey != "docs/readme.txt" {
		t.Fatalf("expected identical NormKey docs/readme.txt, got %q and %q", entryA.NormKey, entryB.NormKey)
	}

	var bufA, bufB bytes.Buffer
	if _, err := drive.Download(ctx, "Docs/ReadMe.txt", &bufA, nil); err != nil {
		t.Fatalf("Download Docs/ReadMe.txt failed: %v", err)
	}
	if _, err := drive.Download(ctx, "docs/readme.txt", &bufB, nil); err != nil {
		t.Fatalf("Download docs/readme.txt failed: %v", err)
	}
	if bufA.String() != "UPPER" || bufB.String() != "lower" {
		t.Fatalf("unexpected collision contents: %q / %q", bufA.String(), bufB.String())
	}

	snap := drive.Snapshot()
	if len(snap) == 0 {
		t.Fatal("expected non-empty Snapshot")
	}

	cancel()
	select {
	case _, ok := <-ch:
		for ok {
			_, ok = <-ch
		}
	case <-time.After(time.Second):
		t.Fatal("expected WatchChanges channel to close on ctx cancellation")
	}
}

func TestMockDrive_DirMoveDeleteAndCaseInsensitive(t *testing.T) {
	ctx := context.Background()
	drive := New(backend.Capabilities{
		SupportsChangeNotify: false,
		SupportsServerMove:   false,
		SupportsHash:         true,
		CaseSensitive:        false,
	})

	if _, err := drive.WatchChanges(ctx); err == nil {
		t.Fatal("expected WatchChanges error when SupportsChangeNotify=false")
	}
	if _, err := drive.Mkdir(ctx, "Projects/Sub"); err != nil {
		t.Fatalf("Mkdir failed: %v", err)
	}
	child, err := drive.Upload(ctx, "projects/sub/Spec.md", bytes.NewReader([]byte("spec")), 4, time.Now().UTC(), nil)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if _, err := drive.Stat(ctx, "PROJECTS/SUB/spec.md"); err != nil {
		t.Fatalf("case-insensitive Stat failed: %v", err)
	}
	if _, _, err := drive.SimulateCaseCollision("Docs/A.txt", "docs/a.txt", []byte("1"), []byte("2")); err == nil {
		t.Fatal("expected SimulateCaseCollision to fail when CaseSensitive=false")
	}
	if _, err := drive.Move(ctx, "Projects", "Archived"); err == nil {
		t.Fatal("expected Move error when SupportsServerMove=false")
	}

	// Test directory move & recursive delete on a SupportsServerMove=true drive.
	moveDrive := New(backend.Capabilities{
		SupportsServerMove: true,
		SupportsHash:       true,
		CaseSensitive:      false,
	})
	dirEntry, err := moveDrive.Mkdir(ctx, "Projects")
	if err != nil {
		t.Fatalf("Mkdir failed: %v", err)
	}
	fileEntry, err := moveDrive.Upload(ctx, "projects/sub/Spec.md", bytes.NewReader([]byte("spec")), 4, time.Now().UTC(), nil)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}

	movedDir, err := moveDrive.Move(ctx, "projects", "Archive")
	if err != nil {
		t.Fatalf("dir Move failed: %v", err)
	}
	if movedDir.RemoteID != dirEntry.RemoteID {
		t.Fatalf("dir RemoteID changed: got %q, want %q", movedDir.RemoteID, dirEntry.RemoteID)
	}
	movedChild, err := moveDrive.Stat(ctx, "Archive/sub/Spec.md")
	if err != nil {
		t.Fatalf("Stat moved child failed: %v", err)
	}
	if movedChild.RemoteID != fileEntry.RemoteID {
		t.Fatalf("child RemoteID changed: got %q, want %q", movedChild.RemoteID, fileEntry.RemoteID)
	}
	if err := moveDrive.Delete(ctx, "Archive"); err != nil {
		t.Fatalf("recursive Delete failed: %v", err)
	}
	if _, err := moveDrive.Stat(ctx, "Archive/sub/Spec.md"); !errors.Is(err, backend.ErrNotFound) {
		t.Fatalf("expected child ErrNotFound after dir Delete, got %v", err)
	}
	_ = child
}

func TestMockDrive_ConcurrentAccess(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	drive := New(backend.Capabilities{
		SupportsChangeNotify: true,
		SupportsServerMove:   true,
		SupportsHash:         true,
		CaseSensitive:        true,
	})

	ch, err := drive.WatchChanges(ctx)
	if err != nil {
		t.Fatalf("WatchChanges failed: %v", err)
	}
	go func() {
		for range ch {
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p := fmt.Sprintf("dir-%d/file.txt", idx)
			data := []byte(fmt.Sprintf("payload-%d", idx))
			if _, err := drive.Upload(ctx, p, bytes.NewReader(data), int64(len(data)), time.Now().UTC(), nil); err != nil {
				t.Errorf("Upload %s: %v", p, err)
			}
			var buf bytes.Buffer
			if _, err := drive.Download(ctx, p, &buf, nil); err != nil {
				t.Errorf("Download %s: %v", p, err)
			}
			if _, err := drive.SimulateEdit(p, data, time.Now().UTC()); err != nil {
				t.Errorf("SimulateEdit %s: %v", p, err)
			}
			if _, err := drive.List(ctx, ""); err != nil {
				t.Errorf("List: %v", err)
			}
			_ = drive.Snapshot()
		}(i)
	}
	wg.Wait()
}

func TestMockDrive_SupportsHashFalse(t *testing.T) {
	ctx := context.Background()
	drive := New(backend.Capabilities{
		SupportsChangeNotify: true,
		SupportsServerMove:   true,
		SupportsHash:         false,
		CaseSensitive:        true,
	})

	modTime := time.Date(2026, 5, 2, 8, 0, 0, 0, time.UTC)
	uploaded, err := drive.Upload(ctx, "Docs/nohash.txt", bytes.NewReader([]byte("alpha")), 5, modTime, nil)
	if err != nil {
		t.Fatalf("Upload failed: %v", err)
	}
	if uploaded.ContentHash != "" {
		t.Fatalf("Upload ContentHash = %q, want empty when SupportsHash=false", uploaded.ContentHash)
	}
	if uploaded.ETag == "" {
		t.Fatal("expected non-empty ETag when SupportsHash=false")
	}

	statted, err := drive.Stat(ctx, "Docs/nohash.txt")
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}
	if statted.ContentHash != "" {
		t.Fatalf("Stat ContentHash = %q, want empty when SupportsHash=false", statted.ContentHash)
	}

	listed, err := drive.List(ctx, "")
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	for _, entry := range listed {
		if entry.ContentHash != "" {
			t.Fatalf("List entry %q ContentHash = %q, want empty when SupportsHash=false", entry.RelPath, entry.ContentHash)
		}
	}

	moved, err := drive.Move(ctx, "Docs/nohash.txt", "Docs/nohash-moved.txt")
	if err != nil {
		t.Fatalf("Move failed: %v", err)
	}
	if moved.ContentHash != "" {
		t.Fatalf("Move ContentHash = %q, want empty when SupportsHash=false", moved.ContentHash)
	}
	if moved.ETag == "" || moved.ETag == uploaded.ETag {
		t.Fatalf("expected updated non-empty ETag after Move, got %q (before %q)", moved.ETag, uploaded.ETag)
	}

	edited, err := drive.SimulateEdit("Docs/sim.txt", []byte("beta"), modTime)
	if err != nil {
		t.Fatalf("SimulateEdit failed: %v", err)
	}
	if edited.ContentHash != "" {
		t.Fatalf("SimulateEdit ContentHash = %q, want empty when SupportsHash=false", edited.ContentHash)
	}
}
