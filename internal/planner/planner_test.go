package planner_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/ignore"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/planner"
	"insync-alt/internal/state"
	"insync-alt/internal/watcher"
)

func baseTime() time.Time {
	return time.Date(2026, 12, 23, 14, 5, 9, 0, time.UTC)
}

func makeMatcher(t *testing.T, custom ...string) *ignore.Matcher {
	t.Helper()
	m, err := ignore.NewMatcher(custom)
	if err != nil {
		t.Fatalf("ignore.NewMatcher(%v): %v", custom, err)
	}
	return m
}

func makeBaseFile(relPath, localID, remoteID string, size int64, mtime time.Time, hash, etag string) state.Entry {
	return state.Entry{
		MappingID:     "map-1",
		RelPath:       relPath,
		NormKey:       pathutil.NormKey(relPath),
		Kind:          state.EntryKindFile,
		LocalFileID:   localID,
		RemoteID:      remoteID,
		Size:          size,
		LocalMtimeNS:  mtime.UTC().UnixNano(),
		RemoteMtimeNS: mtime.UTC().UnixNano(),
		ContentHash:   hash,
		RemoteETag:    etag,
		SyncState:     "synced",
		UpdatedAt:     mtime.UTC(),
	}
}

func makeBaseDir(relPath, localID, remoteID string, mtime time.Time) state.Entry {
	return state.Entry{
		MappingID:     "map-1",
		RelPath:       relPath,
		NormKey:       pathutil.NormKey(relPath),
		Kind:          state.EntryKindDir,
		LocalFileID:   localID,
		RemoteID:      remoteID,
		LocalMtimeNS:  mtime.UTC().UnixNano(),
		RemoteMtimeNS: mtime.UTC().UnixNano(),
		SyncState:     "synced",
		UpdatedAt:     mtime.UTC(),
	}
}

func makeLocalFile(relPath, localID string, size int64, mtime time.Time, hash string) watcher.LocalEntry {
	return watcher.LocalEntry{
		RelPath:     relPath,
		NormKey:     pathutil.NormKey(relPath),
		IsDir:       false,
		Size:        size,
		ModTime:     mtime.UTC(),
		LocalFileID: localID,
		ContentHash: hash,
	}
}

func makeLocalDir(relPath, localID string, mtime time.Time) watcher.LocalEntry {
	return watcher.LocalEntry{
		RelPath:     relPath,
		NormKey:     pathutil.NormKey(relPath),
		IsDir:       true,
		ModTime:     mtime.UTC(),
		LocalFileID: localID,
	}
}

func makeRemoteFile(relPath, remoteID string, size int64, mtime time.Time, hash, etag string) backend.RemoteEntry {
	return backend.RemoteEntry{
		RelPath:     relPath,
		NormKey:     pathutil.NormKey(relPath),
		RemoteID:    remoteID,
		IsDir:       false,
		Size:        size,
		ModTime:     mtime.UTC(),
		ContentHash: hash,
		ETag:        etag,
	}
}

func makeRemoteDir(relPath, remoteID string, mtime time.Time, etag string) backend.RemoteEntry {
	return backend.RemoteEntry{
		RelPath:  relPath,
		NormKey:  pathutil.NormKey(relPath),
		RemoteID: remoteID,
		IsDir:    true,
		ModTime:  mtime.UTC(),
		ETag:     etag,
	}
}

func findActions(actions []planner.Action, kind planner.ActionKind, relPath string) []planner.Action {
	var out []planner.Action
	for _, a := range actions {
		if a.Kind == kind && (relPath == "" || a.RelPath == relPath) {
			out = append(out, a)
		}
	}
	return out
}

func indexOfAction(actions []planner.Action, kind planner.ActionKind, relPath string) int {
	for i, a := range actions {
		if a.Kind == kind && a.RelPath == relPath {
			return i
		}
	}
	return -1
}

func assertNoActionKind(t *testing.T, actions []planner.Action, forbidden ...planner.ActionKind) {
	t.Helper()
	for _, a := range actions {
		if slices.Contains(forbidden, a.Kind) {
			t.Fatalf("unexpected action %+v (forbidden kinds: %v)", a, forbidden)
		}
	}
}

func TestPlan_TwoWayTruthTable(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)
	matcher := makeMatcher(t, "*.tmp")

	tests := []struct {
		name      string
		base      []state.Entry
		local     []watcher.LocalEntry
		remote    []backend.RemoteEntry
		wantKinds map[string]planner.ActionKind
		wantEmpty bool
	}{
		{
			name:      "new local file -> Upload",
			local:     []watcher.LocalEntry{makeLocalFile("new.txt", "f1", 12, t1, "")},
			wantKinds: map[string]planner.ActionKind{"new.txt": planner.Upload},
		},
		{
			name:      "new local dir -> MkdirRemote",
			local:     []watcher.LocalEntry{makeLocalDir("newdir", "d1", t1)},
			wantKinds: map[string]planner.ActionKind{"newdir": planner.MkdirRemote},
		},
		{
			name:      "new remote file -> Download",
			remote:    []backend.RemoteEntry{makeRemoteFile("remote.txt", "r1", 20, t1, "h1", "e1")},
			wantKinds: map[string]planner.ActionKind{"remote.txt": planner.Download},
		},
		{
			name:      "new remote dir -> MkdirLocal",
			remote:    []backend.RemoteEntry{makeRemoteDir("remotedir", "rd1", t1, "ed1")},
			wantKinds: map[string]planner.ActionKind{"remotedir": planner.MkdirLocal},
		},
		{
			name:      "local edit -> Upload",
			base:      []state.Entry{makeBaseFile("doc.txt", "f1", "r1", 10, t0, "h0", "e0")},
			local:     []watcher.LocalEntry{makeLocalFile("doc.txt", "f1", 15, t1, "")},
			remote:    []backend.RemoteEntry{makeRemoteFile("doc.txt", "r1", 10, t0, "h0", "e0")},
			wantKinds: map[string]planner.ActionKind{"doc.txt": planner.Upload},
		},
		{
			name:      "remote edit -> Download",
			base:      []state.Entry{makeBaseFile("doc.txt", "f1", "r1", 10, t0, "h0", "e0")},
			local:     []watcher.LocalEntry{makeLocalFile("doc.txt", "f1", 10, t0, "")},
			remote:    []backend.RemoteEntry{makeRemoteFile("doc.txt", "r1", 22, t1, "h1", "e1")},
			wantKinds: map[string]planner.ActionKind{"doc.txt": planner.Download},
		},
		{
			name:      "local delete -> DeleteRemote",
			base:      []state.Entry{makeBaseFile("gone.txt", "f1", "r1", 10, t0, "h0", "e0")},
			remote:    []backend.RemoteEntry{makeRemoteFile("gone.txt", "r1", 10, t0, "h0", "e0")},
			wantKinds: map[string]planner.ActionKind{"gone.txt": planner.DeleteRemote},
		},
		{
			name:      "remote delete -> DeleteLocal",
			base:      []state.Entry{makeBaseFile("gone.txt", "f1", "r1", 10, t0, "h0", "e0")},
			local:     []watcher.LocalEntry{makeLocalFile("gone.txt", "f1", 10, t0, "")},
			wantKinds: map[string]planner.ActionKind{"gone.txt": planner.DeleteLocal},
		},
		{
			name:      "same-SHA256 concurrent edit -> MarkSynced (no conflict)",
			base:      []state.Entry{makeBaseFile("same.txt", "f1", "r1", 10, t0, "h0", "e0")},
			local:     []watcher.LocalEntry{makeLocalFile("same.txt", "f1", 18, t1, "h-same")},
			remote:    []backend.RemoteEntry{makeRemoteFile("same.txt", "r1", 18, t1.Add(time.Second), "h-same", "e2")},
			wantKinds: map[string]planner.ActionKind{"same.txt": planner.MarkSynced},
		},
		{
			name:      "initial both sides with identical SHA256 -> MarkSynced (no conflict)",
			local:     []watcher.LocalEntry{makeLocalFile("init.txt", "f1", 18, t0, "h-same")},
			remote:    []backend.RemoteEntry{makeRemoteFile("init.txt", "r1", 18, t1, "h-same", "e1")},
			wantKinds: map[string]planner.ActionKind{"init.txt": planner.MarkSynced},
		},
		{
			name:      "unchanged synced file -> no action",
			base:      []state.Entry{makeBaseFile("steady.txt", "f1", "r1", 10, t0, "h0", "e0")},
			local:     []watcher.LocalEntry{makeLocalFile("steady.txt", "f1", 10, t0, "")},
			remote:    []backend.RemoteEntry{makeRemoteFile("steady.txt", "r1", 10, t0, "h0", "e0")},
			wantEmpty: true,
		},
		{
			name:      "directory on both sides already in base -> no conflict, no op",
			base:      []state.Entry{makeBaseDir("docs", "d1", "rd1", t0)},
			local:     []watcher.LocalEntry{makeLocalDir("docs", "d1", t1)},
			remote:    []backend.RemoteEntry{makeRemoteDir("docs", "rd1", t1, "ed2")},
			wantEmpty: true,
		},
		{
			name:      "directory on both sides initial -> MarkSynced (no conflict)",
			local:     []watcher.LocalEntry{makeLocalDir("docs", "d1", t1)},
			remote:    []backend.RemoteEntry{makeRemoteDir("docs", "rd1", t1, "ed1")},
			wantKinds: map[string]planner.ActionKind{"docs": planner.MarkSynced},
		},
		{
			name:      "ignored local and remote entries skipped",
			base:      []state.Entry{makeBaseFile("old.tmp", "f1", "r1", 5, t0, "h0", "e0")},
			local:     []watcher.LocalEntry{makeLocalFile(".DS_Store", "f2", 4, t1, ""), makeLocalFile(".insync-alt.tmp.abc", "f3", 4, t1, "")},
			remote:    []backend.RemoteEntry{makeRemoteFile("old.tmp", "r1", 5, t0, "h0", "e0"), makeRemoteFile("Thumbs.db", "r2", 8, t1, "h2", "e2")},
			wantEmpty: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res := planner.Plan(planner.PlanInput{
				Mapping: state.Mapping{
					ID:             "map-1",
					Mode:           state.ModeTwoWay,
					ConflictPolicy: state.PolicyQueue,
				},
				EffectiveConflictPolicy: state.PolicyQueue,
				Hostname:                "devbox",
				Now:                     t1,
				Base:                    tc.base,
				Local:                   tc.local,
				Remote:                  tc.remote,
				IgnoreMatcher:           matcher,
			})

			if tc.wantEmpty {
				if len(res.Actions) != 0 {
					t.Fatalf("expected 0 actions, got %+v", res.Actions)
				}
				return
			}

			if len(res.Actions) != len(tc.wantKinds) {
				t.Fatalf("got %d actions %+v, want %d (%v)", len(res.Actions), res.Actions, len(tc.wantKinds), tc.wantKinds)
			}
			for path, wantKind := range tc.wantKinds {
				got := findActions(res.Actions, wantKind, path)
				if len(got) != 1 {
					t.Fatalf("expected 1 %s action for %q, got %+v (all: %+v)", wantKind, path, got, res.Actions)
				}
			}
		})
	}
}

func TestPlan_MoveCorrelationAndRaces(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(5 * time.Second)

	t.Run("local file move via LocalFileID -> MoveRemote (not DeleteRemote + Upload)", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Base:    []state.Entry{makeBaseFile("a.txt", "fid-1", "rid-1", 10, t0, "h1", "e1")},
			Local:   []watcher.LocalEntry{makeLocalFile("sub/b.txt", "fid-1", 10, t0, "")},
			Remote:  []backend.RemoteEntry{makeRemoteFile("a.txt", "rid-1", 10, t0, "h1", "e1")},
			Now:     t1,
		})

		assertNoActionKind(t, res.Actions, planner.DeleteRemote, planner.Upload, planner.RecordConflict)
		moves := findActions(res.Actions, planner.MoveRemote, "a.txt")
		if len(moves) != 1 || moves[0].TargetRelPath != "sub/b.txt" {
			t.Fatalf("expected MoveRemote a.txt -> sub/b.txt, got %+v", res.Actions)
		}
	})

	t.Run("local directory move -> single MoveRemote for dir, no duplicate child moves", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Base: []state.Entry{
				makeBaseDir("docs", "d1", "rd1", t0),
				makeBaseFile("docs/a.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("archive", "d1", t0),
				makeLocalFile("archive/a.txt", "f1", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("docs", "rd1", t0, "ed1"),
				makeRemoteFile("docs/a.txt", "r1", 10, t0, "h1", "e1"),
			},
			Now: t1,
		})

		assertNoActionKind(t, res.Actions, planner.DeleteRemote, planner.Upload, planner.DeleteLocal)
		moves := findActions(res.Actions, planner.MoveRemote, "")
		if len(moves) != 1 || moves[0].RelPath != "docs" || moves[0].TargetRelPath != "archive" {
			t.Fatalf("expected single MoveRemote docs -> archive, got %+v", res.Actions)
		}
	})

	t.Run("remote move via RemoteID + simultaneous local edit -> MoveLocal + Upload without duplicating", func(t *testing.T) {
		// Remote ETag bumped by MockDrive on move even when SupportsHash=false (empty ContentHash).
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Base:    []state.Entry{makeBaseFile("a.txt", "fid-1", "rid-1", 10, t0, "", "v1")},
			Local:   []watcher.LocalEntry{makeLocalFile("a.txt", "fid-1", 25, t1, "")},
			Remote:  []backend.RemoteEntry{makeRemoteFile("b.txt", "rid-1", 10, t0, "", "v2")},
			Now:     t1,
		})

		assertNoActionKind(t, res.Actions, planner.DeleteLocal, planner.DeleteRemote, planner.Download, planner.RecordConflict)
		moves := findActions(res.Actions, planner.MoveLocal, "a.txt")
		uploads := findActions(res.Actions, planner.Upload, "b.txt")
		if len(moves) != 1 || moves[0].TargetRelPath != "b.txt" || len(uploads) != 1 {
			t.Fatalf("expected MoveLocal(a.txt->b.txt) + Upload(b.txt), got %+v", res.Actions)
		}
		if indexOfAction(res.Actions, planner.MoveLocal, "a.txt") > indexOfAction(res.Actions, planner.Upload, "b.txt") {
			t.Fatalf("expected MoveLocal before Upload, got %+v", res.Actions)
		}
	})

	t.Run("remote move + remote edit + local edit with differing SHA256 -> MoveLocal + conflict", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Base:                    []state.Entry{makeBaseFile("a.txt", "fid-1", "rid-1", 10, t0, "h0", "v1")},
			Local:                   []watcher.LocalEntry{makeLocalFile("a.txt", "fid-1", 18, t1, "h-local")},
			Remote:                  []backend.RemoteEntry{makeRemoteFile("b.txt", "rid-1", 22, t1, "h-remote", "v2")},
			Now:                     t1,
		})

		moves := findActions(res.Actions, planner.MoveLocal, "a.txt")
		conflicts := findActions(res.Actions, planner.RecordConflict, "b.txt")
		if len(moves) != 1 || moves[0].TargetRelPath != "b.txt" || len(conflicts) != 1 || conflicts[0].ConflictKind != planner.ConflictLocalEditRemoteEdit {
			t.Fatalf("expected MoveLocal(a.txt->b.txt) + RecordConflict(b.txt), got %+v", res.Actions)
		}
	})

	t.Run("remote move + remote edit + local edit with identical SHA256 -> MoveLocal + MarkSynced", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Base:                    []state.Entry{makeBaseFile("a.txt", "fid-1", "rid-1", 10, t0, "h0", "v1")},
			Local:                   []watcher.LocalEntry{makeLocalFile("a.txt", "fid-1", 18, t1, "h-same")},
			Remote:                  []backend.RemoteEntry{makeRemoteFile("b.txt", "rid-1", 18, t1, "h-same", "v2")},
			Now:                     t1,
		})

		assertNoActionKind(t, res.Actions, planner.RecordConflict, planner.Upload, planner.Download)
		moves := findActions(res.Actions, planner.MoveLocal, "a.txt")
		synced := findActions(res.Actions, planner.MarkSynced, "b.txt")
		if len(moves) != 1 || moves[0].TargetRelPath != "b.txt" || len(synced) != 1 {
			t.Fatalf("expected MoveLocal(a.txt->b.txt) + MarkSynced(b.txt), got %+v", res.Actions)
		}
	})

	t.Run("atomic-save editor same path LocalFileID changed remote unchanged -> Upload", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Base:    []state.Entry{makeBaseFile("note.md", "fid-old", "rid-1", 10, t0, "h1", "e1")},
			Local:   []watcher.LocalEntry{makeLocalFile("note.md", "fid-new", 10, t0, "")},
			Remote:  []backend.RemoteEntry{makeRemoteFile("note.md", "rid-1", 10, t0, "h1", "e1")},
			Now:     t1,
		})

		assertNoActionKind(t, res.Actions, planner.DeleteRemote, planner.MoveRemote, planner.RecordConflict)
		uploads := findActions(res.Actions, planner.Upload, "note.md")
		if len(uploads) != 1 {
			t.Fatalf("expected Upload(note.md), got %+v", res.Actions)
		}
	})
}

func TestPlan_CaseCollisionOnCaseInsensitiveFS(t *testing.T) {
	t0 := baseTime()

	t.Run("queue policy emits RecordConflict path_case_collision", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Hostname:                "winbox",
			Now:                     t0,
			Remote: []backend.RemoteEntry{
				makeRemoteFile("Report.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("report.txt", "r2", 12, t0, "h2", "e2"),
			},
		})

		conflicts := findActions(res.Actions, planner.RecordConflict, "report.txt")
		if len(conflicts) != 1 || conflicts[0].ConflictKind != planner.ConflictPathCaseCollision {
			t.Fatalf("expected RecordConflict(path_case_collision) for report.txt, got %+v", res.Actions)
		}
		if len(findActions(res.Actions, planner.Download, "report.txt")) != 0 {
			t.Fatalf("colliding entry report.txt must not Download directly, got %+v", res.Actions)
		}
		if len(findActions(res.Actions, planner.Download, "Report.txt")) != 1 {
			t.Fatalf("canonical entry Report.txt should Download, got %+v", res.Actions)
		}
	})

	t.Run("auto_rename policy emits AutoRenameLocalConflict path_case_collision", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyAutoRename,
			CaseInsensitiveFS:       true,
			Hostname:                "win:box",
			Now:                     t0,
			Remote: []backend.RemoteEntry{
				makeRemoteFile("Report.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("report.txt", "r2", 12, t0, "h2", "e2"),
			},
		})

		renames := findActions(res.Actions, planner.AutoRenameLocalConflict, "report.txt")
		if len(renames) != 1 || renames[0].ConflictKind != planner.ConflictPathCaseCollision {
			t.Fatalf("expected AutoRenameLocalConflict(path_case_collision) for report.txt, got %+v", res.Actions)
		}
		wantTarget := "report (conflict winbox 2026-12-23 140509).txt"
		if renames[0].TargetRelPath != wantTarget || strings.Contains(renames[0].TargetRelPath, ":") {
			t.Fatalf("unexpected conflict target %q, want %q", renames[0].TargetRelPath, wantTarget)
		}
		if len(findActions(res.Actions, planner.Download, "Report.txt")) != 1 {
			t.Fatalf("canonical entry Report.txt should Download, got %+v", res.Actions)
		}
	})

	t.Run("case-sensitive FS syncs both without collision", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       false,
			Now:                     t0,
			Remote: []backend.RemoteEntry{
				makeRemoteFile("Report.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("report.txt", "r2", 12, t0, "h2", "e2"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.RecordConflict, planner.AutoRenameLocalConflict)
		if len(findActions(res.Actions, planner.Download, "")) != 2 {
			t.Fatalf("expected 2 Downloads on case-sensitive FS, got %+v", res.Actions)
		}
	})
}

func TestPlan_TwoWayConflictPolicies(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(15 * time.Second)
	t2 := t0.Add(20 * time.Second)

	t.Run("queue policy records all 4 conflict kinds while unrelated paths keep syncing", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Hostname:                "devbox",
			Now:                     t2,
			Base: []state.Entry{
				makeBaseFile("both.txt", "f1", "r1", 10, t0, "h0", "e0"),
				makeBaseFile("loc_edit_rem_del.txt", "f2", "r2", 10, t0, "h0", "e0"),
				makeBaseFile("loc_del_rem_edit.txt", "f3", "r3", 10, t0, "h0", "e0"),
				makeBaseFile("clean.txt", "f4", "r4", 10, t0, "h0", "e0"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("both.txt", "f1", 14, t1, "hl"),
				makeLocalFile("loc_edit_rem_del.txt", "f2", 16, t1, "hl2"),
				makeLocalFile("clean.txt", "f4", 19, t1, "hl4"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("both.txt", "r1", 18, t2, "hr", "er1"),
				makeRemoteFile("loc_del_rem_edit.txt", "r3", 21, t2, "hr3", "er3"),
				makeRemoteFile("clean.txt", "r4", 10, t0, "h0", "e0"),
				makeRemoteFile("Case.txt", "r5", 5, t0, "hc1", "ec1"),
				makeRemoteFile("case.txt", "r6", 6, t0, "hc2", "ec2"),
			},
		})

		checkConflict := func(path, kind string) {
			t.Helper()
			got := findActions(res.Actions, planner.RecordConflict, path)
			if len(got) != 1 || got[0].ConflictKind != kind {
				t.Fatalf("expected RecordConflict(%s, %s), got %+v", path, kind, got)
			}
		}
		checkConflict("both.txt", planner.ConflictLocalEditRemoteEdit)
		checkConflict("loc_edit_rem_del.txt", planner.ConflictLocalEditRemoteDelete)
		checkConflict("loc_del_rem_edit.txt", planner.ConflictLocalDeleteRemoteEdit)
		checkConflict("case.txt", planner.ConflictPathCaseCollision)

		if len(findActions(res.Actions, planner.Upload, "clean.txt")) != 1 {
			t.Fatalf("expected unrelated clean.txt to Upload, got %+v", res.Actions)
		}
	})

	t.Run("auto_rename policy handles edit-edit, edit-delete, delete-edit, and suffix collision", func(t *testing.T) {
		existingConflict := "both (conflict devbox 2026-12-23 140509).txt"
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyAutoRename,
			Hostname:                "devbox",
			Now:                     t0,
			Base: []state.Entry{
				makeBaseFile("both.txt", "f1", "r1", 10, t0, "h0", "e0"),
				makeBaseFile("loc_edit_rem_del.txt", "f2", "r2", 10, t0, "h0", "e0"),
				makeBaseFile("loc_del_rem_edit.txt", "f3", "r3", 10, t0, "h0", "e0"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("both.txt", "f1", 14, t1, "hl"),
				makeLocalFile(existingConflict, "f99", 3, t0, "hexist"),
				makeLocalFile("loc_edit_rem_del.txt", "f2", 16, t1, "hl2"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("both.txt", "r1", 18, t2, "hr", "er1"),
				makeRemoteFile("loc_del_rem_edit.txt", "r3", 21, t2, "hr3", "er3"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.RecordConflict)

		bothRename := findActions(res.Actions, planner.AutoRenameLocalConflict, "both.txt")
		if len(bothRename) != 1 || bothRename[0].TargetRelPath != "both (conflict devbox 2026-12-23 140509)_2.txt" {
			t.Fatalf("expected AutoRenameLocalConflict with _2 suffix on collision, got %+v", bothRename)
		}
		if len(findActions(res.Actions, planner.Download, "both.txt")) != 1 {
			t.Fatalf("expected Download(both.txt) after AutoRenameLocalConflict, got %+v", res.Actions)
		}
		if indexOfAction(res.Actions, planner.AutoRenameLocalConflict, "both.txt") > indexOfAction(res.Actions, planner.Download, "both.txt") {
			t.Fatalf("expected AutoRenameLocalConflict before Download, got %+v", res.Actions)
		}

		delRename := findActions(res.Actions, planner.AutoRenameLocalConflict, "loc_edit_rem_del.txt")
		if len(delRename) != 1 || delRename[0].TargetRelPath != "loc_edit_rem_del (conflict devbox 2026-12-23 140509).txt" {
			t.Fatalf("expected AutoRenameLocalConflict for loc_edit_rem_del.txt, got %+v", delRename)
		}
		if len(findActions(res.Actions, planner.Download, "loc_edit_rem_del.txt")) != 0 {
			t.Fatalf("loc_edit_rem_del.txt must not Download, got %+v", res.Actions)
		}

		if len(findActions(res.Actions, planner.Download, "loc_del_rem_edit.txt")) != 1 {
			t.Fatalf("expected Download for loc_del_rem_edit.txt under auto_rename, got %+v", res.Actions)
		}
	})
}

func TestPlan_BackupModeInvariants(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	t.Run("remote-only files and edits never Download or DeleteLocal; missing remote re-uploads", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                 "map-1",
				Mode:               state.ModeBackup,
				BackupDeleteRemote: false,
			},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("missing_remote.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseFile("deleted_local.txt", "f2", "r2", 10, t0, "h2", "e2"),
				makeBaseFile("remote_edited.txt", "f3", "r3", 10, t0, "h3", "e3"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("missing_remote.txt", "f1", 10, t0, ""),
				makeLocalFile("remote_edited.txt", "f3", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("remote_only.txt", "r0", 12, t1, "h0", "e0"),
				makeRemoteFile("deleted_local.txt", "r2", 10, t0, "h2", "e2"),
				makeRemoteFile("remote_edited.txt", "r3", 25, t1, "h3-new", "e3-new"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.Download, planner.DeleteLocal, planner.DeleteRemote, planner.MoveLocal)
		if len(findActions(res.Actions, planner.Upload, "missing_remote.txt")) != 1 {
			t.Fatalf("expected Upload for missing_remote.txt, got %+v", res.Actions)
		}
		if len(findActions(res.Actions, planner.RecordConflict, "remote_edited.txt")) != 1 {
			t.Fatalf("expected RecordConflict for external remote edit under queue, got %+v", res.Actions)
		}
	})

	t.Run("initial and external remote conflict under auto_rename -> AutoRenameRemoteConflict + Upload", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:   "map-1",
				Mode: state.ModeBackup,
			},
			EffectiveConflictPolicy: state.PolicyAutoRename,
			Now:                     t0,
			Base: []state.Entry{
				makeBaseFile("ext.txt", "f2", "r2", 10, t0, "h2", "e2"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("init.txt", "f1", 15, t1, "hl1"),
				makeLocalFile("ext.txt", "f2", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("init.txt", "r1", 20, t1, "hr1", "er1"),
				makeRemoteFile("ext.txt", "r2", 30, t1, "hr2", "er2"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.Download, planner.DeleteLocal, planner.AutoRenameLocalConflict, planner.RecordConflict)

		for _, name := range []string{"init", "ext"} {
			rel := name + ".txt"
			wantCloud := name + " (cloud conflict 2026-12-23 140509).txt"
			ren := findActions(res.Actions, planner.AutoRenameRemoteConflict, rel)
			up := findActions(res.Actions, planner.Upload, rel)
			if len(ren) != 1 || ren[0].TargetRelPath != wantCloud || len(up) != 1 {
				t.Fatalf("expected AutoRenameRemoteConflict(%q->%q) + Upload(%q), got %+v", rel, wantCloud, rel, res.Actions)
			}
			if indexOfAction(res.Actions, planner.AutoRenameRemoteConflict, rel) > indexOfAction(res.Actions, planner.Upload, rel) {
				t.Fatalf("expected AutoRenameRemoteConflict before Upload for %q, got %+v", rel, res.Actions)
			}
		}
	})

	t.Run("BackupDeleteRemote=true emits DeleteRemote on local delete", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                 "map-1",
				Mode:               state.ModeBackup,
				BackupDeleteRemote: true,
			},
			Now:    t1,
			Base:   []state.Entry{makeBaseFile("old.txt", "f1", "r1", 10, t0, "h1", "e1")},
			Remote: []backend.RemoteEntry{makeRemoteFile("old.txt", "r1", 10, t0, "h1", "e1")},
		})

		assertNoActionKind(t, res.Actions, planner.Download, planner.DeleteLocal)
		if len(findActions(res.Actions, planner.DeleteRemote, "old.txt")) != 1 {
			t.Fatalf("expected DeleteRemote(old.txt), got %+v", res.Actions)
		}
	})

	t.Run("remote move in backup mode never moves or deletes local", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeBackup},
			Now:     t1,
			Base:    []state.Entry{makeBaseFile("keep.txt", "f1", "r1", 10, t0, "h1", "e1")},
			Local:   []watcher.LocalEntry{makeLocalFile("keep.txt", "f1", 10, t0, "")},
			Remote:  []backend.RemoteEntry{makeRemoteFile("moved_on_cloud.txt", "r1", 10, t0, "h1", "e2")},
		})

		assertNoActionKind(t, res.Actions, planner.MoveLocal, planner.Download, planner.DeleteLocal)
		if len(findActions(res.Actions, planner.Upload, "keep.txt")) != 1 {
			t.Fatalf("expected Upload(keep.txt), got %+v", res.Actions)
		}
	})
}

func TestPlan_SelectiveSyncUnsyncProtection(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(5 * time.Second)
	matcher := makeMatcher(t, "*.tmp")

	t.Run("clean unmodified excluded folder -> DeleteLocal bottom-up, no DeleteRemote", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("work", "d1", "rd1", t0),
				makeBaseFile("work/a.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseFile("keep.txt", "f2", "r2", 5, t0, "h2", "e2"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("work", "d1", t0),
				makeLocalFile("work/a.txt", "f1", 10, t0, ""),
				makeLocalFile("keep.txt", "f2", 5, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("work", "rd1", t0, "ed1"),
				makeRemoteFile("work/a.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("keep.txt", "r2", 5, t0, "h2", "e2"),
			},
			SelectiveRules: []state.SelectiveRule{
				{RelPath: "work", NormKey: "work", Rule: state.SelectiveExclude},
			},
			IgnoreMatcher: matcher,
		})

		assertNoActionKind(t, res.Actions, planner.DeleteRemote, planner.SkipUnsyncProtected)
		dels := findActions(res.Actions, planner.DeleteLocal, "")
		if len(dels) != 2 || dels[0].RelPath != "work/a.txt" || dels[1].RelPath != "work" {
			t.Fatalf("expected bottom-up DeleteLocal [work/a.txt, work], got %+v", res.Actions)
		}
	})

	t.Run("excluded folder with IgnoredLocalPaths -> SkipUnsyncProtected, zero DeleteLocal", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("work", "d1", "rd1", t0),
				makeBaseFile("work/a.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("work", "d1", t0),
				makeLocalFile("work/a.txt", "f1", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("work", "rd1", t0, "ed1"),
				makeRemoteFile("work/a.txt", "r1", 10, t0, "h1", "e1"),
			},
			SelectiveRules: []state.SelectiveRule{
				{RelPath: "work", NormKey: "work", Rule: state.SelectiveExclude},
			},
			IgnoreMatcher:     matcher,
			IgnoredLocalPaths: []string{"work/.DS_Store"},
		})

		assertNoActionKind(t, res.Actions, planner.DeleteLocal, planner.DeleteRemote)
		skips := findActions(res.Actions, planner.SkipUnsyncProtected, "work")
		if len(skips) != 1 {
			t.Fatalf("expected SkipUnsyncProtected(work), got %+v", res.Actions)
		}
	})

	t.Run("excluded folder with ignored LocalEntry -> SkipUnsyncProtected, zero DeleteLocal", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("work", "d1", "rd1", t0),
				makeBaseFile("work/a.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("work", "d1", t0),
				makeLocalFile("work/a.txt", "f1", 10, t0, ""),
				makeLocalFile("work/scratch.tmp", "f9", 3, t1, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("work", "rd1", t0, "ed1"),
				makeRemoteFile("work/a.txt", "r1", 10, t0, "h1", "e1"),
			},
			SelectiveRules: []state.SelectiveRule{
				{RelPath: "work", NormKey: "work", Rule: state.SelectiveExclude},
			},
			IgnoreMatcher: matcher,
		})

		assertNoActionKind(t, res.Actions, planner.DeleteLocal, planner.DeleteRemote)
		if len(findActions(res.Actions, planner.SkipUnsyncProtected, "work")) != 1 {
			t.Fatalf("expected SkipUnsyncProtected(work), got %+v", res.Actions)
		}
	})

	t.Run("excluded folder with un-uploaded local edit -> SkipUnsyncProtected, zero DeleteLocal", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("work", "d1", "rd1", t0),
				makeBaseFile("work/a.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("work", "d1", t0),
				makeLocalFile("work/a.txt", "f1", 99, t1, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("work", "rd1", t0, "ed1"),
				makeRemoteFile("work/a.txt", "r1", 10, t0, "h1", "e1"),
			},
			SelectiveRules: []state.SelectiveRule{
				{RelPath: "work", NormKey: "work", Rule: state.SelectiveExclude},
			},
			IgnoreMatcher: matcher,
		})

		assertNoActionKind(t, res.Actions, planner.DeleteLocal, planner.DeleteRemote)
		if len(findActions(res.Actions, planner.SkipUnsyncProtected, "work")) != 1 {
			t.Fatalf("expected SkipUnsyncProtected(work), got %+v", res.Actions)
		}
	})

	t.Run("nested exclude + include preserves included subtree and parent dir", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("work", "d1", "rd1", t0),
				makeBaseDir("work/keep", "d2", "rd2", t0),
				makeBaseFile("work/keep/k.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseDir("work/drop", "d3", "rd3", t0),
				makeBaseFile("work/drop/d.txt", "f2", "r2", 10, t0, "h2", "e2"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("work", "d1", t0),
				makeLocalDir("work/keep", "d2", t0),
				makeLocalFile("work/keep/k.txt", "f1", 15, t1, ""),
				makeLocalDir("work/drop", "d3", t0),
				makeLocalFile("work/drop/d.txt", "f2", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("work", "rd1", t0, "ed1"),
				makeRemoteDir("work/keep", "rd2", t0, "ed2"),
				makeRemoteFile("work/keep/k.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteDir("work/drop", "rd3", t0, "ed3"),
				makeRemoteFile("work/drop/d.txt", "r2", 10, t0, "h2", "e2"),
			},
			SelectiveRules: []state.SelectiveRule{
				{RelPath: "work", NormKey: "work", Rule: state.SelectiveExclude},
				{RelPath: "work/keep", NormKey: "work/keep", Rule: state.SelectiveInclude},
			},
		})

		assertNoActionKind(t, res.Actions, planner.DeleteRemote, planner.SkipUnsyncProtected)
		if len(findActions(res.Actions, planner.Upload, "work/keep/k.txt")) != 1 {
			t.Fatalf("expected Upload(work/keep/k.txt), got %+v", res.Actions)
		}
		if len(findActions(res.Actions, planner.DeleteLocal, "work")) != 0 {
			t.Fatalf("parent dir work must not be deleted while work/keep is included, got %+v", res.Actions)
		}
		dels := findActions(res.Actions, planner.DeleteLocal, "")
		if len(dels) != 2 || dels[0].RelPath != "work/drop/d.txt" || dels[1].RelPath != "work/drop" {
			t.Fatalf("expected bottom-up DeleteLocal for work/drop only, got %+v", res.Actions)
		}
	})
}

func TestPlan_ActionOrdering(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	res := planner.Plan(planner.PlanInput{
		Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
		EffectiveConflictPolicy: state.PolicyAutoRename,
		Hostname:                "devbox",
		Now:                     t1,
		Base: []state.Entry{
			// Local moved old.txt -> new.txt and created brand-new old.txt.
			makeBaseFile("old.txt", "f-move", "r-move", 10, t0, "hm", "em"),
			// Chained remote move: b.txt -> c.txt and a.txt -> b.txt.
			makeBaseFile("b.txt", "fb", "rb", 10, t0, "hb", "eb"),
			makeBaseFile("a.txt", "fa", "ra", 10, t0, "ha", "ea"),
			// Deep deleted subtree on remote -> DeleteLocal bottom-up.
			makeBaseDir("gone", "dg1", "rg1", t0),
			makeBaseDir("gone/sub", "dg2", "rg2", t0),
			makeBaseFile("gone/sub/leaf.txt", "fg", "rg", 5, t0, "hg", "eg"),
			// Conflict requiring AutoRenameLocalConflict before Download.
			makeBaseFile("conf.txt", "fc", "rc", 10, t0, "hc0", "ec0"),
		},
		Local: []watcher.LocalEntry{
			makeLocalDir("up", "du1", t1),
			makeLocalDir("up/sub", "du2", t1),
			makeLocalFile("up/sub/file.txt", "fu", 8, t1, ""),
			makeLocalFile("new.txt", "f-move", 10, t0, ""),
			makeLocalFile("old.txt", "f-new-old", 7, t1, ""),
			makeLocalFile("b.txt", "fb", 10, t0, ""),
			makeLocalFile("a.txt", "fa", 10, t0, ""),
			makeLocalDir("gone", "dg1", t0),
			makeLocalDir("gone/sub", "dg2", t0),
			makeLocalFile("gone/sub/leaf.txt", "fg", 5, t0, ""),
			makeLocalFile("conf.txt", "fc", 15, t1, "hcl"),
		},
		Remote: []backend.RemoteEntry{
			makeRemoteDir("dl", "rdl1", t1, "edl1"),
			makeRemoteDir("dl/sub", "rdl2", t1, "edl2"),
			makeRemoteFile("dl/sub/file.txt", "rdl3", 9, t1, "hdl", "edl3"),
			makeRemoteFile("old.txt", "r-move", 10, t0, "hm", "em"),
			makeRemoteFile("c.txt", "rb", 10, t0, "hb", "eb2"),
			makeRemoteFile("b.txt", "ra", 10, t0, "ha", "ea2"),
			makeRemoteFile("conf.txt", "rc", 20, t1.Add(time.Second), "hcr", "ecr"),
		},
	})

	assertBefore := func(k1 planner.ActionKind, p1 string, k2 planner.ActionKind, p2 string) {
		t.Helper()
		i1 := indexOfAction(res.Actions, k1, p1)
		i2 := indexOfAction(res.Actions, k2, p2)
		if i1 < 0 || i2 < 0 {
			t.Fatalf("missing expected action (%s %q=%d, %s %q=%d) in %+v", k1, p1, i1, k2, p2, i2, res.Actions)
		}
		if i1 >= i2 {
			t.Fatalf("expected %s(%q) [%d] before %s(%q) [%d] in %+v", k1, p1, i1, k2, p2, i2, res.Actions)
		}
	}

	// Mkdir* precedes child transfers (top-down).
	assertBefore(planner.MkdirRemote, "up", planner.MkdirRemote, "up/sub")
	assertBefore(planner.MkdirRemote, "up/sub", planner.Upload, "up/sub/file.txt")
	assertBefore(planner.MkdirLocal, "dl", planner.MkdirLocal, "dl/sub")
	assertBefore(planner.MkdirLocal, "dl/sub", planner.Download, "dl/sub/file.txt")

	// Moves precede conflicting creates & chained moves respect destination order.
	assertBefore(planner.MoveRemote, "old.txt", planner.Upload, "old.txt")
	assertBefore(planner.MoveLocal, "b.txt", planner.MoveLocal, "a.txt")

	// AutoRename precedes Download on same path.
	assertBefore(planner.AutoRenameLocalConflict, "conf.txt", planner.Download, "conf.txt")

	// Delete* runs after transfers and in bottom-up depth order.
	assertBefore(planner.Upload, "up/sub/file.txt", planner.DeleteLocal, "gone/sub/leaf.txt")
	assertBefore(planner.Download, "dl/sub/file.txt", planner.DeleteLocal, "gone/sub/leaf.txt")
	assertBefore(planner.DeleteLocal, "gone/sub/leaf.txt", planner.DeleteLocal, "gone/sub")
	assertBefore(planner.DeleteLocal, "gone/sub", planner.DeleteLocal, "gone")
}

func TestPlan_ActionOrderingTopLevelTransfersAndTypeReplace(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	res := planner.Plan(planner.PlanInput{
		Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
		Now:     t1,
		Base: []state.Entry{
			makeBaseFile("gone_local.txt", "f1", "r1", 10, t0, "h1", "e1"),
			makeBaseFile("gone_remote.txt", "f2", "r2", 10, t0, "h2", "e2"),
			makeBaseFile("slot", "f3", "r3", 5, t0, "h3", "e3"),
		},
		Local: []watcher.LocalEntry{
			makeLocalFile("gone_local.txt", "f1", 10, t0, ""),
			makeLocalFile("new_up.txt", "f4", 6, t1, ""),
			makeLocalDir("slot", "d-slot", t1),
		},
		Remote: []backend.RemoteEntry{
			makeRemoteFile("gone_remote.txt", "r2", 10, t0, "h2", "e2"),
			makeRemoteFile("new_dl.txt", "r4", 7, t1, "h4", "e4"),
			makeRemoteFile("slot", "r3", 5, t0, "h3", "e3"),
		},
	})

	if indexOfAction(res.Actions, planner.Download, "new_dl.txt") >= indexOfAction(res.Actions, planner.DeleteLocal, "gone_local.txt") {
		t.Fatalf("expected Download(new_dl.txt) before DeleteLocal(gone_local.txt), got %+v", res.Actions)
	}
	if indexOfAction(res.Actions, planner.Upload, "new_up.txt") >= indexOfAction(res.Actions, planner.DeleteRemote, "gone_remote.txt") {
		t.Fatalf("expected Upload(new_up.txt) before DeleteRemote(gone_remote.txt), got %+v", res.Actions)
	}
	if indexOfAction(res.Actions, planner.DeleteRemote, "slot") >= indexOfAction(res.Actions, planner.MkdirRemote, "slot") {
		t.Fatalf("expected DeleteRemote(slot) before MkdirRemote(slot) for type replacement, got %+v", res.Actions)
	}
}

func TestPlan_PendingConflictsPreventDuplicates(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	res := planner.Plan(planner.PlanInput{
		Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
		EffectiveConflictPolicy: state.PolicyQueue,
		CaseInsensitiveFS:       true,
		Now:                     t1,
		Base: []state.Entry{
			makeBaseFile("queued.txt", "f1", "r1", 10, t0, "h0", "e0"),
			makeBaseFile("other.txt", "f2", "r2", 10, t0, "h2", "e2"),
		},
		Local: []watcher.LocalEntry{
			makeLocalFile("queued.txt", "f1", 15, t1, "hl"),
			makeLocalFile("other.txt", "f2", 22, t1, "hl2"),
		},
		Remote: []backend.RemoteEntry{
			makeRemoteFile("queued.txt", "r1", 18, t1, "hr", "er"),
			makeRemoteFile("other.txt", "r2", 10, t0, "h2", "e2"),
			makeRemoteFile("Report.txt", "r3", 8, t0, "h3", "e3"),
			makeRemoteFile("report.txt", "r4", 9, t0, "h4", "e4"),
		},
		PendingConflicts: []state.Conflict{
			{
				ID:        "c1",
				MappingID: "map-1",
				RelPath:   "queued.txt",
				NormKey:   "queued.txt",
				Kind:      planner.ConflictLocalEditRemoteEdit,
				Status:    state.ConflictPending,
			},
			{
				ID:        "c2",
				MappingID: "map-1",
				RelPath:   "report.txt",
				NormKey:   "report.txt",
				Kind:      planner.ConflictPathCaseCollision,
				Status:    state.ConflictPending,
			},
		},
	})

	assertNoActionKind(t, res.Actions, planner.RecordConflict)
	for _, a := range res.Actions {
		if a.RelPath == "queued.txt" || a.RelPath == "report.txt" {
			t.Fatalf("pending conflict path %q must not emit actions, got %+v", a.RelPath, a)
		}
	}
	if len(findActions(res.Actions, planner.Upload, "other.txt")) != 1 {
		t.Fatalf("expected unrelated other.txt to Upload, got %+v", res.Actions)
	}
	if len(findActions(res.Actions, planner.Download, "Report.txt")) != 1 {
		t.Fatalf("canonical Report.txt should still Download while lowercase report.txt is pending collision, got %+v", res.Actions)
	}
}

func TestPlan_EdgeCasesAndDeterminism(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	t.Run("dir move + child edit + new remote child inside moved dir + deleted remote child", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("docs", "d1", "rd1", t0),
				makeBaseFile("docs/a.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseFile("docs/gone_remote.txt", "f2", "r3", 10, t0, "h3", "e3"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("archive", "d1", t0),
				makeLocalFile("archive/a.txt", "f1", 20, t1, ""),
				makeLocalFile("archive/gone_remote.txt", "f2", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("docs", "rd1", t0, "ed1"),
				makeRemoteFile("docs/a.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("docs/new_remote.txt", "r2", 8, t1, "h2", "e2"),
			},
		})

		iMove := indexOfAction(res.Actions, planner.MoveRemote, "docs")
		iUp := indexOfAction(res.Actions, planner.Upload, "archive/a.txt")
		iDown := indexOfAction(res.Actions, planner.Download, "archive/new_remote.txt")
		iDel := indexOfAction(res.Actions, planner.DeleteLocal, "archive/gone_remote.txt")
		if iMove < 0 || iUp < 0 || iDown < 0 || iDel < 0 || iMove >= iUp || iMove >= iDown || iMove >= iDel {
			t.Fatalf("expected MoveRemote(docs->archive) before archive/{a,new_remote,gone_remote}.txt, got %+v", res.Actions)
		}
	})

	t.Run("case-only dir rename on case-insensitive FS", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:           state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			CaseInsensitiveFS: true,
			Now:               t1,
			Base: []state.Entry{
				makeBaseDir("docs", "d1", "rd1", t0),
				makeBaseFile("docs/a.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("Docs", "d1", t0),
				makeLocalFile("Docs/a.txt", "f1", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("docs", "rd1", t0, "ed1"),
				makeRemoteFile("docs/a.txt", "r1", 10, t0, "h1", "e1"),
			},
		})

		moves := findActions(res.Actions, planner.MoveRemote, "docs")
		if len(moves) != 1 || moves[0].TargetRelPath != "Docs" {
			t.Fatalf("expected MoveRemote(docs -> Docs), got %+v", res.Actions)
		}
	})

	t.Run("move overwriting existing file orders DeleteRemote before MoveRemote", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseFile("b.txt", "f2", "r2", 12, t0, "h2", "e2"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("b.txt", "f1", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("a.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("b.txt", "r2", 12, t0, "h2", "e2"),
			},
		})

		iDel := indexOfAction(res.Actions, planner.DeleteRemote, "b.txt")
		iMove := indexOfAction(res.Actions, planner.MoveRemote, "a.txt")
		if iDel < 0 || iMove < 0 || iDel >= iMove {
			t.Fatalf("expected DeleteRemote(b.txt) before MoveRemote(a.txt->b.txt), got %+v", res.Actions)
		}
	})

	t.Run("swap cycle a.txt <-> b.txt resolves via Upload without colliding moves", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseFile("b.txt", "f2", "r2", 12, t0, "h2", "e2"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("a.txt", "f2", 12, t0, ""),
				makeLocalFile("b.txt", "f1", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("a.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("b.txt", "r2", 12, t0, "h2", "e2"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.MoveRemote, planner.DeleteRemote)
		if len(findActions(res.Actions, planner.Upload, "a.txt")) != 1 || len(findActions(res.Actions, planner.Upload, "b.txt")) != 1 {
			t.Fatalf("expected Uploads for swapped files a.txt and b.txt, got %+v", res.Actions)
		}
	})

	t.Run("remote dir delete does not delete local dir holding local_edit_remote_delete conflict", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("proj", "d1", "rd1", t0),
				makeBaseFile("proj/notes.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("proj", "d1", t0),
				makeLocalFile("proj/notes.txt", "f1", 25, t1, ""),
			},
		})

		assertNoActionKind(t, res.Actions, planner.DeleteLocal)
		if len(findActions(res.Actions, planner.RecordConflict, "proj/notes.txt")) != 1 {
			t.Fatalf("expected RecordConflict(proj/notes.txt), got %+v", res.Actions)
		}
	})

	t.Run("backup mode on case-insensitive FS pairs exact casing Report.txt without shadowing", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:           state.Mapping{ID: "map-1", Mode: state.ModeBackup},
			CaseInsensitiveFS: true,
			Now:               t1,
			Base: []state.Entry{
				makeBaseFile("Report.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("Report.txt", "f1", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("Report.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("report.txt", "r2", 99, t1, "h2", "e2"),
			},
		})

		if len(res.Actions) != 0 {
			t.Fatalf("expected 0 actions when Report.txt is synced and report.txt is extra remote-only in backup mode, got %+v", res.Actions)
		}
	})

	t.Run("deterministic output independent of input slice ordering", func(t *testing.T) {
		in1 := planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseDir("d", "d1", "rd1", t0),
				makeBaseFile("d/b.txt", "f2", "r2", 10, t0, "h2", "e2"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("a.txt", "f1", 15, t1, ""),
				makeLocalDir("d", "d1", t0),
				makeLocalFile("new.txt", "f3", 5, t1, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("a.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteDir("d", "rd1", t0, "ed1"),
				makeRemoteFile("d/b.txt", "r2", 10, t0, "h2", "e2"),
			},
		}
		in2 := in1
		in2.Base = []state.Entry{in1.Base[2], in1.Base[0], in1.Base[1]}
		in2.Local = []watcher.LocalEntry{in1.Local[2], in1.Local[1], in1.Local[0]}
		in2.Remote = []backend.RemoteEntry{in1.Remote[2], in1.Remote[0], in1.Remote[1]}

		r1 := planner.Plan(in1)
		r2 := planner.Plan(in2)
		if len(r1.Actions) != len(r2.Actions) {
			t.Fatalf("non-deterministic action count: %d vs %d", len(r1.Actions), len(r2.Actions))
		}
		for i := range r1.Actions {
			if r1.Actions[i].Kind != r2.Actions[i].Kind || r1.Actions[i].RelPath != r2.Actions[i].RelPath || r1.Actions[i].TargetRelPath != r2.Actions[i].TargetRelPath {
				t.Fatalf("non-deterministic action[%d]: %+v vs %+v", i, r1.Actions[i], r2.Actions[i])
			}
		}
	})
}

func TestPlan_FixRound1Regressions(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	t.Run("Finding 1a: local swap cycle a.txt <-> b.txt with local edit emits single Upload per path", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseFile("b.txt", "f2", "r2", 12, t0, "h2", "e2"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("a.txt", "f2", 12, t0, ""),
				makeLocalFile("b.txt", "f1", 25, t1, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("a.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("b.txt", "r2", 12, t0, "h2", "e2"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.MoveRemote, planner.DeleteRemote, planner.Download)
		if upsA := findActions(res.Actions, planner.Upload, "a.txt"); len(upsA) != 1 {
			t.Fatalf("expected exactly 1 Upload(a.txt), got %+v", res.Actions)
		}
		if upsB := findActions(res.Actions, planner.Upload, "b.txt"); len(upsB) != 1 {
			t.Fatalf("expected exactly 1 Upload(b.txt), got %+v", res.Actions)
		}
		if len(res.Actions) != 2 {
			t.Fatalf("expected exactly 2 actions, got %+v", res.Actions)
		}
	})

	t.Run("Finding 1b: remote swap cycle a.txt <-> b.txt with local edit preserves edit via staging rename", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseFile("b.txt", "f2", "r2", 12, t0, "h2", "e2"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("a.txt", "f1", 30, t1, ""),
				makeLocalFile("b.txt", "f2", 12, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("a.txt", "r2", 12, t0, "h2", "e2-moved"),
				makeRemoteFile("b.txt", "r1", 10, t0, "h1", "e1-moved"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.Download, planner.DeleteLocal, planner.RecordConflict)
		moves := findActions(res.Actions, planner.MoveLocal, "")
		if len(moves) != 3 {
			t.Fatalf("expected 3 staging MoveLocal actions, got %+v", res.Actions)
		}
		tmp := moves[0].TargetRelPath
		if moves[0].RelPath != "a.txt" || !strings.HasPrefix(tmp, ".insync-alt.tmp.swap-") {
			t.Fatalf("expected first move a.txt -> staging tmp, got %+v", moves)
		}
		if moves[1].RelPath != "b.txt" || moves[1].TargetRelPath != "a.txt" {
			t.Fatalf("expected second move b.txt -> a.txt, got %+v", moves)
		}
		if moves[2].RelPath != tmp || moves[2].TargetRelPath != "b.txt" {
			t.Fatalf("expected third move %s -> b.txt, got %+v", tmp, moves)
		}
		upsB := findActions(res.Actions, planner.Upload, "b.txt")
		if len(upsB) != 1 || indexOfAction(res.Actions, planner.MoveLocal, tmp) >= indexOfAction(res.Actions, planner.Upload, "b.txt") {
			t.Fatalf("expected single Upload(b.txt) after staging moves, got %+v", res.Actions)
		}
	})

	t.Run("Finding 1c: directory swap dirA <-> dirB resolves via two-step staging rename without dropping moves", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("dirA", "da", "rda", t0),
				makeBaseFile("dirA/f.txt", "fa", "rfa", 10, t0, "ha", "ea"),
				makeBaseDir("dirB", "db", "rdb", t0),
				makeBaseFile("dirB/g.txt", "fb", "rfb", 12, t0, "hb", "eb"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dirA", "db", t0),
				makeLocalFile("dirA/g.txt", "fb", 12, t0, ""),
				makeLocalDir("dirB", "da", t0),
				makeLocalFile("dirB/f.txt", "fa", 20, t1, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dirA", "rda", t0, "eda"),
				makeRemoteFile("dirA/f.txt", "rfa", 10, t0, "ha", "ea"),
				makeRemoteDir("dirB", "rdb", t0, "edb"),
				makeRemoteFile("dirB/g.txt", "rfb", 12, t0, "hb", "eb"),
			},
		})

		moves := findActions(res.Actions, planner.MoveRemote, "")
		if len(moves) != 3 {
			t.Fatalf("expected 3 staging MoveRemote actions for dir swap, got %+v", res.Actions)
		}
		tmp := moves[0].TargetRelPath
		if moves[0].RelPath != "dirA" || !strings.HasPrefix(tmp, ".insync-alt.tmp.swap-") ||
			moves[1].RelPath != "dirB" || moves[1].TargetRelPath != "dirA" ||
			moves[2].RelPath != tmp || moves[2].TargetRelPath != "dirB" {
			t.Fatalf("unexpected staging dir swap sequence: %+v", moves)
		}
		if len(findActions(res.Actions, planner.Upload, "dirB/f.txt")) != 1 ||
			indexOfAction(res.Actions, planner.MoveRemote, tmp) >= indexOfAction(res.Actions, planner.Upload, "dirB/f.txt") {
			t.Fatalf("expected Upload(dirB/f.txt) after dir swap completes, got %+v", res.Actions)
		}
	})

	t.Run("Finding 2: nested dir move a -> x and a/b -> x/y orders parent before child with post-move path", func(t *testing.T) {
		resLocal := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("a", "d1", "rd1", t0),
				makeBaseDir("a/b", "d2", "rd2", t0),
				makeBaseFile("a/b/f.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("x", "d1", t0),
				makeLocalDir("x/y", "d2", t0),
				makeLocalFile("x/y/f.txt", "f1", 20, t1, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("a", "rd1", t0, "ed1"),
				makeRemoteDir("a/b", "rd2", t0, "ed2"),
				makeRemoteFile("a/b/f.txt", "r1", 10, t0, "h1", "e1"),
			},
		})

		assertNoActionKind(t, resLocal.Actions, planner.DeleteRemote, planner.DeleteLocal, planner.RecordConflict)
		if len(findActions(resLocal.Actions, planner.MoveRemote, "a/b")) != 0 {
			t.Fatalf("child move must not use pre-move source a/b, got %+v", resLocal.Actions)
		}
		iParent := indexOfAction(resLocal.Actions, planner.MoveRemote, "a")
		iChild := indexOfAction(resLocal.Actions, planner.MoveRemote, "x/b")
		iUp := indexOfAction(resLocal.Actions, planner.Upload, "x/y/f.txt")
		if iParent < 0 || iChild < 0 || iUp < 0 ||
			resLocal.Actions[iParent].TargetRelPath != "x" ||
			resLocal.Actions[iChild].TargetRelPath != "x/y" ||
			iParent >= iChild || iChild >= iUp {
			t.Fatalf("expected MoveRemote(a->x) < MoveRemote(x/b->x/y) < Upload(x/y/f.txt), got %+v", resLocal.Actions)
		}

		resRemote := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("a", "d1", "rd1", t0),
				makeBaseDir("a/b", "d2", "rd2", t0),
				makeBaseFile("a/b/f.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("a", "d1", t0),
				makeLocalDir("a/b", "d2", t0),
				makeLocalFile("a/b/f.txt", "f1", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("x", "rd1", t0, "ed1-m"),
				makeRemoteDir("x/y", "rd2", t0, "ed2-m"),
				makeRemoteFile("x/y/f.txt", "r1", 10, t0, "h1", "e1-m"),
			},
		})
		iRParent := indexOfAction(resRemote.Actions, planner.MoveLocal, "a")
		iRChild := indexOfAction(resRemote.Actions, planner.MoveLocal, "x/b")
		if iRParent < 0 || iRChild < 0 ||
			resRemote.Actions[iRParent].TargetRelPath != "x" ||
			resRemote.Actions[iRChild].TargetRelPath != "x/y" ||
			iRParent >= iRChild {
			t.Fatalf("expected MoveLocal(a->x) < MoveLocal(x/b->x/y), got %+v", resRemote.Actions)
		}
	})

	t.Run("Finding 3: local dir move + atomic-save child edit emits MoveRemote + Upload without false conflict", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("docs", "d1", "rd1", t0),
				makeBaseFile("docs/a.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("archive", "d1", t0),
				makeLocalFile("archive/a.txt", "f1-atomic-new", 14, t1, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("docs", "rd1", t0, "ed1"),
				makeRemoteFile("docs/a.txt", "r1", 10, t0, "h1", "e1"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.RecordConflict, planner.AutoRenameLocalConflict, planner.Download, planner.DeleteRemote)
		iMove := indexOfAction(res.Actions, planner.MoveRemote, "docs")
		iUp := indexOfAction(res.Actions, planner.Upload, "archive/a.txt")
		if iMove < 0 || iUp < 0 || iMove >= iUp || len(res.Actions) != 2 {
			t.Fatalf("expected MoveRemote(docs->archive) < Upload(archive/a.txt), got %+v", res.Actions)
		}
	})

	t.Run("Finding 4: remote dir delete + new local child emits MkdirRemote before Upload", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("dir", "d1", "rd1", t0),
				makeBaseFile("dir/old.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dir", "d1", t0),
				makeLocalFile("dir/new.txt", "f2", 8, t1, ""),
			},
		})

		assertNoActionKind(t, res.Actions, planner.DeleteLocal)
		iMkdir := indexOfAction(res.Actions, planner.MkdirRemote, "dir")
		iUp := indexOfAction(res.Actions, planner.Upload, "dir/new.txt")
		if iMkdir < 0 || iUp < 0 || iMkdir >= iUp {
			t.Fatalf("expected MkdirRemote(dir) before Upload(dir/new.txt), got %+v", res.Actions)
		}
	})

	t.Run("Finding 5: remote dir delete or divergent move under auto_rename suppresses child AutoRenameLocalConflict", func(t *testing.T) {
		resDeleted := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyAutoRename,
			Hostname:                "devbox",
			Now:                     t0,
			Base: []state.Entry{
				makeBaseDir("docs", "d1", "rd1", t0),
				makeBaseFile("docs/a.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("archive", "d1", t0),
				makeLocalFile("archive/a.txt", "f1", 10, t0, ""),
				makeLocalFile("archive/brand_new.txt", "f2", 5, t1, ""),
			},
		})

		renames := findActions(resDeleted.Actions, planner.AutoRenameLocalConflict, "")
		if len(renames) != 1 || renames[0].RelPath != "archive" || !renames[0].IsDir {
			t.Fatalf("expected single directory AutoRenameLocalConflict(archive), got %+v", resDeleted.Actions)
		}
		if len(findActions(resDeleted.Actions, planner.Upload, "archive/brand_new.txt")) != 0 {
			t.Fatalf("must not Upload inside auto-renamed archive dir in same pass, got %+v", resDeleted.Actions)
		}

		resDivergent := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyAutoRename,
			Hostname:                "devbox",
			Now:                     t0,
			Base: []state.Entry{
				makeBaseDir("docs", "d1", "rd1", t0),
				makeBaseFile("docs/a.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("archive", "d1", t0),
				makeLocalFile("archive/a.txt", "f1", 10, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("other", "rd1", t0, "ed1-m"),
				makeRemoteFile("other/a.txt", "r1", 10, t0, "h1", "e1-m"),
			},
		})

		divRenames := findActions(resDivergent.Actions, planner.AutoRenameLocalConflict, "")
		if len(divRenames) != 1 || divRenames[0].RelPath != "archive" || !divRenames[0].IsDir {
			t.Fatalf("expected single directory AutoRenameLocalConflict(archive) on divergent dir move, got %+v", resDivergent.Actions)
		}
		iMk := indexOfAction(resDivergent.Actions, planner.MkdirLocal, "other")
		iDl := indexOfAction(resDivergent.Actions, planner.Download, "other/a.txt")
		if iMk < 0 || iDl < 0 || iMk >= iDl {
			t.Fatalf("expected MkdirLocal(other) before Download(other/a.txt), got %+v", resDivergent.Actions)
		}
	})
}

func TestPlan_FixRound2Regressions(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	t.Run("blocked local dir move chain dirA -> dirB -> dirC (dirC occupied on remote) emits zero MoveRemote", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("dirA", "da", "rda", t0),
				makeBaseDir("dirB", "db", "rdb", t0),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dirB", "da", t0),
				makeLocalDir("dirC", "db", t0),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dirA", "rda", t0, "eda"),
				makeRemoteDir("dirB", "rdb", t0, "edb"),
				makeRemoteDir("dirC", "rdc-unrelated", t1, "edc"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.MoveRemote)
	})

	t.Run("blocked remote dir move chain dirA -> dirB -> dirC (dirC occupied on local) emits zero MoveLocal", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("dirA", "da", "rda", t0),
				makeBaseDir("dirB", "db", "rdb", t0),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dirA", "da", t0),
				makeLocalDir("dirB", "db", t0),
				makeLocalDir("dirC", "dc-unrelated", t1),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dirB", "rda", t0, "eda-m"),
				makeRemoteDir("dirC", "rdb", t0, "edb-m"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.MoveLocal)
	})

	t.Run("blocked file move chain a.txt -> b.txt -> c.txt (c.txt occupied on remote) emits zero MoveRemote", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "fa", "ra", 10, t0, "ha", "ea"),
				makeBaseFile("b.txt", "fb", "rb", 12, t0, "hb", "eb"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("b.txt", "fa", 10, t0, ""),
				makeLocalFile("c.txt", "fb", 12, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("a.txt", "ra", 10, t0, "ha", "ea"),
				makeRemoteFile("b.txt", "rb", 12, t0, "hb", "eb"),
				makeRemoteFile("c.txt", "rc-unrelated", 15, t1, "hc", "ec"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.MoveRemote)
	})

	t.Run("unblocked local dir move chain dirA -> dirB -> freeDirC emits dirB -> freeDirC before dirA -> dirB", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("dirA", "da", "rda", t0),
				makeBaseFile("dirA/a.txt", "fa", "rfa", 10, t0, "ha", "ea"),
				makeBaseDir("dirB", "db", "rdb", t0),
				makeBaseFile("dirB/b.txt", "fb", "rfb", 12, t0, "hb", "eb"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dirB", "da", t0),
				makeLocalFile("dirB/a.txt", "fa", 10, t0, ""),
				makeLocalDir("freeDirC", "db", t0),
				makeLocalFile("freeDirC/b.txt", "fb", 12, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dirA", "rda", t0, "eda"),
				makeRemoteFile("dirA/a.txt", "rfa", 10, t0, "ha", "ea"),
				makeRemoteDir("dirB", "rdb", t0, "edb"),
				makeRemoteFile("dirB/b.txt", "rfb", 12, t0, "hb", "eb"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.DeleteRemote, planner.DeleteLocal, planner.RecordConflict, planner.Upload, planner.Download)
		iB := indexOfAction(res.Actions, planner.MoveRemote, "dirB")
		iA := indexOfAction(res.Actions, planner.MoveRemote, "dirA")
		if iB < 0 || iA < 0 ||
			res.Actions[iB].TargetRelPath != "freeDirC" ||
			res.Actions[iA].TargetRelPath != "dirB" ||
			iB >= iA ||
			len(res.Actions) != 2 {
			t.Fatalf("expected MoveRemote(dirB->freeDirC) before MoveRemote(dirA->dirB), got %+v", res.Actions)
		}
	})

	t.Run("unblocked remote dir move chain dirA -> dirB -> freeDirC emits dirB -> freeDirC before dirA -> dirB", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			Now:     t1,
			Base: []state.Entry{
				makeBaseDir("dirA", "da", "rda", t0),
				makeBaseDir("dirB", "db", "rdb", t0),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dirA", "da", t0),
				makeLocalDir("dirB", "db", t0),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dirB", "rda", t0, "eda-m"),
				makeRemoteDir("freeDirC", "rdb", t0, "edb-m"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.DeleteRemote, planner.DeleteLocal, planner.RecordConflict)
		iB := indexOfAction(res.Actions, planner.MoveLocal, "dirB")
		iA := indexOfAction(res.Actions, planner.MoveLocal, "dirA")
		if iB < 0 || iA < 0 ||
			res.Actions[iB].TargetRelPath != "freeDirC" ||
			res.Actions[iA].TargetRelPath != "dirB" ||
			iB >= iA ||
			len(res.Actions) != 2 {
			t.Fatalf("expected MoveLocal(dirB->freeDirC) before MoveLocal(dirA->dirB), got %+v", res.Actions)
		}
	})
}

func TestPlan_FixRound3Regressions(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	t.Run("descending blocked local dir move chain dirZ -> dirB -> dirC emits zero MoveRemote", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("dirB", "db", "rdb", t0),
				makeBaseDir("dirZ", "dz", "rdz", t0),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dirB", "dz", t0),
				makeLocalDir("dirC", "db", t0),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dirB", "rdb", t0, "edb"),
				makeRemoteDir("dirC", "rdc-unrelated", t1, "edc"),
				makeRemoteDir("dirZ", "rdz", t0, "edz"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.MoveRemote)
	})

	t.Run("descending blocked remote dir move chain dirZ -> dirB -> dirC emits zero MoveLocal", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("dirB", "db", "rdb", t0),
				makeBaseDir("dirZ", "dz", "rdz", t0),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dirB", "db", t0),
				makeLocalDir("dirC", "dc-unrelated", t1),
				makeLocalDir("dirZ", "dz", t0),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dirB", "rdz", t0, "edz-m"),
				makeRemoteDir("dirC", "rdb", t0, "edb-m"),
			},
		})

		assertNoActionKind(t, res.Actions, planner.MoveLocal)
	})

	t.Run("multi-hop dirM -> dirZ -> dirB -> dirC with occupied dirC or pending dirB emits zero MoveRemote", func(t *testing.T) {
		resOccupied := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("dirB", "db", "rdb", t0),
				makeBaseDir("dirM", "dm", "rdm", t0),
				makeBaseDir("dirZ", "dz", "rdz", t0),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dirB", "dz", t0),
				makeLocalDir("dirC", "db", t0),
				makeLocalDir("dirZ", "dm", t0),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dirB", "rdb", t0, "edb"),
				makeRemoteDir("dirC", "rdc-unrelated", t1, "edc"),
				makeRemoteDir("dirM", "rdm", t0, "edm"),
				makeRemoteDir("dirZ", "rdz", t0, "edz"),
			},
		})
		assertNoActionKind(t, resOccupied.Actions, planner.MoveRemote)

		resPending := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("dirB", "db", "rdb", t0),
				makeBaseDir("dirM", "dm", "rdm", t0),
				makeBaseDir("dirZ", "dz", "rdz", t0),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dirB", "dz", t0),
				makeLocalDir("dirC", "db", t0),
				makeLocalDir("dirZ", "dm", t0),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dirB", "rdb", t0, "edb"),
				makeRemoteDir("dirM", "rdm", t0, "edm"),
				makeRemoteDir("dirZ", "rdz", t0, "edz"),
			},
			PendingConflicts: []state.Conflict{
				{
					ID:        "c-dirb",
					MappingID: "map-1",
					RelPath:   "dirB",
					NormKey:   "dirb",
					Kind:      planner.ConflictLocalEditRemoteEdit,
					Status:    state.ConflictPending,
				},
			},
		})
		assertNoActionKind(t, resPending.Actions, planner.MoveRemote)
	})

	t.Run("pending conflict on locally-deleted a.txt prevents moves from treating a.txt as freed by DeleteRemote", func(t *testing.T) {
		resDirect := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "fa", "ra", 10, t0, "ha", "ea"),
				makeBaseFile("b.txt", "fb", "rb", 12, t0, "hb", "eb"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("a.txt", "fb", 12, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("a.txt", "ra", 10, t0, "ha", "ea"),
				makeRemoteFile("b.txt", "rb", 12, t0, "hb", "eb"),
			},
			PendingConflicts: []state.Conflict{
				{
					ID:        "c-a",
					MappingID: "map-1",
					RelPath:   "a.txt",
					NormKey:   "a.txt",
					Kind:      planner.ConflictLocalDeleteRemoteEdit,
					Status:    state.ConflictPending,
				},
			},
		})
		assertNoActionKind(t, resDirect.Actions, planner.MoveRemote, planner.DeleteRemote)

		// Also verify Step 3b nested move out of a moved dir cannot move onto pending locally-deleted a.txt.
		resNested := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "fa", "ra", 10, t0, "ha", "ea"),
				makeBaseDir("docs", "dd", "rdd", t0),
				makeBaseFile("docs/b.txt", "fb", "rb", 12, t0, "hb", "eb"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("a.txt", "fb", 12, t0, ""),
				makeLocalDir("archive", "dd", t0),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("a.txt", "ra", 10, t0, "ha", "ea"),
				makeRemoteDir("docs", "rdd", t0, "edd"),
				makeRemoteFile("docs/b.txt", "rb", 12, t0, "hb", "eb"),
			},
			PendingConflicts: []state.Conflict{
				{
					ID:        "c-a",
					MappingID: "map-1",
					RelPath:   "a.txt",
					NormKey:   "a.txt",
					Kind:      planner.ConflictLocalDeleteRemoteEdit,
					Status:    state.ConflictPending,
				},
			},
		})
		for _, a := range resNested.Actions {
			if a.Kind == planner.MoveRemote && a.TargetRelPath == "a.txt" {
				t.Fatalf("must not emit MoveRemote targeting pending a.txt, got %+v", resNested.Actions)
			}
			if a.Kind == planner.DeleteRemote && a.RelPath == "a.txt" {
				t.Fatalf("must not emit DeleteRemote on pending a.txt, got %+v", resNested.Actions)
			}
		}
	})
}

func TestPlanner_FinalReviewEdgeCases(t *testing.T) {
	t0 := time.Date(2026, 12, 23, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)

	t.Run("case-variant swap cycle on CaseInsensitiveFS detects staging cycle", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "fa", "ra", 5, t0, "ha", "ea"),
				makeBaseFile("b.txt", "fb", "rb", 5, t0, "hb", "eb"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("A.txt", "fb", 5, t1, "hb-edited"),
				makeLocalFile("B.txt", "fa", 5, t1, "ha-edited"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("a.txt", "ra", 5, t1, "ha-remote", "ea-remote"),
				makeRemoteFile("b.txt", "rb", 5, t0, "hb", "eb"),
			},
		})

		var moves []planner.Action
		var sawStaging bool
		for _, a := range res.Actions {
			if a.Kind == planner.MoveRemote {
				moves = append(moves, a)
				if strings.HasPrefix(a.TargetRelPath, ".insync-alt.tmp.swap-") {
					sawStaging = true
				}
			}
		}
		if !sawStaging || len(moves) != 3 {
			t.Fatalf("expected 3 MoveRemote actions with staging temp for case-variant swap, got %+v (all=%+v)", moves, res.Actions)
		}
	})

	t.Run("single case-only rename on CaseInsensitiveFS stays non-cycle", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "fa", "ra", 5, t0, "ha", "ea"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("A.txt", "fa", 5, t0, "ha"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("a.txt", "ra", 5, t0, "ha", "ea"),
			},
		})

		var moves []planner.Action
		for _, a := range res.Actions {
			if a.Kind == planner.MoveRemote {
				moves = append(moves, a)
				if strings.HasPrefix(a.RelPath, ".insync-alt.tmp.swap-") || strings.HasPrefix(a.TargetRelPath, ".insync-alt.tmp.swap-") {
					t.Fatalf("single case-only rename must not use swap staging, got %+v", res.Actions)
				}
			}
		}
		if len(moves) != 1 || moves[0].RelPath != "a.txt" || moves[0].TargetRelPath != "A.txt" {
			t.Fatalf("expected single MoveRemote a.txt -> A.txt, got %+v (all=%+v)", moves, res.Actions)
		}
	})

	t.Run("sortActions orders outside -> dst/child after dir move src -> dst", func(t *testing.T) {
		resRem := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("src", "ds", "rds", t0),
				makeBaseFile("outside.txt", "fo", "ro", 5, t0, "ho", "eo"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dst", "ds", t0),
				makeLocalFile("dst/child.txt", "fo", 5, t0, "ho"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("src", "rds", t0, "eds"),
				makeRemoteFile("outside.txt", "ro", 5, t0, "ho", "eo"),
			},
		})
		dirIdx, childIdx := -1, -1
		for i, a := range resRem.Actions {
			if a.Kind == planner.MoveRemote && a.RelPath == "src" && a.TargetRelPath == "dst" {
				dirIdx = i
			}
			if a.Kind == planner.MoveRemote && a.RelPath == "outside.txt" && a.TargetRelPath == "dst/child.txt" {
				childIdx = i
			}
		}
		if dirIdx == -1 || childIdx == -1 || dirIdx >= childIdx {
			t.Fatalf("expected MoveRemote(src->dst) before MoveRemote(outside.txt->dst/child.txt), got dirIdx=%d childIdx=%d actions=%+v", dirIdx, childIdx, resRem.Actions)
		}

		resLoc := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("src", "ds", "rds", t0),
				makeBaseFile("outside.txt", "fo", "ro", 5, t0, "ho", "eo"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("src", "ds", t0),
				makeLocalFile("outside.txt", "fo", 5, t0, "ho"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dst", "rds", t0, "eds"),
				makeRemoteFile("dst/child.txt", "ro", 5, t0, "ho", "eo"),
			},
		})
		dirIdx, childIdx = -1, -1
		for i, a := range resLoc.Actions {
			if a.Kind == planner.MoveLocal && a.RelPath == "src" && a.TargetRelPath == "dst" {
				dirIdx = i
			}
			if a.Kind == planner.MoveLocal && a.RelPath == "outside.txt" && a.TargetRelPath == "dst/child.txt" {
				childIdx = i
			}
		}
		if dirIdx == -1 || childIdx == -1 || dirIdx >= childIdx {
			t.Fatalf("expected MoveLocal(src->dst) before MoveLocal(outside.txt->dst/child.txt), got dirIdx=%d childIdx=%d actions=%+v", dirIdx, childIdx, resLoc.Actions)
		}
	})

	t.Run("isRemoteDestFreed blocks 2-hop move onto child under pending ancestor dir", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeTwoWay},
			EffectiveConflictPolicy: state.PolicyQueue,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("dir", "dd", "rdd", t0),
				makeBaseFile("dir/a.txt", "fa", "ra", 10, t0, "ha", "ea"),
				makeBaseFile("b.txt", "fb", "rb", 11, t0, "hb", "eb"),
				makeBaseFile("c.txt", "fc", "rc", 12, t0, "hc", "ec"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("dir", "dd", t0),
				makeLocalFile("dir/a.txt", "fb", 11, t0, "hb"),
				makeLocalFile("b.txt", "fc", 12, t0, "hc"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("dir", "rdd", t0, "edd"),
				makeRemoteFile("dir/a.txt", "ra", 10, t0, "ha", "ea"),
				makeRemoteFile("b.txt", "rb", 11, t0, "hb", "eb"),
				makeRemoteFile("c.txt", "rc", 12, t0, "hc", "ec"),
			},
			PendingConflicts: []state.Conflict{
				{
					ID:        "c-dir",
					MappingID: "map-1",
					RelPath:   "dir",
					NormKey:   "dir",
					Kind:      planner.ConflictLocalEditRemoteEdit,
					Status:    state.ConflictPending,
				},
			},
		})
		assertNoActionKind(t, res.Actions, planner.MoveRemote, planner.DeleteRemote)
	})
}

func assertNeverMutatesRemote(t *testing.T, actions []planner.Action) {
	t.Helper()
	assertNoActionKind(
		t,
		actions,
		planner.Upload,
		planner.MkdirRemote,
		planner.MoveRemote,
		planner.DeleteRemote,
		planner.AutoRenameRemoteConflict,
	)
}

func TestPlanDownloadMode_AllTripleCases(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)
	t2 := t0.Add(20 * time.Second)

	t.Run("rows 1-8 with DownloadDeleteLocal=false", func(t *testing.T) {
		runPlan := func(policy string, base []state.Entry, local []watcher.LocalEntry, remote []backend.RemoteEntry) planner.PlanResult {
			return planner.Plan(planner.PlanInput{
				Mapping: state.Mapping{
					ID:                  "map-1",
					Mode:                state.ModeDownload,
					DownloadDeleteLocal: false,
					ConflictPolicy:      policy,
				},
				EffectiveConflictPolicy: policy,
				Hostname:                "devbox",
				Now:                     t2,
				Base:                    base,
				Local:                   local,
				Remote:                  remote,
			})
		}

		// Row 1: ~B, L, ~R -> 0 actions (local retained untouched).
		r1 := runPlan(state.PolicyQueue, nil, []watcher.LocalEntry{
			makeLocalDir("localdir", "ld1", t1),
			makeLocalFile("localdir/note.txt", "lf1", 12, t1, "lh1"),
		}, nil)
		assertNeverMutatesRemote(t, r1.Actions)
		if len(r1.Actions) != 0 {
			t.Fatalf("row 1 (~B,L,~R) expected 0 actions, got %+v", r1.Actions)
		}

		// Row 2: ~B, ~L, R -> Download / MkdirLocal.
		r2 := runPlan(state.PolicyQueue, nil, nil, []backend.RemoteEntry{
			makeRemoteDir("remdir", "rd1", t1, "ed1"),
			makeRemoteFile("remdir/file.txt", "rf1", 20, t1, "rh1", "e1"),
		})
		assertNeverMutatesRemote(t, r2.Actions)
		if len(r2.Actions) != 2 || len(findActions(r2.Actions, planner.MkdirLocal, "remdir")) != 1 || len(findActions(r2.Actions, planner.Download, "remdir/file.txt")) != 1 {
			t.Fatalf("row 2 (~B,~L,R) expected MkdirLocal + Download, got %+v", r2.Actions)
		}

		// Row 3: ~B, L, R -> MarkSynced on identical SHA/dirs, conflict otherwise.
		r3Same := runPlan(state.PolicyQueue, nil, []watcher.LocalEntry{
			makeLocalDir("shared", "d1", t1),
			makeLocalFile("shared/same.txt", "f1", 10, t1, "hsame"),
		}, []backend.RemoteEntry{
			makeRemoteDir("shared", "rd1", t1, "ed1"),
			makeRemoteFile("shared/same.txt", "r1", 10, t2, "hsame", "e1"),
		})
		assertNeverMutatesRemote(t, r3Same.Actions)
		assertNoActionKind(t, r3Same.Actions, planner.Download, planner.RecordConflict)
		if len(findActions(r3Same.Actions, planner.MarkSynced, "shared")) != 1 || len(findActions(r3Same.Actions, planner.MarkSynced, "shared/same.txt")) != 1 {
			t.Fatalf("row 3 same SHA/dir expected MarkSynced, got %+v", r3Same.Actions)
		}

		r3DiffQ := runPlan(state.PolicyQueue, nil,
			[]watcher.LocalEntry{makeLocalFile("diff.txt", "f1", 10, t1, "hl")},
			[]backend.RemoteEntry{makeRemoteFile("diff.txt", "r1", 12, t2, "hr", "e1")},
		)
		assertNeverMutatesRemote(t, r3DiffQ.Actions)
		if c := findActions(r3DiffQ.Actions, planner.RecordConflict, "diff.txt"); len(c) != 1 || c[0].ConflictKind != planner.ConflictLocalEditRemoteEdit {
			t.Fatalf("row 3 diff queue expected RecordConflict, got %+v", r3DiffQ.Actions)
		}

		r3DiffAuto := runPlan(state.PolicyAutoRename, nil,
			[]watcher.LocalEntry{makeLocalFile("diff.txt", "f1", 10, t1, "hl")},
			[]backend.RemoteEntry{makeRemoteFile("diff.txt", "r1", 12, t2, "hr", "e1")},
		)
		assertNeverMutatesRemote(t, r3DiffAuto.Actions)
		if len(findActions(r3DiffAuto.Actions, planner.AutoRenameLocalConflict, "diff.txt")) != 1 || len(findActions(r3DiffAuto.Actions, planner.Download, "diff.txt")) != 1 {
			t.Fatalf("row 3 diff auto_rename expected AutoRenameLocalConflict + Download, got %+v", r3DiffAuto.Actions)
		}

		// Row 4: B, L, R.
		// 4a: !lc && !rc -> 0 actions.
		r4Clean := runPlan(state.PolicyQueue,
			[]state.Entry{makeBaseFile("a.txt", "f1", "r1", 10, t0, "h0", "e0")},
			[]watcher.LocalEntry{makeLocalFile("a.txt", "f1", 10, t0, "h0")},
			[]backend.RemoteEntry{makeRemoteFile("a.txt", "r1", 10, t0, "h0", "e0")},
		)
		if len(r4Clean.Actions) != 0 {
			t.Fatalf("row 4 (!lc && !rc) expected 0 actions, got %+v", r4Clean.Actions)
		}

		// 4b: lc && !rc -> 0 actions (local edit preserved untouched, old Base retained).
		r4LocalEdit := runPlan(state.PolicyQueue,
			[]state.Entry{makeBaseFile("a.txt", "f1", "r1", 10, t0, "h0", "e0")},
			[]watcher.LocalEntry{makeLocalFile("a.txt", "f1", 18, t1, "hl")},
			[]backend.RemoteEntry{makeRemoteFile("a.txt", "r1", 10, t0, "h0", "e0")},
		)
		assertNeverMutatesRemote(t, r4LocalEdit.Actions)
		if len(r4LocalEdit.Actions) != 0 {
			t.Fatalf("row 4 (lc && !rc) expected 0 actions keeping old Base, got %+v", r4LocalEdit.Actions)
		}

		// 4c: !lc && rc -> Download.
		r4RemoteEdit := runPlan(state.PolicyQueue,
			[]state.Entry{makeBaseFile("a.txt", "f1", "r1", 10, t0, "h0", "e0")},
			[]watcher.LocalEntry{makeLocalFile("a.txt", "f1", 10, t0, "h0")},
			[]backend.RemoteEntry{makeRemoteFile("a.txt", "r1", 22, t1, "hr", "e1")},
		)
		assertNeverMutatesRemote(t, r4RemoteEdit.Actions)
		if len(findActions(r4RemoteEdit.Actions, planner.Download, "a.txt")) != 1 || len(r4RemoteEdit.Actions) != 1 {
			t.Fatalf("row 4 (!lc && rc) expected Download, got %+v", r4RemoteEdit.Actions)
		}

		// 4d: lc && rc same SHA -> MarkSynced.
		r4BothSame := runPlan(state.PolicyQueue,
			[]state.Entry{makeBaseFile("a.txt", "f1", "r1", 10, t0, "h0", "e0")},
			[]watcher.LocalEntry{makeLocalFile("a.txt", "f1", 18, t1, "hsame")},
			[]backend.RemoteEntry{makeRemoteFile("a.txt", "r1", 18, t2, "hsame", "e1")},
		)
		assertNeverMutatesRemote(t, r4BothSame.Actions)
		if len(findActions(r4BothSame.Actions, planner.MarkSynced, "a.txt")) != 1 || len(r4BothSame.Actions) != 1 {
			t.Fatalf("row 4 (lc && rc same SHA) expected MarkSynced, got %+v", r4BothSame.Actions)
		}

		// 4e: lc && rc diff SHA -> conflict.
		r4BothDiff := runPlan(state.PolicyQueue,
			[]state.Entry{makeBaseFile("a.txt", "f1", "r1", 10, t0, "h0", "e0")},
			[]watcher.LocalEntry{makeLocalFile("a.txt", "f1", 18, t1, "hl")},
			[]backend.RemoteEntry{makeRemoteFile("a.txt", "r1", 22, t2, "hr", "e1")},
		)
		assertNeverMutatesRemote(t, r4BothDiff.Actions)
		if c := findActions(r4BothDiff.Actions, planner.RecordConflict, "a.txt"); len(c) != 1 || c[0].ConflictKind != planner.ConflictLocalEditRemoteEdit {
			t.Fatalf("row 4 (lc && rc diff) expected RecordConflict, got %+v", r4BothDiff.Actions)
		}

		// Row 5: B, L, ~R with DownloadDeleteLocal=false -> MarkSynced{Local: nil, Remote: nil, Base: b}; next pass (~B, L, ~R) -> 0 actions.
		r5Keep := runPlan(state.PolicyQueue,
			[]state.Entry{
				makeBaseFile("clean.txt", "f1", "r1", 10, t0, "h0", "e0"),
				makeBaseFile("edited.txt", "f2", "r2", 10, t0, "h1", "e1"),
				makeBaseDir("dir", "d1", "rd1", t0),
			},
			[]watcher.LocalEntry{
				makeLocalFile("clean.txt", "f1", 10, t0, "h0"),
				makeLocalFile("edited.txt", "f2", 25, t1, "h-edited"),
				makeLocalDir("dir", "d1", t0),
			},
			nil,
		)
		assertNeverMutatesRemote(t, r5Keep.Actions)
		assertNoActionKind(t, r5Keep.Actions, planner.DeleteLocal, planner.RecordConflict)
		if len(r5Keep.Actions) != 3 {
			t.Fatalf("row 5 (DownloadDeleteLocal=false) expected 3 MarkSynced cleanup actions, got %+v", r5Keep.Actions)
		}
		for _, a := range r5Keep.Actions {
			if a.Kind != planner.MarkSynced || a.Local != nil || a.Remote != nil || a.Base == nil {
				t.Fatalf("row 5 (DownloadDeleteLocal=false) expected MarkSynced{Local:nil,Remote:nil,Base!=nil}, got %+v", a)
			}
		}
		// Follow-up pass after Base cleared (~B, L, ~R) emits 0 actions.
		r5Next := runPlan(state.PolicyQueue, nil, []watcher.LocalEntry{
			makeLocalFile("clean.txt", "f1", 10, t0, "h0"),
			makeLocalFile("edited.txt", "f2", 25, t1, "h-edited"),
			makeLocalDir("dir", "d1", t0),
		}, nil)
		if len(r5Next.Actions) != 0 {
			t.Fatalf("row 5 follow-up pass expected 0 actions, got %+v", r5Next.Actions)
		}

		// Row 6: B, ~L, R -> re-downloads missing local file/dir (never DeleteRemote or ConflictLocalDeleteRemoteEdit).
		r6 := runPlan(state.PolicyQueue,
			[]state.Entry{
				makeBaseDir("dir", "d1", "rd1", t0),
				makeBaseFile("dir/edited.txt", "f1", "r1", 10, t0, "h0", "e0"),
			},
			nil,
			[]backend.RemoteEntry{
				makeRemoteDir("dir", "rd1", t0, "ed1"),
				makeRemoteFile("dir/edited.txt", "r1", 25, t1, "h-new", "e1"),
			},
		)
		assertNeverMutatesRemote(t, r6.Actions)
		assertNoActionKind(t, r6.Actions, planner.RecordConflict)
		if len(findActions(r6.Actions, planner.MkdirLocal, "dir")) != 1 || len(findActions(r6.Actions, planner.Download, "dir/edited.txt")) != 1 {
			t.Fatalf("row 6 (B,~L,R) expected MkdirLocal + Download, got %+v", r6.Actions)
		}

		// Row 7: B, ~L, ~R -> MarkSynced clears Base.
		r7 := runPlan(state.PolicyQueue,
			[]state.Entry{makeBaseFile("both_gone.txt", "f1", "r1", 10, t0, "h0", "e0")},
			nil,
			nil,
		)
		if len(r7.Actions) != 1 || r7.Actions[0].Kind != planner.MarkSynced || r7.Actions[0].Base == nil {
			t.Fatalf("row 7 (B,~L,~R) expected MarkSynced cleanup, got %+v", r7.Actions)
		}

		// Row 8: ~B, ~L, ~R -> 0 actions.
		r8 := runPlan(state.PolicyQueue, nil, nil, nil)
		if len(r8.Actions) != 0 {
			t.Fatalf("row 8 (~B,~L,~R) expected 0 actions, got %+v", r8.Actions)
		}
	})

	t.Run("row 5 with DownloadDeleteLocal=true deletes clean and protects edited/local-only", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                  "map-1",
				Mode:                state.ModeDownload,
				DownloadDeleteLocal: true,
				ConflictPolicy:      state.PolicyQueue,
			},
			EffectiveConflictPolicy: state.PolicyQueue,
			Hostname:                "devbox",
			Now:                     t2,
			Base: []state.Entry{
				makeBaseDir("clean_dir", "d1", "rd1", t0),
				makeBaseFile("clean_dir/c.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseFile("edited.txt", "f2", "r2", 10, t0, "h2", "e2"),
				makeBaseDir("kept_dir", "d2", "rd2", t0),
				makeBaseFile("kept_dir/synced.txt", "f3", "r3", 10, t0, "h3", "e3"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("clean_dir", "d1", t0),
				makeLocalFile("clean_dir/c.txt", "f1", 10, t0, "h1"),
				makeLocalFile("edited.txt", "f2", 22, t1, "h2-mod"),
				makeLocalDir("kept_dir", "d2", t0),
				makeLocalFile("kept_dir/synced.txt", "f3", 10, t0, "h3"),
				makeLocalFile("kept_dir/local_only.txt", "f4", 5, t1, "h4"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		if len(findActions(res.Actions, planner.DeleteLocal, "clean_dir/c.txt")) != 1 ||
			len(findActions(res.Actions, planner.DeleteLocal, "clean_dir")) != 1 {
			t.Fatalf("expected DeleteLocal for clean_dir and clean_dir/c.txt, got %+v", res.Actions)
		}
		if len(findActions(res.Actions, planner.DeleteLocal, "kept_dir/synced.txt")) != 1 {
			t.Fatalf("expected DeleteLocal for kept_dir/synced.txt, got %+v", res.Actions)
		}
		if len(findActions(res.Actions, planner.DeleteLocal, "kept_dir")) != 0 {
			t.Fatalf("kept_dir has local_only.txt and must NOT be deleted, got %+v", res.Actions)
		}
		if c := findActions(res.Actions, planner.RecordConflict, "edited.txt"); len(c) != 1 || c[0].ConflictKind != planner.ConflictLocalEditRemoteDelete {
			t.Fatalf("expected RecordConflict(local_edit_remote_delete) for edited.txt, got %+v", res.Actions)
		}

		resAuto := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                  "map-1",
				Mode:                state.ModeDownload,
				DownloadDeleteLocal: true,
				ConflictPolicy:      state.PolicyAutoRename,
			},
			EffectiveConflictPolicy: state.PolicyAutoRename,
			Hostname:                "devbox",
			Now:                     t0,
			Base:                    []state.Entry{makeBaseFile("edited.txt", "f2", "r2", 10, t0, "h2", "e2")},
			Local:                   []watcher.LocalEntry{makeLocalFile("edited.txt", "f2", 22, t1, "h2-mod")},
		})
		assertNeverMutatesRemote(t, resAuto.Actions)
		if len(findActions(resAuto.Actions, planner.AutoRenameLocalConflict, "edited.txt")) != 1 {
			t.Fatalf("expected AutoRenameLocalConflict for edited.txt under auto_rename, got %+v", resAuto.Actions)
		}
	})
}

func TestPlanDownloadMode_MoveCorrelationNeverMutatesRemote(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	t.Run("remote file and dir moves emit MoveLocal without remote mutations", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeDownload},
			Now:     t1,
			Base: []state.Entry{
				makeBaseFile("a.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseDir("docs", "d1", "rd1", t0),
				makeBaseFile("docs/child.txt", "f2", "r2", 10, t0, "h2", "e2"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("a.txt", "f1", 10, t0, "h1"),
				makeLocalDir("docs", "d1", t0),
				makeLocalFile("docs/child.txt", "f2", 10, t0, "h2"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("b.txt", "r1", 10, t0, "h1", "e1-m"),
				makeRemoteDir("archive", "rd1", t0, "ed1-m"),
				makeRemoteFile("archive/child.txt", "r2", 20, t1, "h2-edited", "e2-m"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		assertNoActionKind(t, res.Actions, planner.RecordConflict)

		mFile := findActions(res.Actions, planner.MoveLocal, "a.txt")
		mDir := findActions(res.Actions, planner.MoveLocal, "docs")
		dlChild := findActions(res.Actions, planner.Download, "archive/child.txt")
		if len(mFile) != 1 || mFile[0].TargetRelPath != "b.txt" {
			t.Fatalf("expected MoveLocal(a.txt -> b.txt), got %+v", res.Actions)
		}
		if len(mDir) != 1 || mDir[0].TargetRelPath != "archive" {
			t.Fatalf("expected MoveLocal(docs -> archive), got %+v", res.Actions)
		}
		if len(findActions(res.Actions, planner.MoveLocal, "docs/child.txt")) != 0 {
			t.Fatalf("child inside moved dir must not emit separate MoveLocal, got %+v", res.Actions)
		}
		if len(dlChild) != 1 || indexOfAction(res.Actions, planner.MoveLocal, "docs") >= indexOfAction(res.Actions, planner.Download, "archive/child.txt") {
			t.Fatalf("expected MoveLocal(docs->archive) before Download(archive/child.txt), got %+v", res.Actions)
		}
	})

	t.Run("local deleted old + remote moved emits Download/MkdirLocal (never DeleteRemote)", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeDownload},
			Now:     t1,
			Base: []state.Entry{
				makeBaseFile("old.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseDir("old_dir", "d1", "rd1", t0),
				makeBaseFile("old_dir/sub.txt", "f2", "r2", 10, t0, "h2", "e2"),
				makeBaseDir("keep_dir", "d2", "rd2", t0),
				makeBaseFile("keep_dir/deleted_locally.txt", "f3", "r3", 10, t0, "h3", "e3"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("keep_dir", "d2", t0),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("new.txt", "r1", 10, t0, "h1", "e1-m"),
				makeRemoteDir("new_dir", "rd1", t0, "ed1-m"),
				makeRemoteFile("new_dir/sub.txt", "r2", 10, t0, "h2", "e2-m"),
				makeRemoteDir("moved_keep_dir", "rd2", t0, "ed2-m"),
				makeRemoteFile("moved_keep_dir/deleted_locally.txt", "r3", 10, t0, "h3", "e3-m"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		assertNoActionKind(t, res.Actions, planner.RecordConflict)
		if len(findActions(res.Actions, planner.Download, "new.txt")) != 1 ||
			len(findActions(res.Actions, planner.MkdirLocal, "new_dir")) != 1 ||
			len(findActions(res.Actions, planner.Download, "new_dir/sub.txt")) != 1 ||
			len(findActions(res.Actions, planner.MoveLocal, "keep_dir")) != 1 ||
			len(findActions(res.Actions, planner.Download, "moved_keep_dir/deleted_locally.txt")) != 1 {
			t.Fatalf("expected Download/MkdirLocal/MoveLocal without DeleteRemote, got %+v", res.Actions)
		}
	})

	t.Run("local move re-downloads missing old path and retains new local path (never MoveRemote)", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeDownload},
			Now:     t1,
			Base: []state.Entry{
				makeBaseFile("orig.txt", "f1", "r1", 10, t0, "h1", "e1"),
				makeBaseDir("origdir", "d1", "rd1", t0),
				makeBaseFile("origdir/item.txt", "f2", "r2", 10, t0, "h2", "e2"),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("moved_local.txt", "f1", 10, t0, "h1"),
				makeLocalDir("moved_dir", "d1", t0),
				makeLocalFile("moved_dir/item.txt", "f2", 10, t0, "h2"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("orig.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteDir("origdir", "rd1", t0, "ed1"),
				makeRemoteFile("origdir/item.txt", "r2", 10, t0, "h2", "e2"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		if len(findActions(res.Actions, planner.Download, "orig.txt")) != 1 ||
			len(findActions(res.Actions, planner.MkdirLocal, "origdir")) != 1 ||
			len(findActions(res.Actions, planner.Download, "origdir/item.txt")) != 1 {
			t.Fatalf("expected re-download of orig paths, got %+v", res.Actions)
		}
		for _, a := range res.Actions {
			if strings.HasPrefix(a.RelPath, "moved_") || strings.HasPrefix(a.TargetRelPath, "moved_") {
				t.Fatalf("new local move paths must stay untouched, got %+v", res.Actions)
			}
		}
	})

	t.Run("remote move onto existing local file respects DownloadDeleteLocal=false", func(t *testing.T) {
		base := []state.Entry{
			makeBaseFile("a.txt", "f1", "r1", 10, t0, "h1", "e1"),
			makeBaseFile("b.txt", "f2", "r2", 12, t0, "h2", "e2"),
		}
		local := []watcher.LocalEntry{
			makeLocalFile("a.txt", "f1", 10, t0, "h1"),
			makeLocalFile("b.txt", "f2", 12, t0, "h2"),
		}
		remote := []backend.RemoteEntry{
			makeRemoteFile("b.txt", "r1", 10, t0, "h1", "e1-m"),
		}

		resKeep := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeDownload, DownloadDeleteLocal: false},
			Now:     t1,
			Base:    base,
			Local:   local,
			Remote:  remote,
		})
		assertNeverMutatesRemote(t, resKeep.Actions)
		assertNoActionKind(t, resKeep.Actions, planner.MoveLocal, planner.DeleteLocal)
		if len(findActions(resKeep.Actions, planner.RecordConflict, "b.txt")) != 1 {
			t.Fatalf("expected RecordConflict on b.txt when DownloadDeleteLocal=false, got %+v", resKeep.Actions)
		}

		resDel := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{ID: "map-1", Mode: state.ModeDownload, DownloadDeleteLocal: true},
			Now:     t1,
			Base:    base,
			Local:   local,
			Remote:  remote,
		})
		assertNeverMutatesRemote(t, resDel.Actions)
		iDel := indexOfAction(resDel.Actions, planner.DeleteLocal, "b.txt")
		iMove := indexOfAction(resDel.Actions, planner.MoveLocal, "a.txt")
		if iDel < 0 || iMove < 0 || iDel >= iMove {
			t.Fatalf("expected DeleteLocal(b.txt) before MoveLocal(a.txt->b.txt) when DownloadDeleteLocal=true, got %+v", resDel.Actions)
		}
	})

	t.Run("local dir delete with surviving remote child never emits MkdirRemote", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                  "map-1",
				Mode:                state.ModeDownload,
				DownloadDeleteLocal: true,
			},
			Now: t1,
			Base: []state.Entry{
				makeBaseDir("proj", "d1", "rd1", t0),
				makeBaseFile("proj/old.txt", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("proj", "d1", t0),
				makeLocalFile("proj/old.txt", "f1", 10, t0, "h1"),
			},
			Remote: []backend.RemoteEntry{
				// Remote dir omitted (e.g. partial listing) while remote child exists.
				makeRemoteFile("proj/new.txt", "r2", 15, t1, "h2", "e2"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		if len(findActions(res.Actions, planner.DeleteLocal, "proj")) != 0 {
			t.Fatalf("proj dir must not be deleted while proj/new.txt downloads into it, got %+v", res.Actions)
		}
		if len(findActions(res.Actions, planner.DeleteLocal, "proj/old.txt")) != 1 ||
			len(findActions(res.Actions, planner.Download, "proj/new.txt")) != 1 {
			t.Fatalf("expected DeleteLocal(proj/old.txt) + Download(proj/new.txt), got %+v", res.Actions)
		}
	})
}

func TestPlanDownloadMode_RemoteCaseCollisionNoRemoteMutation(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	t.Run("first pass auto_rename emits Download with TargetRelPath for file and MarkSynced for dir", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeDownload, ConflictPolicy: state.PolicyAutoRename},
			EffectiveConflictPolicy: state.PolicyAutoRename,
			CaseInsensitiveFS:       true,
			Hostname:                "winbox",
			Now:                     t0,
			Remote: []backend.RemoteEntry{
				makeRemoteFile("Report.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("report.txt", "r2", 12, t0, "h2", "e2"),
				makeRemoteDir("Docs", "rd1", t0, "ed1"),
				makeRemoteDir("docs", "rd2", t0, "ed2"),
				makeRemoteFile("docs/inner.txt", "r3", 8, t0, "h3", "e3"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		assertNoActionKind(t, res.Actions, planner.AutoRenameLocalConflict, planner.RecordConflict)

		dlPrimary := findActions(res.Actions, planner.Download, "Report.txt")
		if len(dlPrimary) != 1 || dlPrimary[0].TargetRelPath != "" || dlPrimary[0].ConflictKind != "" {
			t.Fatalf("expected normal Download for canonical Report.txt, got %+v", res.Actions)
		}
		dlSec := findActions(res.Actions, planner.Download, "report.txt")
		if len(dlSec) != 1 ||
			dlSec[0].TargetRelPath != "report (conflict winbox 2026-12-23 140509).txt" ||
			dlSec[0].IsDir ||
			dlSec[0].ConflictKind != planner.ConflictPathCaseCollision {
			t.Fatalf("expected Download with TargetRelPath & ConflictPathCaseCollision for report.txt, got %+v", res.Actions)
		}

		if len(findActions(res.Actions, planner.MkdirLocal, "Docs")) != 1 {
			t.Fatalf("expected MkdirLocal(Docs), got %+v", res.Actions)
		}
		msDir := findActions(res.Actions, planner.MarkSynced, "docs")
		if len(msDir) != 1 || !msDir[0].IsDir ||
			msDir[0].ConflictKind != planner.ConflictPathCaseCollision ||
			msDir[0].Reason != "case_collision_auto_renamed" {
			t.Fatalf("expected MarkSynced for secondary dir docs, got %+v", res.Actions)
		}
		if len(findActions(res.Actions, planner.Download, "docs/inner.txt")) != 0 {
			t.Fatalf("child under collided dir docs must be skipped, got %+v", res.Actions)
		}
	})

	t.Run("subsequent passes skip unchanged case_collision_ Base entries with or without RemoteID", func(t *testing.T) {
		for _, syncState := range []string{"case_collision_auto_renamed", "case_collision_ignored", "case_collision_resolved"} {
			for _, remoteID := range []string{"r2", ""} {
				dirRemoteID := "rd2"
				if remoteID == "" {
					dirRemoteID = ""
				}
				secBaseFile := makeBaseFile("report.txt", "", remoteID, 12, t0, "h2", "e2")
				secBaseFile.SyncState = syncState
				secBaseDir := makeBaseDir("docs", "", dirRemoteID, t0)
				secBaseDir.SyncState = syncState

				primaryFileBase := makeBaseFile("Report.txt", "f1", "r1", 10, t0, "h1", "e1")
				primaryDirBase := makeBaseDir("Docs", "d1", "rd1", t0)

				res := planner.Plan(planner.PlanInput{
					Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeDownload, ConflictPolicy: state.PolicyAutoRename},
					EffectiveConflictPolicy: state.PolicyAutoRename,
					CaseInsensitiveFS:       true,
					Hostname:                "winbox",
					Now:                     t1,
					Base: []state.Entry{
						primaryFileBase,
						secBaseFile,
						primaryDirBase,
						secBaseDir,
					},
					Local: []watcher.LocalEntry{
						makeLocalFile("Report.txt", "f1", 10, t0, "h1"),
						makeLocalDir("Docs", "d1", t0),
					},
					Remote: []backend.RemoteEntry{
						makeRemoteFile("Report.txt", "r1", 10, t0, "h1", "e1"),
						makeRemoteFile("report.txt", remoteID, 12, t0, "h2", "e2"),
						makeRemoteDir("Docs", "rd1", t0, "ed1"),
						makeRemoteDir("docs", dirRemoteID, t0, "ed2"),
						makeRemoteFile("docs/inner.txt", "r3", 8, t0, "h3", "e3"),
					},
				})
				if len(res.Actions) != 0 {
					t.Fatalf("syncState=%q remoteID=%q: expected 0 actions on unchanged second pass, got %+v", syncState, remoteID, res.Actions)
				}
			}
		}
	})

	t.Run("secondary collision re-emits Download if remote version changes", func(t *testing.T) {
		secBaseFile := makeBaseFile("report.txt", "", "r2", 12, t0, "h2", "e2")
		secBaseFile.SyncState = "case_collision_auto_renamed"

		res := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeDownload, ConflictPolicy: state.PolicyAutoRename},
			EffectiveConflictPolicy: state.PolicyAutoRename,
			CaseInsensitiveFS:       true,
			Hostname:                "winbox",
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("Report.txt", "f1", "r1", 10, t0, "h1", "e1"),
				secBaseFile,
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("Report.txt", "f1", 10, t0, "h1"),
				makeLocalFile("report (conflict winbox 2026-12-23 140509).txt", "fc1", 12, t0, "h2"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("Report.txt", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("report.txt", "r2", 18, t1, "h2-updated", "e2-updated"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		dls := findActions(res.Actions, planner.Download, "report.txt")
		if len(dls) != 1 || dls[0].TargetRelPath == "" || dls[0].ConflictKind != planner.ConflictPathCaseCollision {
			t.Fatalf("expected updated secondary collision to re-emit Download with TargetRelPath, got %+v", res.Actions)
		}
	})

	t.Run("queue policy emits RecordConflict and lowercase canonical local entry keeps priority", func(t *testing.T) {
		resQ := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeDownload, ConflictPolicy: state.PolicyQueue},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Hostname:                "winbox",
			Now:                     t0,
			Local: []watcher.LocalEntry{
				makeLocalFile("report.txt", "f1", 10, t0, "h1"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("Report.txt", "r2", 12, t0, "h2", "e2"),
				makeRemoteFile("report.txt", "r1", 10, t0, "h1", "e1"),
			},
		})
		assertNeverMutatesRemote(t, resQ.Actions)
		confs := findActions(resQ.Actions, planner.RecordConflict, "Report.txt")
		if len(confs) != 1 || confs[0].ConflictKind != planner.ConflictPathCaseCollision {
			t.Fatalf("expected RecordConflict(path_case_collision) for secondary Report.txt, got %+v", resQ.Actions)
		}

		// Subsequent pass once lowercase report.txt is synced and uppercase Report.txt is case_collision_ignored.
		secBase := makeBaseFile("Report.txt", "", "r2", 12, t0, "h2", "e2")
		secBase.SyncState = "case_collision_ignored"
		resNext := planner.Plan(planner.PlanInput{
			Mapping:                 state.Mapping{ID: "map-1", Mode: state.ModeDownload, ConflictPolicy: state.PolicyQueue},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Hostname:                "winbox",
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("report.txt", "f1", "r1", 10, t0, "h1", "e1"),
				secBase,
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("report.txt", "f1", 10, t0, "h1"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("Report.txt", "r2", 12, t0, "h2", "e2"),
				makeRemoteFile("report.txt", "r1", 10, t0, "h1", "e1"),
			},
		})
		if len(resNext.Actions) != 0 {
			t.Fatalf("expected 0 actions when lowercase primary is synced and uppercase secondary is case_collision_ignored, got %+v", resNext.Actions)
		}
	})
}

func TestPlanOptInSelectiveSync_FileAndFolderRules(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	t.Run("empty rules under SelectiveDefault=exclude emits 0 Download actions", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:               "map-1",
				Mode:             state.ModeDownload,
				SelectiveDefault: state.SelectiveDefaultExclude,
			},
			Now: t1,
			Remote: []backend.RemoteEntry{
				makeRemoteDir("Shared", "rd1", t0, "ed1"),
				makeRemoteFile("Shared/a.pdf", "r1", 100, t0, "h1", "e1"),
			},
		})
		if len(res.Actions) != 0 {
			t.Fatalf("expected 0 actions when opt-in rules are empty, got %+v", res.Actions)
		}
	})

	t.Run("single-file include downloads only that file and ancestor dir", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:               "map-1",
				Mode:             state.ModeDownload,
				SelectiveDefault: state.SelectiveDefaultExclude,
			},
			Now: t1,
			Remote: []backend.RemoteEntry{
				makeRemoteDir("Shared", "rd1", t0, "ed1"),
				makeRemoteFile("Shared/a.pdf", "r1", 100, t0, "h1", "e1"),
				makeRemoteFile("Shared/b.pdf", "r2", 200, t0, "h2", "e2"),
				makeRemoteDir("Shared/OtherDir", "rd2", t0, "ed2"),
				makeRemoteFile("Shared/OtherDir/c.txt", "r3", 50, t0, "h3", "e3"),
			},
			SelectiveRules: []state.SelectiveRule{
				{RelPath: "Shared/a.pdf", Rule: state.SelectiveInclude},
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		if len(res.Actions) != 2 ||
			len(findActions(res.Actions, planner.MkdirLocal, "Shared")) != 1 ||
			len(findActions(res.Actions, planner.Download, "Shared/a.pdf")) != 1 {
			t.Fatalf("expected only MkdirLocal(Shared) + Download(Shared/a.pdf), got %+v", res.Actions)
		}
	})

	t.Run("folder include includes new children while nested exclude excludes subtree", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:               "map-1",
				Mode:             state.ModeDownload,
				SelectiveDefault: state.SelectiveDefaultExclude,
			},
			CaseInsensitiveFS: true,
			Now:               t1,
			Remote: []backend.RemoteEntry{
				makeRemoteDir("Shared", "rd1", t0, "ed1"),
				makeRemoteDir("Shared/TeamA", "rd2", t0, "ed2"),
				makeRemoteFile("Shared/TeamA/new.md", "r1", 30, t1, "h1", "e1"),
				makeRemoteDir("Shared/TeamA/Sub", "rd3", t0, "ed3"),
				makeRemoteFile("Shared/TeamA/Sub/doc.txt", "r2", 40, t1, "h2", "e2"),
				makeRemoteDir("Shared/TeamA/Archive", "rd4", t0, "ed4"),
				makeRemoteFile("Shared/TeamA/Archive/old.zip", "r3", 99, t0, "h3", "e3"),
				makeRemoteFile("Shared/Unselected.txt", "r4", 10, t0, "h4", "e4"),
			},
			SelectiveRules: []state.SelectiveRule{
				{RelPath: "Shared/TeamA", Rule: state.SelectiveInclude},
				{RelPath: "Shared/TeamA/Archive", Rule: state.SelectiveExclude},
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		if len(res.Actions) != 5 {
			t.Fatalf("expected 5 actions (Shared, TeamA, new.md, Sub, doc.txt), got %+v", res.Actions)
		}
		for _, excluded := range []string{"Shared/TeamA/Archive", "Shared/TeamA/Archive/old.zip", "Shared/Unselected.txt"} {
			if len(findActions(res.Actions, planner.Download, excluded)) != 0 || len(findActions(res.Actions, planner.MkdirLocal, excluded)) != 0 {
				t.Fatalf("path %q should have been excluded, got %+v", excluded, res.Actions)
			}
		}
	})
}

func TestPlanOptInSelectiveSync_PreexistingLocalUntouchedNoWarning(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)
	matcher := makeMatcher(t, "*.tmp")

	t.Run("pre-existing local and ignored files without Base or explicit exclude stay untouched with 0 warnings", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:               "map-1",
				Mode:             state.ModeDownload,
				SelectiveDefault: state.SelectiveDefaultExclude,
			},
			Now: t1,
			Base: []state.Entry{
				makeBaseDir("Shared", "d1", "rd1", t0),
				makeBaseFile("Shared/a.pdf", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("Shared", "d1", t0),
				makeLocalFile("Shared/a.pdf", "f1", 10, t0, "h1"),
				makeLocalFile("Shared/local_extra.txt", "f2", 15, t0, "h2"),
				makeLocalFile("preexisting.txt", "f3", 20, t0, "h3"),
				makeLocalDir("LocalNotes", "d2", t0),
				makeLocalFile("LocalNotes/scratch.tmp", "f4", 5, t0, ""),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("Shared", "rd1", t0, "ed1"),
				makeRemoteFile("Shared/a.pdf", "r1", 10, t0, "h1", "e1"),
				makeRemoteFile("Shared/unwanted.pdf", "r2", 50, t0, "h5", "e5"),
			},
			SelectiveRules: []state.SelectiveRule{
				{RelPath: "Shared/a.pdf", Rule: state.SelectiveInclude},
			},
			IgnoreMatcher:     matcher,
			IgnoredLocalPaths: []string{"LocalNotes/.DS_Store", "Shared/local_ignore.tmp"},
		})
		if len(res.Actions) != 0 {
			t.Fatalf("expected 0 actions (no DeleteLocal, no SkipUnsyncProtected, no Upload), got %+v", res.Actions)
		}
	})

	t.Run("unchecking previously synced path triggers DeleteLocal (clean) or SkipUnsyncProtected (dirty)", func(t *testing.T) {
		resClean := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:               "map-1",
				Mode:             state.ModeDownload,
				SelectiveDefault: state.SelectiveDefaultExclude,
			},
			Now: t1,
			Base: []state.Entry{
				makeBaseDir("Shared", "d1", "rd1", t0),
				makeBaseFile("Shared/a.pdf", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("Shared", "d1", t0),
				makeLocalFile("Shared/a.pdf", "f1", 10, t0, "h1"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("Shared", "rd1", t0, "ed1"),
				makeRemoteFile("Shared/a.pdf", "r1", 10, t0, "h1", "e1"),
			},
		})
		dels := findActions(resClean.Actions, planner.DeleteLocal, "")
		if len(dels) != 2 || dels[0].RelPath != "Shared/a.pdf" || dels[1].RelPath != "Shared" {
			t.Fatalf("expected bottom-up DeleteLocal for unchecked synced path, got %+v", resClean.Actions)
		}

		resDirty := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:               "map-1",
				Mode:             state.ModeDownload,
				SelectiveDefault: state.SelectiveDefaultExclude,
			},
			Now: t1,
			Base: []state.Entry{
				makeBaseDir("Shared", "d1", "rd1", t0),
				makeBaseFile("Shared/a.pdf", "f1", "r1", 10, t0, "h1", "e1"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("Shared", "d1", t0),
				makeLocalFile("Shared/a.pdf", "f1", 99, t1, "h1-dirty"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteDir("Shared", "rd1", t0, "ed1"),
				makeRemoteFile("Shared/a.pdf", "r1", 10, t0, "h1", "e1"),
			},
		})
		assertNoActionKind(t, resDirty.Actions, planner.DeleteLocal)
		if len(findActions(resDirty.Actions, planner.SkipUnsyncProtected, "Shared")) != 1 {
			t.Fatalf("expected SkipUnsyncProtected(Shared) when dirty synced path unchecked, got %+v", resDirty.Actions)
		}
	})

	t.Run("explicit exclude rule over untracked local dir still emits SkipUnsyncProtected", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:               "map-1",
				Mode:             state.ModeDownload,
				SelectiveDefault: state.SelectiveDefaultExclude,
			},
			Now: t1,
			Local: []watcher.LocalEntry{
				makeLocalDir("Work", "d1", t0),
				makeLocalFile("Work/draft.txt", "f1", 10, t1, "h1"),
			},
			SelectiveRules: []state.SelectiveRule{
				{RelPath: "Work", Rule: state.SelectiveExclude},
			},
		})
		assertNoActionKind(t, res.Actions, planner.DeleteLocal)
		if len(findActions(res.Actions, planner.SkipUnsyncProtected, "Work")) != 1 {
			t.Fatalf("expected SkipUnsyncProtected(Work) for explicit exclude rule, got %+v", res.Actions)
		}
	})
}

func TestPlanDownloadMode_CanonicalVsCaseCollisionBaseResolution(t *testing.T) {
	t0 := baseTime()
	t1 := t0.Add(10 * time.Second)

	t.Run("isLocalDestFreed uses canonical Base over case_collision_ Base when remote moves onto Report.txt", func(t *testing.T) {
		// Clean local Report.txt (matching canonical Base) is freed even when case_collision_ Base has different size/hash.
		resClean := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                  "map-1",
				Mode:                state.ModeDownload,
				DownloadDeleteLocal: true,
				ConflictPolicy:      state.PolicyQueue,
			},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("other.txt", "f0", "r3", 8, t0, "h0", "e0"),
				makeBaseFile("Report.txt", "f1", "r1", 10, t0, "h1", "e1"),
				func() state.Entry {
					e := makeBaseFile("report.txt", "", "r2", 99, t0, "h2", "e2")
					e.SyncState = "case_collision_auto_renamed"
					return e
				}(),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("other.txt", "f0", 8, t0, "h0"),
				makeLocalFile("Report.txt", "f1", 10, t0, "h1"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("Report.txt", "r3", 8, t0, "h0", "e3-m"),
				makeRemoteFile("report.txt", "r2", 99, t0, "h2", "e2"),
			},
		})
		assertNeverMutatesRemote(t, resClean.Actions)
		iDel := indexOfAction(resClean.Actions, planner.DeleteLocal, "Report.txt")
		iMove := indexOfAction(resClean.Actions, planner.MoveLocal, "other.txt")
		if iDel < 0 || iMove < 0 || iDel >= iMove || resClean.Actions[iMove].TargetRelPath != "Report.txt" {
			t.Fatalf("expected DeleteLocal(Report.txt) before MoveLocal(other.txt -> Report.txt), got %+v", resClean.Actions)
		}

		// Edited local Report.txt (matching case_collision_ Base's size/hash by coincidence) must NOT be deleted/overwritten.
		resDirty := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                  "map-1",
				Mode:                state.ModeDownload,
				DownloadDeleteLocal: true,
				ConflictPolicy:      state.PolicyQueue,
			},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("other.txt", "f0", "r3", 8, t0, "h0", "e0"),
				makeBaseFile("Report.txt", "f1", "r1", 10, t0, "h1", "e1"),
				func() state.Entry {
					e := makeBaseFile("report.txt", "", "r2", 99, t0, "h2", "e2")
					e.SyncState = "case_collision_auto_renamed"
					return e
				}(),
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("other.txt", "f0", 8, t0, "h0"),
				makeLocalFile("Report.txt", "f1", 99, t0, "h2"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("Report.txt", "r3", 8, t0, "h0", "e3-m"),
				makeRemoteFile("report.txt", "r2", 99, t0, "h2", "e2"),
			},
		})
		assertNeverMutatesRemote(t, resDirty.Actions)
		assertNoActionKind(t, resDirty.Actions, planner.DeleteLocal, planner.MoveLocal)
		if c := findActions(resDirty.Actions, planner.RecordConflict, "Report.txt"); len(c) != 1 || c[0].ConflictKind != planner.ConflictLocalEditRemoteEdit {
			t.Fatalf("expected RecordConflict(Report.txt) protecting edited local file, got %+v", resDirty.Actions)
		}
	})

	t.Run("deleting primary remote Report.txt cleans up stale case_collision_ Base and reconciles Report.txt against report.txt", func(t *testing.T) {
		secBase := makeBaseFile("report.txt", "", "r2", 12, t0, "h2", "e2")
		secBase.SyncState = "case_collision_auto_renamed"

		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                  "map-1",
				Mode:                state.ModeDownload,
				DownloadDeleteLocal: false,
				ConflictPolicy:      state.PolicyQueue,
			},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("Report.txt", "f1", "r1", 10, t0, "h1", "e1"),
				secBase,
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("Report.txt", "f1", 10, t0, "h1"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("report.txt", "r2", 12, t0, "h2", "e2"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		assertNoActionKind(t, res.Actions, planner.DeleteLocal, planner.RecordConflict)

		ms := findActions(res.Actions, planner.MarkSynced, "report.txt")
		if len(ms) != 1 || ms[0].Local != nil || ms[0].Remote != nil || ms[0].Base == nil || ms[0].Base.SyncState != "case_collision_auto_renamed" {
			t.Fatalf("expected MarkSynced cleanup for stale case_collision_auto_renamed report.txt Base row, got %+v", res.Actions)
		}
		if len(findActions(res.Actions, planner.MarkSynced, "Report.txt")) != 0 {
			t.Fatalf("canonical Report.txt must not be deleted as stale Base, got %+v", res.Actions)
		}
		dls := findActions(res.Actions, planner.Download, "Report.txt")
		if len(dls) != 1 || dls[0].Remote == nil || dls[0].Remote.RelPath != "report.txt" || dls[0].Base == nil || dls[0].Base.RelPath != "Report.txt" {
			t.Fatalf("expected Download reconciling Local/Report.txt against Remote/report.txt using canonical Base/Report.txt, got %+v", res.Actions)
		}
	})

	t.Run("multiple case_collision_ Base rows cleaned up cleanly when primary remains or collision clears", func(t *testing.T) {
		upperCC := makeBaseFile("REPORT.TXT", "", "r3", 14, t0, "h3", "e3")
		upperCC.SyncState = "case_collision_auto_renamed"
		lowerCC := makeBaseFile("report.txt", "", "r2", 12, t0, "h2", "e2")
		lowerCC.SyncState = "case_collision_resolved"

		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:             "map-1",
				Mode:           state.ModeDownload,
				ConflictPolicy: state.PolicyQueue,
			},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Now:                     t1,
			Base: []state.Entry{
				upperCC,
				makeBaseFile("Report.txt", "f1", "r1", 10, t0, "h1", "e1"),
				lowerCC,
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("Report.txt", "f1", 10, t0, "h1"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("report.txt", "r2", 12, t0, "h2", "e2"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		if msUpper := findActions(res.Actions, planner.MarkSynced, "REPORT.TXT"); len(msUpper) != 1 || msUpper[0].Local != nil || msUpper[0].Remote != nil || msUpper[0].Base == nil {
			t.Fatalf("expected MarkSynced cleanup for REPORT.TXT, got %+v", res.Actions)
		}
		if msLower := findActions(res.Actions, planner.MarkSynced, "report.txt"); len(msLower) != 1 || msLower[0].Local != nil || msLower[0].Remote != nil || msLower[0].Base == nil {
			t.Fatalf("expected MarkSynced cleanup for report.txt, got %+v", res.Actions)
		}
		if dls := findActions(res.Actions, planner.Download, "Report.txt"); len(dls) != 1 {
			t.Fatalf("expected Download(Report.txt) after clearing multiple case_collision_ rows, got %+v", res.Actions)
		}
	})

	t.Run("case_collision_ Base row never correlates as MoveLocal when secondary remote item moves", func(t *testing.T) {
		secBase := makeBaseFile("report.txt", "", "r2", 12, t0, "h2", "e2")
		secBase.SyncState = "case_collision_auto_renamed"

		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                  "map-1",
				Mode:                state.ModeDownload,
				DownloadDeleteLocal: false,
				ConflictPolicy:      state.PolicyQueue,
			},
			EffectiveConflictPolicy: state.PolicyQueue,
			CaseInsensitiveFS:       true,
			Now:                     t1,
			Base: []state.Entry{
				makeBaseFile("Report.txt", "f1", "r1", 10, t0, "h1", "e1"),
				secBase,
			},
			Local: []watcher.LocalEntry{
				makeLocalFile("Report.txt", "f1", 10, t0, "h1"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("moved_report.txt", "r2", 12, t0, "h2", "e2-m"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		assertNoActionKind(t, res.Actions, planner.MoveLocal, planner.DeleteLocal)
		if len(findActions(res.Actions, planner.Download, "moved_report.txt")) != 1 {
			t.Fatalf("expected Download(moved_report.txt), got %+v", res.Actions)
		}
		if ms := findActions(res.Actions, planner.MarkSynced, "report.txt"); len(ms) != 1 || ms[0].Local != nil || ms[0].Remote != nil || ms[0].Base == nil {
			t.Fatalf("expected MarkSynced cleanup for report.txt, got %+v", res.Actions)
		}
		if msCanon := findActions(res.Actions, planner.MarkSynced, "Report.txt"); len(msCanon) != 1 || msCanon[0].Local != nil || msCanon[0].Remote != nil || msCanon[0].Base == nil {
			t.Fatalf("expected MarkSynced cleanup for remotely-deleted Report.txt (DownloadDeleteLocal=false), got %+v", res.Actions)
		}
	})
}

func TestPlan_DownloadMode_DirToFileWithSurvivingLocalChildren(t *testing.T) {
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)

	t.Run("queue suppresses DeleteLocal and Download and records conflict", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                  "map-1",
				Mode:                state.ModeDownload,
				DownloadDeleteLocal: true,
				ConflictPolicy:      state.PolicyQueue,
			},
			EffectiveConflictPolicy: state.PolicyQueue,
			Hostname:                "host",
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("docs", "d1", "rd1", t0),
				makeBaseFile("docs/old.txt", "f-old", "r-old", 5, t0, "h-old", "e-old"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("docs", "d1", t0),
				makeLocalFile("docs/old.txt", "f-old", 5, t0, "h-old"),
				makeLocalFile("docs/local_only.txt", "f-loc", 9, t1, "h-loc"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("docs", "r-file", 12, t1, "h-file", "e-file"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		if dels := findActions(res.Actions, planner.DeleteLocal, "docs"); len(dels) != 0 {
			t.Fatalf("must NOT DeleteLocal(docs) with surviving local-only child, got %+v", res.Actions)
		}
		if dls := findActions(res.Actions, planner.Download, "docs"); len(dls) != 0 {
			t.Fatalf("must NOT schedule Download(docs) onto non-empty directory, got %+v", res.Actions)
		}
		cfs := findActions(res.Actions, planner.RecordConflict, "docs")
		if len(cfs) != 1 || !cfs[0].IsDir || cfs[0].ConflictKind != planner.ConflictLocalEditRemoteEdit {
			t.Fatalf("expected RecordConflict(docs, IsDir=true, local_edit_remote_edit), got %+v", res.Actions)
		}
	})

	t.Run("auto_rename renames local dir before Download and clears descendant base without deleting inside renamed dir", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                  "map-1",
				Mode:                state.ModeDownload,
				DownloadDeleteLocal: true,
				ConflictPolicy:      state.PolicyAutoRename,
			},
			EffectiveConflictPolicy: state.PolicyAutoRename,
			Hostname:                "host",
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("docs", "d1", "rd1", t0),
				makeBaseFile("docs/old.txt", "f-old", "r-old", 5, t0, "h-old", "e-old"),
				makeBaseFile("docs/mod.txt", "f-mod", "r-mod", 5, t0, "h-mod", "e-mod"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("docs", "d1", t0),
				makeLocalFile("docs/old.txt", "f-old", 5, t0, "h-old"),
				makeLocalFile("docs/mod.txt", "f-mod", 7, t1, "h-mod-edited"),
				makeLocalFile("docs/local_only.txt", "f-loc", 9, t1, "h-loc"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("docs", "r-file", 12, t1, "h-file", "e-file"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		assertNoActionKind(t, res.Actions, planner.DeleteLocal)
		if len(findActions(res.Actions, planner.RecordConflict, "docs/mod.txt")) != 0 ||
			len(findActions(res.Actions, planner.AutoRenameLocalConflict, "docs/mod.txt")) != 0 {
			t.Fatalf("must not emit child conflict actions inside auto-renamed docs dir, got %+v", res.Actions)
		}
		for _, child := range []string{"docs/old.txt", "docs/mod.txt"} {
			ms := findActions(res.Actions, planner.MarkSynced, child)
			if len(ms) != 1 || ms[0].Local != nil || ms[0].Remote != nil || ms[0].Base == nil {
				t.Fatalf("expected MarkSynced base cleanup for %s, got %+v", child, res.Actions)
			}
		}
		renameIdx, dlIdx := -1, -1
		for i, a := range res.Actions {
			if a.Kind == planner.AutoRenameLocalConflict && a.RelPath == "docs" && a.IsDir {
				renameIdx = i
			}
			if a.Kind == planner.Download && a.RelPath == "docs" {
				dlIdx = i
			}
		}
		if renameIdx < 0 || dlIdx < 0 || renameIdx >= dlIdx {
			t.Fatalf("expected AutoRenameLocalConflict(docs, IsDir=true) before Download(docs), got %+v", res.Actions)
		}
	})

	t.Run("no surviving local children still deletes dir then downloads file", func(t *testing.T) {
		res := planner.Plan(planner.PlanInput{
			Mapping: state.Mapping{
				ID:                  "map-1",
				Mode:                state.ModeDownload,
				DownloadDeleteLocal: true,
				ConflictPolicy:      state.PolicyQueue,
			},
			EffectiveConflictPolicy: state.PolicyQueue,
			Hostname:                "host",
			Now:                     t1,
			Base: []state.Entry{
				makeBaseDir("docs", "d1", "rd1", t0),
				makeBaseFile("docs/old.txt", "f-old", "r-old", 5, t0, "h-old", "e-old"),
			},
			Local: []watcher.LocalEntry{
				makeLocalDir("docs", "d1", t0),
				makeLocalFile("docs/old.txt", "f-old", 5, t0, "h-old"),
			},
			Remote: []backend.RemoteEntry{
				makeRemoteFile("docs", "r-file", 12, t1, "h-file", "e-file"),
			},
		})
		assertNeverMutatesRemote(t, res.Actions)
		assertNoActionKind(t, res.Actions, planner.RecordConflict, planner.AutoRenameLocalConflict)
		delChildIdx, delDirIdx, dlIdx := -1, -1, -1
		for i, a := range res.Actions {
			if a.Kind == planner.DeleteLocal && a.RelPath == "docs/old.txt" {
				delChildIdx = i
			}
			if a.Kind == planner.DeleteLocal && a.RelPath == "docs" && a.IsDir {
				delDirIdx = i
			}
			if a.Kind == planner.Download && a.RelPath == "docs" {
				dlIdx = i
			}
		}
		if delChildIdx < 0 || delDirIdx < 0 || dlIdx < 0 || !(delChildIdx < delDirIdx && delDirIdx < dlIdx) {
			t.Fatalf("expected DeleteLocal(docs/old.txt) < DeleteLocal(docs) < Download(docs), got %+v", res.Actions)
		}
	})
}
