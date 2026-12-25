package planner

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/state"
	"insync-alt/internal/watcher"
)

func effectiveSyncMode(m state.Mapping) string {
	switch m.Mode {
	case state.ModeBackup:
		return state.ModeBackup
	case state.ModeDownload:
		return state.ModeDownload
	default:
		return state.ModeTwoWay
	}
}

func effectiveConflictPolicy(in PlanInput) string {
	p := in.EffectiveConflictPolicy
	if p == "" || p == state.PolicyInherit {
		p = in.Mapping.ConflictPolicy
	}
	if p == state.PolicyAutoRename {
		return state.PolicyAutoRename
	}
	return state.PolicyQueue
}

type pendingConflictIndex struct {
	exact           map[string]state.Conflict
	caseInsensitive map[string]state.Conflict
}

func newPendingConflictIndex(conflicts []state.Conflict) *pendingConflictIndex {
	idx := &pendingConflictIndex{
		exact:           make(map[string]state.Conflict),
		caseInsensitive: make(map[string]state.Conflict),
	}
	for _, c := range conflicts {
		if c.Status != "" && c.Status != state.ConflictPending {
			continue
		}
		rel, err := pathutil.NormalizeRelPath(c.RelPath)
		if err != nil {
			continue
		}
		c.RelPath = rel
		c.NormKey = pathutil.NormKey(rel)
		idx.exact[rel] = c
		// Case-collision conflicts target one specific casing; do not block the canonical sibling via NormKey.
		if c.Kind != ConflictPathCaseCollision {
			idx.caseInsensitive[c.NormKey] = c
		}
	}
	return idx
}

func (p *pendingConflictIndex) hasPending(relPath string, caseInsensitiveFS bool) bool {
	if p == nil {
		return false
	}
	if _, ok := p.exact[relPath]; ok {
		return true
	}
	if caseInsensitiveFS {
		if _, ok := p.caseInsensitive[pathutil.NormKey(relPath)]; ok {
			return true
		}
	}
	return false
}

func (p *pendingConflictIndex) hasPendingAncestor(relPath string, caseInsensitiveFS bool) bool {
	if p == nil {
		return false
	}
	for i := 0; i < len(relPath); i++ {
		if relPath[i] == '/' {
			if p.hasPending(relPath[:i], caseInsensitiveFS) {
				return true
			}
		}
	}
	return false
}

type conflictNameAllocator struct {
	hostname        string
	now             time.Time
	caseInsensitive bool
	occupiedExact   map[string]bool
	occupiedNorm    map[string]bool
}

func newConflictNameAllocator(
	hostname string,
	now time.Time,
	caseInsensitive bool,
	base []state.Entry,
	local []watcher.LocalEntry,
	remote []backend.RemoteEntry,
	ignoredLocal []string,
) *conflictNameAllocator {
	a := &conflictNameAllocator{
		hostname:        hostname,
		now:             now,
		caseInsensitive: caseInsensitive,
		occupiedExact:   make(map[string]bool),
		occupiedNorm:    make(map[string]bool),
	}
	for _, b := range base {
		a.reserve(b.RelPath)
	}
	for _, l := range local {
		a.reserve(l.RelPath)
	}
	for _, r := range remote {
		a.reserve(r.RelPath)
	}
	for _, p := range ignoredLocal {
		a.reserve(p)
	}
	return a
}

func (a *conflictNameAllocator) reserve(relPath string) {
	if relPath == "" {
		return
	}
	a.occupiedExact[relPath] = true
	a.occupiedNorm[pathutil.NormKey(relPath)] = true
}

func (a *conflictNameAllocator) exists(candidate string) bool {
	if a.occupiedExact[candidate] {
		return true
	}
	if a.caseInsensitive && a.occupiedNorm[pathutil.NormKey(candidate)] {
		return true
	}
	return false
}

func (a *conflictNameAllocator) nextLocalConflictName(relPath string) string {
	target := pathutil.LocalConflictName(relPath, a.hostname, a.now, a.exists)
	a.reserve(target)
	return target
}

func (a *conflictNameAllocator) nextCloudConflictName(relPath string) string {
	target := pathutil.CloudConflictName(relPath, a.now, a.exists)
	a.reserve(target)
	return target
}

func (a *conflictNameAllocator) nextSwapTempPath() string {
	for i := 1; ; i++ {
		cand := fmt.Sprintf(".insync-alt.tmp.swap-%d", i)
		if !a.exists(cand) {
			a.reserve(cand)
			return cand
		}
	}
}

func isStagingTempRelPath(relPath string) bool {
	if relPath == "" {
		return false
	}
	for _, seg := range strings.Split(relPath, "/") {
		if pathutil.IsStagingTempName(seg) {
			return true
		}
	}
	return false
}

// resolveRemoteCaseCollisions detects remote entries sharing a NormKey on a case-insensitive
// local filesystem, electing one canonical entry and handling secondary colliding entries.
func resolveRemoteCaseCollisions(
	mode string,
	policy string,
	caseInsensitiveFS bool,
	base []state.Entry,
	local []watcher.LocalEntry,
	remote []backend.RemoteEntry,
	pending *pendingConflictIndex,
	alloc *conflictNameAllocator,
) (kept []backend.RemoteEntry, actions []Action, collidedExact map[string]bool, collidedDirs map[string]bool) {
	collidedExact = make(map[string]bool)
	collidedDirs = make(map[string]bool)
	if !caseInsensitiveFS {
		return remote, nil, collidedExact, collidedDirs
	}

	baseExactEntry := make(map[string]state.Entry, len(base))
	for _, b := range base {
		baseExactEntry[b.RelPath] = b
	}
	localExact := make(map[string]bool, len(local))
	for _, l := range local {
		localExact[l.RelPath] = true
	}

	// Process shallower paths before deeper ones so directory case collisions prune descendants first.
	ordered := slices.Clone(remote)
	slices.SortFunc(ordered, func(a, b backend.RemoteEntry) int {
		da := pathDepth(a.RelPath)
		db := pathDepth(b.RelPath)
		if da != db {
			return da - db
		}
		return strings.Compare(a.RelPath, b.RelPath)
	})

	byNorm := make(map[string][]backend.RemoteEntry)
	normOrder := make([]string, 0)
	for _, r := range ordered {
		if isUnderDirSet(r.RelPath, collidedDirs) {
			collidedExact[r.RelPath] = true
			continue
		}
		if _, exists := byNorm[r.NormKey]; !exists {
			normOrder = append(normOrder, r.NormKey)
		}
		byNorm[r.NormKey] = append(byNorm[r.NormKey], r)
	}

	slices.Sort(normOrder)
	kept = make([]backend.RemoteEntry, 0, len(ordered))
	for _, nk := range normOrder {
		group := byNorm[nk]
		if len(group) == 1 {
			r := group[0]
			if isUnderDirSet(r.RelPath, collidedDirs) {
				collidedExact[r.RelPath] = true
				continue
			}
			kept = append(kept, r)
			continue
		}

		// Elect canonical primary: prefer exact canonical Base match, then exact Local match, then lexicographical RelPath.
		slices.SortFunc(group, func(a, b backend.RemoteEntry) int {
			pa := collisionPriority(a.RelPath, baseExactEntry, localExact)
			pb := collisionPriority(b.RelPath, baseExactEntry, localExact)
			if pa != pb {
				return pa - pb
			}
			return strings.Compare(a.RelPath, b.RelPath)
		})

		primary := group[0]
		if isUnderDirSet(primary.RelPath, collidedDirs) {
			for _, g := range group {
				collidedExact[g.RelPath] = true
			}
			continue
		}
		kept = append(kept, primary)

		for _, sec := range group[1:] {
			collidedExact[sec.RelPath] = true
			if sec.IsDir {
				collidedDirs[sec.RelPath] = true
			}
			if isUnderDirSet(sec.RelPath, collidedDirs) {
				continue
			}
			// In backup mode, remote-only extra casings are left untouched on remote without downloading or conflicting.
			if mode == state.ModeBackup {
				continue
			}
			if pending.hasPending(sec.RelPath, false) || pending.hasPendingAncestor(sec.RelPath, false) {
				continue
			}
			if mode == state.ModeDownload {
				if b, ok := baseExactEntry[sec.RelPath]; ok && strings.HasPrefix(b.SyncState, "case_collision_") && !hasRemoteChanged(b, sec, false) {
					continue
				}
			}
			reason := fmt.Sprintf("case collision with %q on case-insensitive filesystem", primary.RelPath)
			if policy == state.PolicyAutoRename {
				if mode == state.ModeDownload {
					if sec.IsDir {
						actions = append(actions, Action{
							Kind:         MarkSynced,
							RelPath:      sec.RelPath,
							IsDir:        true,
							ConflictKind: ConflictPathCaseCollision,
							Reason:       "case_collision_auto_renamed",
							Remote:       copyRemote(sec),
						})
					} else {
						target := alloc.nextLocalConflictName(sec.RelPath)
						actions = append(actions, Action{
							Kind:          Download,
							RelPath:       sec.RelPath,
							TargetRelPath: target,
							IsDir:         false,
							ConflictKind:  ConflictPathCaseCollision,
							Reason:        reason,
							Remote:        copyRemote(sec),
						})
					}
					continue
				}
				target := alloc.nextLocalConflictName(sec.RelPath)
				actions = append(actions, Action{
					Kind:          AutoRenameLocalConflict,
					RelPath:       sec.RelPath,
					TargetRelPath: target,
					IsDir:         sec.IsDir,
					ConflictKind:  ConflictPathCaseCollision,
					Reason:        reason,
					Remote:        copyRemote(sec),
				})
			} else {
				actions = append(actions, Action{
					Kind:         RecordConflict,
					RelPath:      sec.RelPath,
					IsDir:        sec.IsDir,
					ConflictKind: ConflictPathCaseCollision,
					Reason:       reason,
					Remote:       copyRemote(sec),
				})
			}
		}
	}

	slices.SortFunc(kept, func(a, b backend.RemoteEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return kept, actions, collidedExact, collidedDirs
}

func collisionPriority(relPath string, baseExact map[string]state.Entry, localExact map[string]bool) int {
	if b, ok := baseExact[relPath]; ok && !strings.HasPrefix(b.SyncState, "case_collision_") {
		return 0
	}
	if localExact[relPath] {
		return 1
	}
	if _, ok := baseExact[relPath]; ok {
		return 3
	}
	return 2
}

func isUnderDirSet(relPath string, dirs map[string]bool) bool {
	if len(dirs) == 0 {
		return false
	}
	for i := 0; i < len(relPath); i++ {
		if relPath[i] == '/' && dirs[relPath[:i]] {
			return true
		}
	}
	return false
}

func emitTwoWayConflict(
	relPath string,
	conflictKind string,
	reason string,
	policy string,
	alloc *conflictNameAllocator,
	base *state.Entry,
	local *watcher.LocalEntry,
	remote *backend.RemoteEntry,
) []Action {
	if policy == state.PolicyQueue {
		isDir := (local != nil && local.IsDir) || (remote != nil && remote.IsDir) || (base != nil && base.Kind == state.EntryKindDir)
		return []Action{{
			Kind:         RecordConflict,
			RelPath:      relPath,
			IsDir:        isDir,
			ConflictKind: conflictKind,
			Reason:       reason,
			Local:        local,
			Remote:       remote,
			Base:         base,
		}}
	}

	switch conflictKind {
	case ConflictLocalEditRemoteEdit:
		target := alloc.nextLocalConflictName(relPath)
		localIsDir := local != nil && local.IsDir
		remoteIsDir := remote != nil && remote.IsDir
		acts := []Action{{
			Kind:          AutoRenameLocalConflict,
			RelPath:       relPath,
			TargetRelPath: target,
			IsDir:         localIsDir,
			ConflictKind:  conflictKind,
			Reason:        reason,
			Local:         local,
			Remote:        remote,
			Base:          base,
		}}
		if remote != nil {
			if remoteIsDir {
				acts = append(acts, Action{
					Kind:    MkdirLocal,
					RelPath: relPath,
					IsDir:   true,
					Remote:  remote,
					Base:    base,
				})
			} else {
				acts = append(acts, Action{
					Kind:    Download,
					RelPath: relPath,
					Remote:  remote,
					Base:    base,
				})
			}
		}
		return acts

	case ConflictLocalEditRemoteDelete:
		target := alloc.nextLocalConflictName(relPath)
		localIsDir := local != nil && local.IsDir
		return []Action{{
			Kind:          AutoRenameLocalConflict,
			RelPath:       relPath,
			TargetRelPath: target,
			IsDir:         localIsDir,
			ConflictKind:  conflictKind,
			Reason:        reason,
			Local:         local,
			Base:          base,
		}}

	case ConflictLocalDeleteRemoteEdit:
		if remote == nil {
			return nil
		}
		if remote.IsDir {
			return []Action{{
				Kind:    MkdirLocal,
				RelPath: relPath,
				IsDir:   true,
				Remote:  remote,
				Base:    base,
			}}
		}
		return []Action{{
			Kind:    Download,
			RelPath: relPath,
			Remote:  remote,
			Base:    base,
		}}

	default:
		return nil
	}
}

// emitDownloadConflict shares two-way local-copy conflict generation; executor suppresses
// remote upload of conflict copies when mapping mode is download.
func emitDownloadConflict(
	relPath string,
	conflictKind string,
	reason string,
	policy string,
	alloc *conflictNameAllocator,
	base *state.Entry,
	local *watcher.LocalEntry,
	remote *backend.RemoteEntry,
) []Action {
	return emitTwoWayConflict(relPath, conflictKind, reason, policy, alloc, base, local, remote)
}

func emitBackupConflict(
	relPath string,
	conflictKind string,
	reason string,
	policy string,
	alloc *conflictNameAllocator,
	base *state.Entry,
	local *watcher.LocalEntry,
	remote *backend.RemoteEntry,
) []Action {
	if policy == state.PolicyQueue {
		isDir := (local != nil && local.IsDir) || (remote != nil && remote.IsDir) || (base != nil && base.Kind == state.EntryKindDir)
		return []Action{{
			Kind:         RecordConflict,
			RelPath:      relPath,
			IsDir:        isDir,
			ConflictKind: conflictKind,
			Reason:       reason,
			Local:        local,
			Remote:       remote,
			Base:         base,
		}}
	}

	var acts []Action
	if remote != nil {
		target := alloc.nextCloudConflictName(relPath)
		acts = append(acts, Action{
			Kind:          AutoRenameRemoteConflict,
			RelPath:       relPath,
			TargetRelPath: target,
			IsDir:         remote.IsDir,
			ConflictKind:  conflictKind,
			Reason:        reason,
			Local:         local,
			Remote:        remote,
			Base:          base,
		})
	}
	if local != nil {
		if local.IsDir {
			acts = append(acts, Action{
				Kind:    MkdirRemote,
				RelPath: relPath,
				IsDir:   true,
				Local:   local,
				Base:    base,
			})
		} else {
			acts = append(acts, Action{
				Kind:    Upload,
				RelPath: relPath,
				Local:   local,
				Base:    base,
			})
		}
	}
	return acts
}
