package planner

import (
	"fmt"
	"slices"
	"strings"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/ignore"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/state"
	"insync-alt/internal/watcher"
)

// Plan performs a pure, side-effect-free 3-way (Base x Local x Remote) reconciliation
// and returns deterministically ordered actions.
func Plan(in PlanInput) PlanResult {
	now := in.Now.UTC()
	if in.Now.IsZero() {
		now = time.Unix(0, 0).UTC()
	}

	mode := effectiveSyncMode(in.Mapping)
	policy := effectiveConflictPolicy(in)

	rawBase := normalizeBaseEntries(in.Base)
	rawLocal := normalizeLocalEntries(in.Local)
	rawRemote := normalizeRemoteEntries(in.Remote)
	rules := normalizeSelectiveRules(in.SelectiveRules)
	ignoredPaths := normalizePathList(in.IgnoredLocalPaths)
	pending := newPendingConflictIndex(in.PendingConflicts)

	alloc := newConflictNameAllocator(
		in.Hostname,
		now,
		in.CaseInsensitiveFS,
		rawBase,
		rawLocal,
		rawRemote,
		ignoredPaths,
	)

	// Step 1: Filter ignored paths and selective-sync exclusions (enforcing unsync protection).
	selEval := newSelectiveEvaluator(rules, in.Mapping.SelectiveDefault == state.SelectiveDefaultExclude, in.CaseInsensitiveFS)
	var actions []Action

	unsyncActs, excludedLocal, excludedBase := planSelectiveUnsync(
		rawBase, rawLocal, ignoredPaths, in.IgnoreMatcher, selEval, pending, in.CaseInsensitiveFS,
	)
	actions = append(actions, unsyncActs...)

	baseEntries := filterActiveBase(rawBase, in.IgnoreMatcher, selEval, excludedBase)
	localEntries := filterActiveLocal(rawLocal, in.IgnoreMatcher, selEval, excludedLocal)
	remoteEntries := filterActiveRemote(rawRemote, in.IgnoreMatcher, selEval)

	// Step 2: Detect case collisions on case-insensitive local filesystems before path correlation.
	remoteEntries, collisionActs, collidedRemoteExact, _ := resolveRemoteCaseCollisions(
		mode, policy, in.CaseInsensitiveFS, baseEntries, localEntries, remoteEntries, pending, alloc,
	)
	actions = append(actions, collisionActs...)

	// Step 3: Correlate moves/renames by LocalFileID and RemoteID, then match remaining paths.
	reconcileActs := reconcileTrees(
		mode, policy, in.Mapping.BackupDeleteRemote, in.Mapping.DownloadDeleteLocal, in.CaseInsensitiveFS,
		baseEntries, localEntries, remoteEntries, collidedRemoteExact, pending, alloc,
	)
	actions = append(actions, reconcileActs...)

	// Step 4: Topologically order all emitted actions.
	return PlanResult{
		Actions: sortActions(actions),
	}
}

func pathKey(relPath string, caseInsensitive bool) string {
	if caseInsensitive {
		return pathutil.NormKey(relPath)
	}
	return relPath
}

func pathDepth(relPath string) int {
	if relPath == "" {
		return 0
	}
	return strings.Count(relPath, "/") + 1
}

func isStrictAncestor(anc, desc string) bool {
	return len(desc) > len(anc) && strings.HasPrefix(desc, anc+"/")
}

func isSameOrDescendant(root, candidate string) bool {
	return candidate == root || strings.HasPrefix(candidate, root+"/")
}

func toUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}

func copyBase(e state.Entry) *state.Entry {
	cp := e
	return &cp
}

func copyLocal(e watcher.LocalEntry) *watcher.LocalEntry {
	cp := e
	return &cp
}

func copyRemote(e backend.RemoteEntry) *backend.RemoteEntry {
	cp := e
	return &cp
}

func normalizeBaseEntries(in []state.Entry) []state.Entry {
	out := make([]state.Entry, 0, len(in))
	for _, e := range in {
		rel, err := pathutil.NormalizeRelPath(e.RelPath)
		if err != nil {
			continue
		}
		e.RelPath = rel
		e.NormKey = pathutil.NormKey(rel)
		if e.Kind == "" {
			e.Kind = state.EntryKindFile
		}
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b state.Entry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out
}

func normalizeLocalEntries(in []watcher.LocalEntry) []watcher.LocalEntry {
	out := make([]watcher.LocalEntry, 0, len(in))
	for _, e := range in {
		rel, err := pathutil.NormalizeRelPath(e.RelPath)
		if err != nil {
			continue
		}
		e.RelPath = rel
		e.NormKey = pathutil.NormKey(rel)
		if e.IsDir {
			e.Size = 0
		}
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b watcher.LocalEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out
}

func normalizeRemoteEntries(in []backend.RemoteEntry) []backend.RemoteEntry {
	out := make([]backend.RemoteEntry, 0, len(in))
	for _, e := range in {
		rel, err := pathutil.NormalizeRelPath(e.RelPath)
		if err != nil {
			continue
		}
		e.RelPath = rel
		e.NormKey = pathutil.NormKey(rel)
		if e.IsDir {
			e.Size = 0
		}
		out = append(out, e)
	}
	slices.SortFunc(out, func(a, b backend.RemoteEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out
}

func normalizeSelectiveRules(in []state.SelectiveRule) []state.SelectiveRule {
	out := make([]state.SelectiveRule, 0, len(in))
	for _, r := range in {
		rel, err := pathutil.NormalizeRelPath(r.RelPath)
		if err != nil {
			continue
		}
		if r.Rule != state.SelectiveInclude && r.Rule != state.SelectiveExclude {
			continue
		}
		r.RelPath = rel
		r.NormKey = pathutil.NormKey(rel)
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b state.SelectiveRule) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out
}

func normalizePathList(in []string) []string {
	out := make([]string, 0, len(in))
	for _, p := range in {
		rel, err := pathutil.NormalizeRelPath(p)
		if err != nil {
			continue
		}
		out = append(out, rel)
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func isIgnoredPath(matcher *ignore.Matcher, relPath string, isDir bool) bool {
	if relPath == "" {
		return false
	}
	for _, seg := range strings.Split(relPath, "/") {
		if pathutil.IsStagingTempName(seg) {
			return true
		}
	}
	if matcher == nil {
		return false
	}
	for i := 0; i < len(relPath); i++ {
		if relPath[i] == '/' && matcher.ShouldIgnore(relPath[:i], true) {
			return true
		}
	}
	return matcher.ShouldIgnore(relPath, isDir)
}

type selectiveEvaluator struct {
	caseInsensitive bool
	defaultExclude  bool
	rulesByKey      map[string]state.SelectiveRule
	includeKeys     []string
}

func newSelectiveEvaluator(rules []state.SelectiveRule, defaultExclude bool, caseInsensitive bool) *selectiveEvaluator {
	s := &selectiveEvaluator{
		caseInsensitive: caseInsensitive,
		defaultExclude:  defaultExclude,
		rulesByKey:      make(map[string]state.SelectiveRule, len(rules)),
	}
	for _, r := range rules {
		k := pathKey(r.RelPath, caseInsensitive)
		s.rulesByKey[k] = r
		if r.Rule == state.SelectiveInclude {
			s.includeKeys = append(s.includeKeys, k)
		}
	}
	return s
}

func (s *selectiveEvaluator) match(relPath string) (excluded bool, matchedRulePath string) {
	if len(s.rulesByKey) == 0 {
		return s.defaultExclude, ""
	}
	key := pathKey(relPath, s.caseInsensitive)
	if r, ok := s.rulesByKey[key]; ok {
		return r.Rule == state.SelectiveExclude, r.RelPath
	}
	for i := len(key) - 1; i >= 0; i-- {
		if key[i] == '/' {
			if r, ok := s.rulesByKey[key[:i]]; ok {
				return r.Rule == state.SelectiveExclude, r.RelPath
			}
		}
	}
	return s.defaultExclude, ""
}

func (s *selectiveEvaluator) hasIncludedDescendant(relPath string) bool {
	if len(s.includeKeys) == 0 {
		return false
	}
	prefix := pathKey(relPath, s.caseInsensitive) + "/"
	for _, ik := range s.includeKeys {
		if strings.HasPrefix(ik, prefix) {
			return true
		}
	}
	return false
}

// isExcludedLeaf reports whether relPath itself (or its nearest rule) is excluded AND
// does not need to remain as an ancestor container for an included descendant rule.
func (s *selectiveEvaluator) isExcluded(relPath string, isDir bool) (bool, string) {
	excl, rulePath := s.match(relPath)
	if !excl {
		return false, ""
	}
	if isDir && s.hasIncludedDescendant(relPath) {
		return false, ""
	}
	return true, rulePath
}

func planSelectiveUnsync(
	base []state.Entry,
	local []watcher.LocalEntry,
	ignoredLocalPaths []string,
	matcher *ignore.Matcher,
	sel *selectiveEvaluator,
	pending *pendingConflictIndex,
	caseInsensitive bool,
) (actions []Action, handledLocal map[string]bool, handledBase map[string]bool) {
	handledLocal = make(map[string]bool)
	handledBase = make(map[string]bool)
	if len(sel.rulesByKey) == 0 && !sel.defaultExclude {
		return nil, handledLocal, handledBase
	}

	localByKey := make(map[string]watcher.LocalEntry, len(local))
	for _, l := range local {
		localByKey[pathKey(l.RelPath, caseInsensitive)] = l
	}
	baseByKey := make(map[string]state.Entry, len(base))
	for _, b := range base {
		k := pathKey(b.RelPath, caseInsensitive)
		if existing, exists := baseByKey[k]; exists && !isBasePreferredForKey(b, existing, k, localByKey, nil) {
			continue
		}
		baseByKey[k] = b
	}

	// Determine the highest excluded root folder/file for any excluded path.
	unsyncRootFor := func(relPath string, rulePath string) string {
		// Walk down from rulePath toward relPath, stopping at the shallowest excluded dir
		// that has no included descendants.
		if rulePath != "" && !sel.hasIncludedDescendant(rulePath) {
			return rulePath
		}
		parts := strings.Split(relPath, "/")
		for i := 1; i <= len(parts); i++ {
			cand := strings.Join(parts[:i], "/")
			excl, _ := sel.match(cand)
			if !excl {
				continue
			}
			isDir := i < len(parts)
			if !isDir {
				if l, ok := localByKey[pathKey(cand, caseInsensitive)]; ok {
					isDir = l.IsDir
				} else if b, ok := baseByKey[pathKey(cand, caseInsensitive)]; ok {
					isDir = b.Kind == state.EntryKindDir
				}
			}
			if isDir && sel.hasIncludedDescendant(cand) {
				continue
			}
			return cand
		}
		return relPath
	}

	hasBaseUnderRoot := func(root string) bool {
		rk := pathKey(root, caseInsensitive)
		if _, ok := baseByKey[rk]; ok {
			return true
		}
		prefix := rk + "/"
		for k := range baseByKey {
			if strings.HasPrefix(k, prefix) {
				return true
			}
		}
		return false
	}

	protectedReasons := make(map[string]string)
	markProtected := func(relPath, rulePath, reason string) {
		root := unsyncRootFor(relPath, rulePath)
		rootKey := pathKey(root, caseInsensitive)
		if _, exists := protectedReasons[rootKey]; !exists {
			protectedReasons[rootKey] = reason
		}
	}

	isUnprotectedDefaultExclusion := func(relPath, rulePath string) bool {
		return rulePath == "" && !hasBaseUnderRoot(unsyncRootFor(relPath, rulePath))
	}

	// Inspect all IgnoredLocalPaths falling under an excluded rule.
	for _, ip := range ignoredLocalPaths {
		if excl, rulePath := sel.isExcluded(ip, false); excl && !isUnprotectedDefaultExclusion(ip, rulePath) {
			markProtected(ip, rulePath, fmt.Sprintf("excluded folder contains ignored local file %q", ip))
		}
	}

	// Inspect all Local entries falling under an excluded rule.
	var excludedLocalEntries []watcher.LocalEntry
	for _, l := range local {
		excl, rulePath := sel.isExcluded(l.RelPath, l.IsDir)
		if !excl {
			continue
		}
		handledLocal[l.RelPath] = true
		if isUnprotectedDefaultExclusion(l.RelPath, rulePath) {
			continue
		}
		if isIgnoredPath(matcher, l.RelPath, l.IsDir) {
			markProtected(l.RelPath, rulePath, fmt.Sprintf("excluded folder contains ignored local file %q", l.RelPath))
			continue
		}
		excludedLocalEntries = append(excludedLocalEntries, l)

		if pending.hasPending(l.RelPath, caseInsensitive) {
			markProtected(l.RelPath, rulePath, fmt.Sprintf("excluded path %q has unresolved conflict", l.RelPath))
			continue
		}
		b, inBase := baseByKey[pathKey(l.RelPath, caseInsensitive)]
		if !inBase {
			markProtected(l.RelPath, rulePath, fmt.Sprintf("excluded folder contains un-uploaded local entry %q", l.RelPath))
			continue
		}
		if l.IsDir != (b.Kind == state.EntryKindDir) || (!l.IsDir && hasLocalChanged(b, l)) {
			markProtected(l.RelPath, rulePath, fmt.Sprintf("excluded folder contains un-uploaded local modification %q", l.RelPath))
			continue
		}
	}

	// Check pending conflicts under excluded roots even if local entry is missing/changed.
	for _, c := range pending.exact {
		if excl, rulePath := sel.isExcluded(c.RelPath, false); excl && !isUnprotectedDefaultExclusion(c.RelPath, rulePath) {
			markProtected(c.RelPath, rulePath, fmt.Sprintf("excluded path %q has unresolved conflict", c.RelPath))
		}
	}

	// Emit SkipUnsyncProtected once per protected root that has synced Base or Local presence.
	protectedRootsSorted := make([]string, 0, len(protectedReasons))
	for rk := range protectedReasons {
		protectedRootsSorted = append(protectedRootsSorted, rk)
	}
	slices.Sort(protectedRootsSorted)

	emittedRoots := make(map[string]bool)
	for _, rk := range protectedRootsSorted {
		// Determine canonical display RelPath for root.
		var rootRel string
		var localPtr *watcher.LocalEntry
		var basePtr *state.Entry
		isDir := true
		if l, ok := localByKey[rk]; ok {
			rootRel = l.RelPath
			isDir = l.IsDir
			localPtr = copyLocal(l)
		}
		if b, ok := baseByKey[rk]; ok {
			if rootRel == "" {
				rootRel = b.RelPath
				isDir = b.Kind == state.EntryKindDir
			}
			basePtr = copyBase(b)
		}
		if rootRel == "" {
			// Check if any rule matches rk directly.
			if r, ok := sel.rulesByKey[rk]; ok {
				rootRel = r.RelPath
			}
		}
		if rootRel == "" || (!hasBaseUnderRoot(rootRel) && localPtr == nil) {
			continue
		}
		emittedRoots[rk] = true
		actions = append(actions, Action{
			Kind:    SkipUnsyncProtected,
			RelPath: rootRel,
			IsDir:   isDir,
			Reason:  protectedReasons[rk],
			Local:   localPtr,
			Base:    basePtr,
		})
	}

	isUnderProtectedRoot := func(relPath string) bool {
		k := pathKey(relPath, caseInsensitive)
		if emittedRoots[k] {
			return true
		}
		for i := 0; i < len(k); i++ {
			if k[i] == '/' && emittedRoots[k[:i]] {
				return true
			}
		}
		return false
	}

	// DeleteLocal only for clean synced excluded local entries NOT under any protected root.
	for _, l := range excludedLocalEntries {
		if isUnderProtectedRoot(l.RelPath) {
			continue
		}
		b, ok := baseByKey[pathKey(l.RelPath, caseInsensitive)]
		if !ok {
			continue
		}
		handledBase[b.RelPath] = true
		actions = append(actions, Action{
			Kind:    DeleteLocal,
			RelPath: l.RelPath,
			IsDir:   l.IsDir,
			Reason:  "excluded by selective sync",
			Local:   copyLocal(l),
			Base:    copyBase(b),
		})
	}

	// Clean up stale Base entries under excluded paths that are already absent locally and unprotected.
	for _, b := range base {
		excl, _ := sel.isExcluded(b.RelPath, b.Kind == state.EntryKindDir)
		if !excl {
			continue
		}
		handledBase[b.RelPath] = true
		if isUnderProtectedRoot(b.RelPath) {
			continue
		}
		k := pathKey(b.RelPath, caseInsensitive)
		_, existsLocal := localByKey[k]
		if !existsLocal || (isCaseCollisionBase(b) && baseByKey[k].RelPath != b.RelPath) {
			actions = append(actions, Action{
				Kind:    MarkSynced,
				RelPath: b.RelPath,
				IsDir:   b.Kind == state.EntryKindDir,
				Reason:  "excluded by selective sync (already absent locally)",
				Base:    copyBase(b),
			})
		}
	}

	return actions, handledLocal, handledBase
}

func filterActiveBase(base []state.Entry, matcher *ignore.Matcher, sel *selectiveEvaluator, excluded map[string]bool) []state.Entry {
	out := make([]state.Entry, 0, len(base))
	for _, b := range base {
		if excluded[b.RelPath] {
			continue
		}
		if isIgnoredPath(matcher, b.RelPath, b.Kind == state.EntryKindDir) {
			continue
		}
		if excl, _ := sel.isExcluded(b.RelPath, b.Kind == state.EntryKindDir); excl {
			continue
		}
		out = append(out, b)
	}
	return out
}

func filterActiveLocal(local []watcher.LocalEntry, matcher *ignore.Matcher, sel *selectiveEvaluator, excluded map[string]bool) []watcher.LocalEntry {
	out := make([]watcher.LocalEntry, 0, len(local))
	for _, l := range local {
		if excluded[l.RelPath] {
			continue
		}
		if isIgnoredPath(matcher, l.RelPath, l.IsDir) {
			continue
		}
		if excl, _ := sel.isExcluded(l.RelPath, l.IsDir); excl {
			continue
		}
		out = append(out, l)
	}
	return out
}

func filterActiveRemote(remote []backend.RemoteEntry, matcher *ignore.Matcher, sel *selectiveEvaluator) []backend.RemoteEntry {
	out := make([]backend.RemoteEntry, 0, len(remote))
	for _, r := range remote {
		if isIgnoredPath(matcher, r.RelPath, r.IsDir) {
			continue
		}
		if excl, _ := sel.isExcluded(r.RelPath, r.IsDir); excl {
			continue
		}
		out = append(out, r)
	}
	return out
}

func hasLocalChanged(base state.Entry, local watcher.LocalEntry) bool {
	if base.Kind != state.EntryKindFile || local.IsDir {
		return base.Kind != state.EntryKindDir || !local.IsDir
	}
	if local.ContentHash != "" && base.ContentHash != "" {
		return local.ContentHash != base.ContentHash || local.Size != base.Size
	}
	if local.Size != base.Size {
		return true
	}
	if toUnixNano(local.ModTime) != base.LocalMtimeNS {
		return true
	}
	if local.LocalFileID != "" && base.LocalFileID != "" && local.LocalFileID != base.LocalFileID {
		return true
	}
	return false
}

func hasRemoteChanged(base state.Entry, remote backend.RemoteEntry, moved bool) bool {
	if base.Kind != state.EntryKindFile || remote.IsDir {
		return base.Kind != state.EntryKindDir || !remote.IsDir
	}
	if remote.ContentHash != "" && base.ContentHash != "" {
		return remote.ContentHash != base.ContentHash || remote.Size != base.Size
	}
	if remote.Size != base.Size {
		return true
	}
	if toUnixNano(remote.ModTime) != base.RemoteMtimeNS {
		return true
	}
	// Server-side Move bumps ETag in MockDrive/cloud drives without changing bytes.
	if !moved && remote.ETag != "" && base.RemoteETag != "" && remote.ETag != base.RemoteETag {
		return true
	}
	if !moved && remote.RemoteID != "" && base.RemoteID != "" && remote.RemoteID != base.RemoteID {
		return true
	}
	return false
}

func sameFileContent(local watcher.LocalEntry, remote backend.RemoteEntry) bool {
	if local.IsDir || remote.IsDir {
		return false
	}
	return local.ContentHash != "" &&
		remote.ContentHash != "" &&
		local.ContentHash == remote.ContentHash &&
		local.Size == remote.Size
}

func needsBaseMetadataRefresh(base state.Entry, local watcher.LocalEntry, remote backend.RemoteEntry) bool {
	if base.SyncState != "" && base.SyncState != "synced" {
		return true
	}
	if local.LocalFileID != "" && base.LocalFileID != local.LocalFileID {
		return true
	}
	if remote.RemoteID != "" && base.RemoteID != remote.RemoteID {
		return true
	}
	if local.ContentHash != "" && base.ContentHash == "" {
		return true
	}
	if remote.ContentHash != "" && base.ContentHash == "" {
		return true
	}
	return false
}

type pendingMoveEntry struct {
	kind    ActionKind
	fromRel string
	toRel   string
	isDir   bool
	base    state.Entry
	local   watcher.LocalEntry
	remote  backend.RemoteEntry
	lc      bool
	rc      bool
}

func isCaseCollisionBase(b state.Entry) bool {
	return strings.HasPrefix(b.SyncState, "case_collision_")
}

func isBasePreferredForKey(
	cand state.Entry,
	existing state.Entry,
	key string,
	localByKey map[string]watcher.LocalEntry,
	remoteByKey map[string]backend.RemoteEntry,
) bool {
	candCC := isCaseCollisionBase(cand)
	existCC := isCaseCollisionBase(existing)
	if candCC != existCC {
		return !candCC
	}
	if l, ok := localByKey[key]; ok {
		candMatchesLocal := cand.RelPath == l.RelPath
		existMatchesLocal := existing.RelPath == l.RelPath
		if candMatchesLocal != existMatchesLocal {
			return candMatchesLocal
		}
	}
	if r, ok := remoteByKey[key]; ok {
		candMatchesRemote := cand.RelPath == r.RelPath
		existMatchesRemote := existing.RelPath == r.RelPath
		if candMatchesRemote != existMatchesRemote {
			return candMatchesRemote
		}
	}
	return false
}

func reconcileTrees(
	mode string,
	policy string,
	backupDeleteRemote bool,
	downloadDeleteLocal bool,
	caseInsensitiveFS bool,
	base []state.Entry,
	local []watcher.LocalEntry,
	remote []backend.RemoteEntry,
	collidedRemoteExact map[string]bool,
	pending *pendingConflictIndex,
	alloc *conflictNameAllocator,
) []Action {
	localByKey := make(map[string]watcher.LocalEntry, len(local))
	for _, l := range local {
		localByKey[pathKey(l.RelPath, caseInsensitiveFS)] = l
	}
	remoteByKey := make(map[string]backend.RemoteEntry, len(remote))
	for _, r := range remote {
		remoteByKey[pathKey(r.RelPath, caseInsensitiveFS)] = r
	}
	baseByKey := make(map[string]state.Entry, len(base))
	for _, b := range base {
		k := pathKey(b.RelPath, caseInsensitiveFS)
		if existing, exists := baseByKey[k]; exists && !isBasePreferredForKey(b, existing, k, localByKey, remoteByKey) {
			continue
		}
		baseByKey[k] = b
	}

	// Build unique ID maps for move correlation.
	localIDCounts := make(map[string]int, len(local))
	localByID := make(map[string]watcher.LocalEntry, len(local))
	for _, l := range local {
		if l.LocalFileID == "" {
			continue
		}
		localIDCounts[l.LocalFileID]++
		localByID[l.LocalFileID] = l
	}
	for id, cnt := range localIDCounts {
		if cnt != 1 {
			delete(localByID, id)
		}
	}

	remoteIDCounts := make(map[string]int, len(remote))
	remoteByID := make(map[string]backend.RemoteEntry, len(remote))
	for _, r := range remote {
		if r.RemoteID == "" {
			continue
		}
		remoteIDCounts[r.RemoteID]++
		remoteByID[r.RemoteID] = r
	}
	for id, cnt := range remoteIDCounts {
		if cnt != 1 {
			delete(remoteByID, id)
		}
	}

	baseLocalIDCounts := make(map[string]int, len(base))
	baseByLocalID := make(map[string]state.Entry, len(base))
	baseRemoteIDCounts := make(map[string]int, len(base))
	baseByRemoteID := make(map[string]state.Entry, len(base))
	for _, b := range base {
		if b.LocalFileID != "" {
			baseLocalIDCounts[b.LocalFileID]++
			baseByLocalID[b.LocalFileID] = b
		}
		if b.RemoteID != "" {
			baseRemoteIDCounts[b.RemoteID]++
			baseByRemoteID[b.RemoteID] = b
		}
	}
	for id, cnt := range baseLocalIDCounts {
		if cnt != 1 {
			delete(baseByLocalID, id)
		}
	}
	for id, cnt := range baseRemoteIDCounts {
		if cnt != 1 {
			delete(baseByRemoteID, id)
		}
	}

	consumedBase := make(map[string]bool)
	consumedLocal := make(map[string]bool)
	consumedRemote := make(map[string]bool)
	// freedRemote / freedLocal record paths that are genuinely vacated by a planned move, delete,
	// or non-colliding rename—never paths skipped on pending conflicts or held in RecordConflict.
	freedRemote := make(map[string]bool)
	freedLocal := make(map[string]bool)

	var actions []Action
	survivingLocal := make(map[string]bool)
	survivingRemote := make(map[string]bool)

	// Precompute which Base entries stayed at their exact path with matching IDs.
	isLocalMovedFromBase := func(b state.Entry) (watcher.LocalEntry, bool) {
		if mode == state.ModeDownload || isCaseCollisionBase(b) || b.LocalFileID == "" {
			return watcher.LocalEntry{}, false
		}
		l, ok := localByID[b.LocalFileID]
		if !ok || l.IsDir != (b.Kind == state.EntryKindDir) {
			return watcher.LocalEntry{}, false
		}
		if l.RelPath == b.RelPath {
			return watcher.LocalEntry{}, false
		}
		// Ensure destination path doesn't belong to a different Base entry still holding that ID.
		if otherB, hasOther := baseByKey[pathKey(l.RelPath, caseInsensitiveFS)]; hasOther && otherB.RelPath != b.RelPath {
			if otherB.LocalFileID == l.LocalFileID {
				return watcher.LocalEntry{}, false
			}
		}
		return l, true
	}

	isRemoteMovedFromBase := func(b state.Entry) (backend.RemoteEntry, bool) {
		if mode == state.ModeBackup || isCaseCollisionBase(b) || b.RemoteID == "" {
			return backend.RemoteEntry{}, false
		}
		r, ok := remoteByID[b.RemoteID]
		if !ok || r.IsDir != (b.Kind == state.EntryKindDir) {
			return backend.RemoteEntry{}, false
		}
		if r.RelPath == b.RelPath {
			return backend.RemoteEntry{}, false
		}
		if otherB, hasOther := baseByKey[pathKey(r.RelPath, caseInsensitiveFS)]; hasOther && otherB.RelPath != b.RelPath {
			if otherB.RemoteID == r.RemoteID {
				return backend.RemoteEntry{}, false
			}
		}
		return r, true
	}

	// Track directory moves (shallowest first) so descendants don't emit duplicate child moves.
	type dirMoveMapping struct {
		fromRel string
		toRel   string
	}
	var remoteDirMoves []dirMoveMapping
	var localDirMoves []dirMoveMapping

	baseByDepth := slices.Clone(base)
	slices.SortFunc(baseByDepth, func(a, b state.Entry) int {
		da := pathDepth(a.RelPath)
		db := pathDepth(b.RelPath)
		if da != db {
			return da - db
		}
		return strings.Compare(a.RelPath, b.RelPath)
	})

	isUnderDirMoves := func(relPath string, moves []dirMoveMapping) (string, bool) {
		bestLen := -1
		bestTarget := ""
		for _, m := range moves {
			if isStrictAncestor(m.fromRel, relPath) && len(m.fromRel) > bestLen {
				suffix := strings.TrimPrefix(relPath, m.fromRel+"/")
				bestLen = len(m.fromRel)
				bestTarget = m.toRel + "/" + suffix
			}
		}
		return bestTarget, bestLen >= 0
	}

	type dirMoveCand struct {
		base    state.Entry
		fromRel string
		toRel   string
		local   watcher.LocalEntry
		remote  backend.RemoteEntry
	}

	remoteCandByKey := make(map[string]*dirMoveCand)
	localCandByKey := make(map[string]*dirMoveCand)

	for _, b := range baseByDepth {
		if b.Kind != state.EntryKindDir || consumedBase[b.RelPath] {
			continue
		}
		lMoved, hasLM := isLocalMovedFromBase(b)
		rMoved, hasRM := isRemoteMovedFromBase(b)
		if hasLM && !hasRM {
			if pending.hasPending(b.RelPath, caseInsensitiveFS) || pending.hasPending(lMoved.RelPath, caseInsensitiveFS) {
				continue
			}
			rAtOld, hasROld := remoteByKey[pathKey(b.RelPath, caseInsensitiveFS)]
			if !hasROld || rAtOld.RemoteID != b.RemoteID {
				continue
			}
			remoteCandByKey[pathKey(b.RelPath, caseInsensitiveFS)] = &dirMoveCand{
				base:    b,
				fromRel: rAtOld.RelPath,
				toRel:   lMoved.RelPath,
				local:   lMoved,
				remote:  rAtOld,
			}
		} else if hasRM && !hasLM {
			if pending.hasPending(b.RelPath, caseInsensitiveFS) || pending.hasPending(rMoved.RelPath, caseInsensitiveFS) {
				continue
			}
			lAtOld, hasLOld := localByKey[pathKey(b.RelPath, caseInsensitiveFS)]
			if !hasLOld || lAtOld.LocalFileID != b.LocalFileID {
				continue
			}
			localCandByKey[pathKey(b.RelPath, caseInsensitiveFS)] = &dirMoveCand{
				base:    b,
				fromRel: lAtOld.RelPath,
				toRel:   rMoved.RelPath,
				local:   lAtOld,
				remote:  rMoved,
			}
		}
	}

	// Iteratively prune Step 3a directory move candidates whose destinations are occupied and not
	// transitively freed by another active non-deferred Step 3a move.
	pruneDirCands := func(cands map[string]*dirMoveCand, isRemoteSide bool) (deferred map[string]bool, sameAsParent map[string]bool) {
		for {
			changed := false
			deferred = make(map[string]bool)
			sameAsParent = make(map[string]bool)
			for k, c := range cands {
				bestLen := -1
				bestMapped := ""
				for _, anc := range cands {
					if isStrictAncestor(anc.fromRel, c.fromRel) && len(anc.fromRel) > bestLen {
						bestLen = len(anc.fromRel)
						bestMapped = anc.toRel + "/" + strings.TrimPrefix(c.fromRel, anc.fromRel+"/")
					}
				}
				if bestLen >= 0 {
					deferred[k] = true
					if bestMapped == c.toRel {
						sameAsParent[k] = true
					}
				}
			}

			for k, c := range cands {
				if deferred[k] {
					continue
				}
				var destRel string
				var destOccupied bool
				var destConsumed bool
				if isRemoteSide {
					if rDest, ok := remoteByKey[pathKey(c.toRel, caseInsensitiveFS)]; ok {
						destRel = rDest.RelPath
						destOccupied = true
						destConsumed = freedRemote[rDest.RelPath]
					}
				} else {
					if lDest, ok := localByKey[pathKey(c.toRel, caseInsensitiveFS)]; ok {
						destRel = lDest.RelPath
						destOccupied = true
						destConsumed = freedLocal[lDest.RelPath]
					}
				}
				if !destOccupied || destRel == c.fromRel || destConsumed {
					continue
				}
				destKey := pathKey(destRel, caseInsensitiveFS)
				if _, ok := cands[destKey]; ok && !deferred[destKey] {
					continue
				}
				delete(cands, k)
				changed = true
			}
			if !changed {
				break
			}
		}
		return deferred, sameAsParent
	}

	remoteDeferred, remoteSameAsParent := pruneDirCands(remoteCandByKey, true)
	localDeferred, localSameAsParent := pruneDirCands(localCandByKey, false)

	var dirMoves []pendingMoveEntry

	// Step 3a: Finalize surviving top-level directory moves in deterministic depth-first order.
	for _, b := range baseByDepth {
		if b.Kind != state.EntryKindDir || consumedBase[b.RelPath] {
			continue
		}
		k := pathKey(b.RelPath, caseInsensitiveFS)
		if c, ok := remoteCandByKey[k]; ok {
			if remoteSameAsParent[k] {
				consumedBase[c.base.RelPath] = true
				consumedLocal[c.toRel] = true
				consumedRemote[c.fromRel] = true
				freedRemote[c.fromRel] = true
				survivingLocal[c.toRel] = true
				survivingRemote[c.toRel] = true
				continue
			}
			if remoteDeferred[k] {
				continue
			}
			consumedBase[c.base.RelPath] = true
			consumedLocal[c.toRel] = true
			consumedRemote[c.fromRel] = true
			freedRemote[c.fromRel] = true
			survivingLocal[c.toRel] = true
			survivingRemote[c.toRel] = true

			remoteDirMoves = append(remoteDirMoves, dirMoveMapping{fromRel: c.fromRel, toRel: c.toRel})
			dirMoves = append(dirMoves, pendingMoveEntry{
				kind:    MoveRemote,
				fromRel: c.fromRel,
				toRel:   c.toRel,
				isDir:   true,
				base:    c.base,
				local:   c.local,
				remote:  c.remote,
			})
			continue
		}
		if c, ok := localCandByKey[k]; ok {
			if localSameAsParent[k] {
				consumedBase[c.base.RelPath] = true
				consumedLocal[c.fromRel] = true
				consumedRemote[c.toRel] = true
				freedLocal[c.fromRel] = true
				survivingLocal[c.toRel] = true
				survivingRemote[c.toRel] = true
				continue
			}
			if localDeferred[k] {
				continue
			}
			consumedBase[c.base.RelPath] = true
			consumedLocal[c.fromRel] = true
			consumedRemote[c.toRel] = true
			freedLocal[c.fromRel] = true
			survivingLocal[c.toRel] = true
			survivingRemote[c.toRel] = true

			localDirMoves = append(localDirMoves, dirMoveMapping{fromRel: c.fromRel, toRel: c.toRel})
			dirMoves = append(dirMoves, pendingMoveEntry{
				kind:    MoveLocal,
				fromRel: c.fromRel,
				toRel:   c.toRel,
				isDir:   true,
				base:    c.base,
				local:   c.local,
				remote:  c.remote,
			})
		}
	}

	actions = append(actions, resolvePendingMoves(
		dirMoves, mode, policy, pending, alloc, caseInsensitiveFS,
	)...)

	var nestedMoves []pendingMoveEntry

	// Step 3b: Handle descendants of moved directories (including nested dir moves and atomic-save edits).
	for _, b := range baseByDepth {
		if consumedBase[b.RelPath] {
			continue
		}
		mappedRemoteTarget, underRemoteMove := isUnderDirMoves(b.RelPath, remoteDirMoves)
		mappedLocalTarget, underLocalMove := isUnderDirMoves(b.RelPath, localDirMoves)
		if !underRemoteMove && !underLocalMove {
			continue
		}

		if underRemoteMove {
			rAtOld, hasROld := remoteByKey[pathKey(b.RelPath, caseInsensitiveFS)]
			lAtNew, hasLNew := localByKey[pathKey(mappedRemoteTarget, caseInsensitiveFS)]
			localMatchesChild := hasLNew && !consumedLocal[lAtNew.RelPath] && lAtNew.IsDir == (b.Kind == state.EntryKindDir)
			if localMatchesChild && b.LocalFileID != "" && lAtNew.LocalFileID != b.LocalFileID {
				if b.Kind != state.EntryKindFile {
					localMatchesChild = false
				} else if _, oldMovedElsewhere := localByID[b.LocalFileID]; oldMovedElsewhere {
					localMatchesChild = false
				} else if otherB, boundOther := baseByLocalID[lAtNew.LocalFileID]; boundOther && otherB.RelPath != b.RelPath {
					localMatchesChild = false
				}
			}

			if !hasROld {
				// Remote deleted child before/while local moved parent dir.
				if localMatchesChild {
					consumedBase[b.RelPath] = true
					consumedLocal[lAtNew.RelPath] = true
					if pending.hasPending(b.RelPath, caseInsensitiveFS) || pending.hasPending(lAtNew.RelPath, caseInsensitiveFS) {
						survivingLocal[lAtNew.RelPath] = true
						continue
					}
					if mode == state.ModeBackup {
						survivingLocal[lAtNew.RelPath] = true
						survivingRemote[lAtNew.RelPath] = true
						if lAtNew.IsDir {
							actions = append(actions, Action{Kind: MkdirRemote, RelPath: lAtNew.RelPath, IsDir: true, Local: copyLocal(lAtNew), Base: copyBase(b)})
						} else {
							actions = append(actions, Action{Kind: Upload, RelPath: lAtNew.RelPath, Local: copyLocal(lAtNew), Base: copyBase(b)})
						}
					} else if lAtNew.IsDir || !hasLocalChanged(b, lAtNew) {
						actions = append(actions, Action{Kind: DeleteLocal, RelPath: lAtNew.RelPath, IsDir: lAtNew.IsDir, Local: copyLocal(lAtNew), Base: copyBase(b)})
					} else {
						survivingLocal[lAtNew.RelPath] = true
						actions = append(actions, emitTwoWayConflict(
							lAtNew.RelPath, ConflictLocalEditRemoteDelete,
							"local modified file inside moved directory while remote deleted original",
							policy, alloc, copyBase(b), copyLocal(lAtNew), nil,
						)...)
					}
				}
				continue
			}

			if localMatchesChild {
				consumedBase[b.RelPath] = true
				consumedLocal[lAtNew.RelPath] = true
				consumedRemote[rAtOld.RelPath] = true
				freedRemote[rAtOld.RelPath] = true
				survivingLocal[lAtNew.RelPath] = true
				survivingRemote[lAtNew.RelPath] = true

				if b.Kind == state.EntryKindFile {
					lc := hasLocalChanged(b, lAtNew)
					rc := hasRemoteChanged(b, rAtOld, false)
					postMoveActs := planMatchedFileDiff(
						mode, policy, lAtNew.RelPath, b, lAtNew, rAtOld, lc, rc, pending, alloc, caseInsensitiveFS,
					)
					actions = append(actions, postMoveActs...)
				}
				continue
			}

			// Local moved this child elsewhere (e.g. nested dir a/b -> x/y or out of moved parent).
			if lMoved, ok := isLocalMovedFromBase(b); ok && !consumedLocal[lMoved.RelPath] {
				if pending.hasPending(b.RelPath, caseInsensitiveFS) || pending.hasPending(lMoved.RelPath, caseInsensitiveFS) {
					continue
				}
				rDest, destOccupied := remoteByKey[pathKey(lMoved.RelPath, caseInsensitiveFS)]
				destFree := !destOccupied || freedRemote[rDest.RelPath] || isRemoteDestFreed(rDest, mode, backupDeleteRemote, baseByKey, localByKey, remoteByKey, freedRemote, pending, caseInsensitiveFS, isLocalMovedFromBase, isRemoteMovedFromBase)
				if destFree {
					consumedBase[b.RelPath] = true
					consumedLocal[lMoved.RelPath] = true
					consumedRemote[rAtOld.RelPath] = true
					freedRemote[rAtOld.RelPath] = true
					freedRemote[mappedRemoteTarget] = true
					survivingLocal[lMoved.RelPath] = true
					survivingRemote[lMoved.RelPath] = true

					if lMoved.IsDir {
						remoteDirMoves = append(remoteDirMoves, dirMoveMapping{fromRel: b.RelPath, toRel: lMoved.RelPath})
					}
					nestedMoves = append(nestedMoves, pendingMoveEntry{
						kind:    MoveRemote,
						fromRel: mappedRemoteTarget,
						toRel:   lMoved.RelPath,
						isDir:   lMoved.IsDir,
						base:    b,
						local:   lMoved,
						remote:  rAtOld,
						lc:      !lMoved.IsDir && hasLocalChanged(b, lMoved),
						rc:      !lMoved.IsDir && hasRemoteChanged(b, rAtOld, false),
					})
					continue
				}
			}
		}

		if underLocalMove {
			lAtOld, hasLOld := localByKey[pathKey(b.RelPath, caseInsensitiveFS)]
			rAtNew, hasRNew := remoteByKey[pathKey(mappedLocalTarget, caseInsensitiveFS)]
			remoteMatchesChild := hasRNew && !consumedRemote[rAtNew.RelPath] && rAtNew.IsDir == (b.Kind == state.EntryKindDir)
			if remoteMatchesChild && b.RemoteID != "" && rAtNew.RemoteID != b.RemoteID {
				if b.Kind != state.EntryKindFile {
					remoteMatchesChild = false
				} else if _, oldMovedElsewhere := remoteByID[b.RemoteID]; oldMovedElsewhere {
					remoteMatchesChild = false
				} else if otherB, boundOther := baseByRemoteID[rAtNew.RemoteID]; boundOther && otherB.RelPath != b.RelPath {
					remoteMatchesChild = false
				}
			}

			if !hasLOld {
				// Local deleted child before/while remote moved parent dir.
				if remoteMatchesChild {
					consumedBase[b.RelPath] = true
					consumedRemote[rAtNew.RelPath] = true
					if pending.hasPending(b.RelPath, caseInsensitiveFS) || pending.hasPending(rAtNew.RelPath, caseInsensitiveFS) {
						survivingRemote[rAtNew.RelPath] = true
						continue
					}
					if mode == state.ModeDownload {
						survivingLocal[rAtNew.RelPath] = true
						survivingRemote[rAtNew.RelPath] = true
						if rAtNew.IsDir {
							actions = append(actions, Action{Kind: MkdirLocal, RelPath: rAtNew.RelPath, IsDir: true, Remote: copyRemote(rAtNew), Base: copyBase(b)})
						} else {
							actions = append(actions, Action{Kind: Download, RelPath: rAtNew.RelPath, Remote: copyRemote(rAtNew), Base: copyBase(b)})
						}
					} else if rAtNew.IsDir || !hasRemoteChanged(b, rAtNew, true) {
						actions = append(actions, Action{Kind: DeleteRemote, RelPath: rAtNew.RelPath, IsDir: rAtNew.IsDir, Remote: copyRemote(rAtNew), Base: copyBase(b)})
					} else {
						survivingLocal[rAtNew.RelPath] = true
						survivingRemote[rAtNew.RelPath] = true
						actions = append(actions, emitTwoWayConflict(
							rAtNew.RelPath, ConflictLocalDeleteRemoteEdit,
							"remote modified file inside moved directory while local deleted original",
							policy, alloc, copyBase(b), nil, copyRemote(rAtNew),
						)...)
					}
				}
				continue
			}

			if remoteMatchesChild {
				consumedBase[b.RelPath] = true
				consumedLocal[lAtOld.RelPath] = true
				consumedRemote[rAtNew.RelPath] = true
				freedLocal[lAtOld.RelPath] = true
				survivingLocal[rAtNew.RelPath] = true
				survivingRemote[rAtNew.RelPath] = true

				if b.Kind == state.EntryKindFile {
					lc := hasLocalChanged(b, lAtOld)
					rc := hasRemoteChanged(b, rAtNew, true)
					postMoveActs := planMatchedFileDiff(
						mode, policy, rAtNew.RelPath, b, lAtOld, rAtNew, lc, rc, pending, alloc, caseInsensitiveFS,
					)
					actions = append(actions, postMoveActs...)
				}
				continue
			}

			if rMoved, ok := isRemoteMovedFromBase(b); ok && !consumedRemote[rMoved.RelPath] {
				if pending.hasPending(b.RelPath, caseInsensitiveFS) || pending.hasPending(rMoved.RelPath, caseInsensitiveFS) {
					continue
				}
				lDest, destOccupied := localByKey[pathKey(rMoved.RelPath, caseInsensitiveFS)]
				destFree := !destOccupied || freedLocal[lDest.RelPath] || isLocalDestFreed(lDest, mode, downloadDeleteLocal, baseByKey, localByKey, remoteByKey, freedLocal, pending, caseInsensitiveFS, isLocalMovedFromBase, isRemoteMovedFromBase)
				if destFree {
					consumedBase[b.RelPath] = true
					consumedLocal[lAtOld.RelPath] = true
					consumedRemote[rMoved.RelPath] = true
					freedLocal[lAtOld.RelPath] = true
					freedLocal[mappedLocalTarget] = true
					survivingLocal[rMoved.RelPath] = true
					survivingRemote[rMoved.RelPath] = true

					if rMoved.IsDir {
						localDirMoves = append(localDirMoves, dirMoveMapping{fromRel: b.RelPath, toRel: rMoved.RelPath})
					}
					nestedMoves = append(nestedMoves, pendingMoveEntry{
						kind:    MoveLocal,
						fromRel: mappedLocalTarget,
						toRel:   rMoved.RelPath,
						isDir:   rMoved.IsDir,
						base:    b,
						local:   lAtOld,
						remote:  rMoved,
						lc:      !rMoved.IsDir && hasLocalChanged(b, lAtOld),
						rc:      !rMoved.IsDir && hasRemoteChanged(b, rMoved, true),
					})
					continue
				}
			}
		}
	}

	actions = append(actions, resolvePendingMoves(
		nestedMoves, mode, policy, pending, alloc, caseInsensitiveFS,
	)...)

	// Step 3c: Correlate remaining file and directory moves (shallowest first to guard auto-rename cascades).
	// Also note if any collided Remote entry held a Base.RemoteID or a recorded case_collision_* state so we don't mistakenly treat Base as deleted.
	for _, b := range baseByDepth {
		if collidedRemoteExact[b.RelPath] && (b.RemoteID != "" || isCaseCollisionBase(b)) {
			consumedBase[b.RelPath] = true
		}
	}

	autoRenamedLocalDirs := make(map[string]bool)
	autoRenamedRemoteDirs := make(map[string]bool)
	recordStepActions := func(acts []Action) {
		for _, a := range acts {
			if a.Kind == AutoRenameLocalConflict {
				if isUnderDirSet(a.RelPath, autoRenamedLocalDirs) {
					continue
				}
				if a.IsDir {
					autoRenamedLocalDirs[a.RelPath] = true
				}
			} else if a.Kind == AutoRenameRemoteConflict {
				if isUnderDirSet(a.RelPath, autoRenamedRemoteDirs) {
					continue
				}
				if a.IsDir {
					autoRenamedRemoteDirs[a.RelPath] = true
				}
			}
			actions = append(actions, a)
		}
	}

	var plannedMoves []pendingMoveEntry
	for _, b := range baseByDepth {
		if consumedBase[b.RelPath] {
			continue
		}
		lMoved, hasLM := isLocalMovedFromBase(b)
		rMoved, hasRM := isRemoteMovedFromBase(b)
		if !hasLM && !hasRM {
			continue
		}

		// Local move without remote move.
		if hasLM && !hasRM {
			if consumedLocal[lMoved.RelPath] {
				continue
			}
			rAtOld, hasROld := remoteByKey[pathKey(b.RelPath, caseInsensitiveFS)]
			if hasROld && consumedRemote[rAtOld.RelPath] {
				hasROld = false
			}
			if pending.hasPending(b.RelPath, caseInsensitiveFS) || pending.hasPending(lMoved.RelPath, caseInsensitiveFS) {
				consumedBase[b.RelPath] = true
				consumedLocal[lMoved.RelPath] = true
				if hasROld {
					consumedRemote[rAtOld.RelPath] = true
				}
				survivingLocal[lMoved.RelPath] = true
				survivingRemote[lMoved.RelPath] = true
				continue
			}

			// Check whether destination path is already occupied on Remote by an entry that is NOT freed.
			rAtDest, destOccupied := remoteByKey[pathKey(lMoved.RelPath, caseInsensitiveFS)]
			if destOccupied && !freedRemote[rAtDest.RelPath] && rAtDest.RelPath != b.RelPath {
				if !isRemoteDestFreed(rAtDest, mode, backupDeleteRemote, baseByKey, localByKey, remoteByKey, freedRemote, pending, caseInsensitiveFS, isLocalMovedFromBase, isRemoteMovedFromBase) {
					// Destination conflict: handle cleanly without overwriting Remote's unrelated file.
					consumedBase[b.RelPath] = true
					consumedLocal[lMoved.RelPath] = true
					if hasROld {
						consumedRemote[rAtOld.RelPath] = true
					}
					consumedRemote[rAtDest.RelPath] = true
					survivingLocal[lMoved.RelPath] = true
					survivingRemote[rAtDest.RelPath] = true

					if mode == state.ModeBackup {
						recordStepActions(emitBackupConflict(
							lMoved.RelPath, ConflictLocalEditRemoteEdit,
							"moved local item collides with existing remote item",
							policy, alloc, copyBase(b), copyLocal(lMoved), copyRemote(rAtDest),
						))
					} else if sameFileContent(lMoved, rAtDest) && (!hasROld || !hasRemoteChanged(b, rAtOld, false)) {
						if hasROld {
							freedRemote[rAtOld.RelPath] = true
							actions = append(actions, Action{
								Kind:    DeleteRemote,
								RelPath: rAtOld.RelPath,
								IsDir:   rAtOld.IsDir,
								Remote:  copyRemote(rAtOld),
								Base:    copyBase(b),
							})
						}
						actions = append(actions, Action{
							Kind:    MarkSynced,
							RelPath: lMoved.RelPath,
							IsDir:   lMoved.IsDir,
							Local:   copyLocal(lMoved),
							Remote:  copyRemote(rAtDest),
							Base:    copyBase(b),
						})
					} else {
						recordStepActions(emitTwoWayConflict(
							lMoved.RelPath, ConflictLocalEditRemoteEdit,
							"moved local item collides with existing remote item",
							policy, alloc, copyBase(b), copyLocal(lMoved), copyRemote(rAtDest),
						))
					}
					continue
				}
			}

			consumedBase[b.RelPath] = true
			consumedLocal[lMoved.RelPath] = true
			survivingLocal[lMoved.RelPath] = true

			if !hasROld {
				// Remote deleted old path while local moved it.
				if mode == state.ModeBackup {
					survivingRemote[lMoved.RelPath] = true
					if lMoved.IsDir {
						actions = append(actions, Action{Kind: MkdirRemote, RelPath: lMoved.RelPath, IsDir: true, Local: copyLocal(lMoved), Base: copyBase(b)})
					} else {
						actions = append(actions, Action{Kind: Upload, RelPath: lMoved.RelPath, Local: copyLocal(lMoved), Base: copyBase(b)})
					}
				} else {
					recordStepActions(emitTwoWayConflict(
						lMoved.RelPath, ConflictLocalEditRemoteDelete,
						"local item was moved while remote deleted original path",
						policy, alloc, copyBase(b), copyLocal(lMoved), nil,
					))
				}
				continue
			}

			consumedRemote[rAtOld.RelPath] = true
			survivingRemote[lMoved.RelPath] = true

			if b.Kind == state.EntryKindDir {
				freedRemote[rAtOld.RelPath] = true
				plannedMoves = append(plannedMoves, pendingMoveEntry{
					kind:    MoveRemote,
					fromRel: rAtOld.RelPath,
					toRel:   lMoved.RelPath,
					isDir:   true,
					base:    b,
					local:   lMoved,
					remote:  rAtOld,
				})
				continue
			}

			lc := hasLocalChanged(b, lMoved)
			rc := hasRemoteChanged(b, rAtOld, false)
			if mode == state.ModeBackup && rc && !sameFileContent(lMoved, rAtOld) {
				acts := emitBackupConflict(
					rAtOld.RelPath, ConflictLocalEditRemoteEdit,
					"external remote edit conflicts with moved local file",
					policy, alloc, copyBase(b), copyLocal(lMoved), copyRemote(rAtOld),
				)
				// In backup auto_rename, upload to new local path after renaming remote old path.
				for i := range acts {
					if acts[i].Kind == AutoRenameRemoteConflict {
						freedRemote[rAtOld.RelPath] = true
					}
					if acts[i].Kind == Upload {
						acts[i].RelPath = lMoved.RelPath
					}
				}
				recordStepActions(acts)
				continue
			}

			freedRemote[rAtOld.RelPath] = true
			plannedMoves = append(plannedMoves, pendingMoveEntry{
				kind:    MoveRemote,
				fromRel: rAtOld.RelPath,
				toRel:   lMoved.RelPath,
				base:    b,
				local:   lMoved,
				remote:  rAtOld,
				lc:      lc,
				rc:      rc,
			})
			continue
		}

		// Remote move without local move (TwoWay only; Backup skips remote moves).
		if hasRM && !hasLM {
			if consumedRemote[rMoved.RelPath] {
				continue
			}
			lAtOld, hasLOld := localByKey[pathKey(b.RelPath, caseInsensitiveFS)]
			if hasLOld && consumedLocal[lAtOld.RelPath] {
				hasLOld = false
			}
			if pending.hasPending(b.RelPath, caseInsensitiveFS) || pending.hasPending(rMoved.RelPath, caseInsensitiveFS) {
				consumedBase[b.RelPath] = true
				consumedRemote[rMoved.RelPath] = true
				if hasLOld {
					consumedLocal[lAtOld.RelPath] = true
				}
				survivingLocal[rMoved.RelPath] = true
				survivingRemote[rMoved.RelPath] = true
				continue
			}

			lAtDest, destOccupied := localByKey[pathKey(rMoved.RelPath, caseInsensitiveFS)]
			if destOccupied && !freedLocal[lAtDest.RelPath] && lAtDest.RelPath != b.RelPath {
				if !isLocalDestFreed(lAtDest, mode, downloadDeleteLocal, baseByKey, localByKey, remoteByKey, freedLocal, pending, caseInsensitiveFS, isLocalMovedFromBase, isRemoteMovedFromBase) {
					consumedBase[b.RelPath] = true
					consumedRemote[rMoved.RelPath] = true
					if hasLOld {
						consumedLocal[lAtOld.RelPath] = true
					}
					consumedLocal[lAtDest.RelPath] = true
					survivingLocal[rMoved.RelPath] = true
					survivingRemote[rMoved.RelPath] = true

					if sameFileContent(lAtDest, rMoved) && (!hasLOld || !hasLocalChanged(b, lAtOld)) {
						if hasLOld {
							freedLocal[lAtOld.RelPath] = true
							actions = append(actions, Action{
								Kind:    DeleteLocal,
								RelPath: lAtOld.RelPath,
								IsDir:   lAtOld.IsDir,
								Local:   copyLocal(lAtOld),
								Base:    copyBase(b),
							})
						}
						actions = append(actions, Action{
							Kind:    MarkSynced,
							RelPath: rMoved.RelPath,
							IsDir:   rMoved.IsDir,
							Local:   copyLocal(lAtDest),
							Remote:  copyRemote(rMoved),
							Base:    copyBase(b),
						})
					} else {
						recordStepActions(emitTwoWayConflict(
							rMoved.RelPath, ConflictLocalEditRemoteEdit,
							"moved remote item collides with existing local item",
							policy, alloc, copyBase(b), copyLocal(lAtDest), copyRemote(rMoved),
						))
					}
					continue
				}
			}

			consumedBase[b.RelPath] = true
			consumedRemote[rMoved.RelPath] = true
			survivingRemote[rMoved.RelPath] = true

			if !hasLOld {
				// Local deleted old path while remote moved it.
				if mode == state.ModeDownload {
					survivingLocal[rMoved.RelPath] = true
					if rMoved.IsDir {
						actions = append(actions, Action{
							Kind:    MkdirLocal,
							RelPath: rMoved.RelPath,
							IsDir:   true,
							Remote:  copyRemote(rMoved),
							Base:    copyBase(b),
						})
					} else {
						actions = append(actions, Action{
							Kind:    Download,
							RelPath: rMoved.RelPath,
							Remote:  copyRemote(rMoved),
							Base:    copyBase(b),
						})
					}
					continue
				}
				rc := hasRemoteChanged(b, rMoved, true)
				if !rc {
					freedRemote[rMoved.RelPath] = true
					actions = append(actions, Action{
						Kind:    DeleteRemote,
						RelPath: rMoved.RelPath,
						IsDir:   rMoved.IsDir,
						Remote:  copyRemote(rMoved),
						Base:    copyBase(b),
					})
				} else {
					survivingLocal[rMoved.RelPath] = true
					recordStepActions(emitTwoWayConflict(
						rMoved.RelPath, ConflictLocalDeleteRemoteEdit,
						"remote item was moved and edited while local deleted original path",
						policy, alloc, copyBase(b), nil, copyRemote(rMoved),
					))
				}
				continue
			}

			consumedLocal[lAtOld.RelPath] = true
			freedLocal[lAtOld.RelPath] = true
			survivingLocal[rMoved.RelPath] = true

			if b.Kind == state.EntryKindDir {
				plannedMoves = append(plannedMoves, pendingMoveEntry{
					kind:    MoveLocal,
					fromRel: lAtOld.RelPath,
					toRel:   rMoved.RelPath,
					isDir:   true,
					base:    b,
					local:   lAtOld,
					remote:  rMoved,
				})
				continue
			}

			lc := hasLocalChanged(b, lAtOld)
			rc := hasRemoteChanged(b, rMoved, true)
			plannedMoves = append(plannedMoves, pendingMoveEntry{
				kind:    MoveLocal,
				fromRel: lAtOld.RelPath,
				toRel:   rMoved.RelPath,
				base:    b,
				local:   lAtOld,
				remote:  rMoved,
				lc:      lc,
				rc:      rc,
			})
			continue
		}

		// Both moved the same item.
		if consumedLocal[lMoved.RelPath] || consumedRemote[rMoved.RelPath] {
			continue
		}
		consumedBase[b.RelPath] = true
		consumedLocal[lMoved.RelPath] = true
		consumedRemote[rMoved.RelPath] = true

		if lMoved.RelPath == rMoved.RelPath {
			survivingLocal[lMoved.RelPath] = true
			survivingRemote[lMoved.RelPath] = true
			if b.Kind == state.EntryKindFile {
				lc := hasLocalChanged(b, lMoved)
				rc := hasRemoteChanged(b, rMoved, true)
				if !lc && !rc {
					actions = append(actions, Action{
						Kind:    MarkSynced,
						RelPath: lMoved.RelPath,
						Local:   copyLocal(lMoved),
						Remote:  copyRemote(rMoved),
						Base:    copyBase(b),
					})
				} else {
					recordStepActions(planMatchedFileDiff(
						mode, policy, lMoved.RelPath, b, lMoved, rMoved, lc, rc, pending, alloc, caseInsensitiveFS,
					))
				}
			} else {
				actions = append(actions, Action{
					Kind:    MarkSynced,
					RelPath: lMoved.RelPath,
					IsDir:   true,
					Local:   copyLocal(lMoved),
					Remote:  copyRemote(rMoved),
					Base:    copyBase(b),
				})
			}
			continue
		}

		// Divergent moves (a -> b locally vs a -> c remotely).
		survivingLocal[lMoved.RelPath] = true
		survivingRemote[rMoved.RelPath] = true
		if pending.hasPending(lMoved.RelPath, caseInsensitiveFS) || pending.hasPending(rMoved.RelPath, caseInsensitiveFS) {
			continue
		}
		if mode == state.ModeBackup {
			survivingRemote[lMoved.RelPath] = true
			freedRemote[rMoved.RelPath] = true
			plannedMoves = append(plannedMoves, pendingMoveEntry{
				kind:    MoveRemote,
				fromRel: rMoved.RelPath,
				toRel:   lMoved.RelPath,
				isDir:   lMoved.IsDir,
				base:    b,
				local:   lMoved,
				remote:  rMoved,
				lc:      !lMoved.IsDir && hasLocalChanged(b, lMoved),
			})
		} else if policy == state.PolicyQueue {
			actions = append(actions, Action{
				Kind:         RecordConflict,
				RelPath:      lMoved.RelPath,
				IsDir:        lMoved.IsDir,
				ConflictKind: ConflictLocalEditRemoteEdit,
				Reason:       fmt.Sprintf("divergent move: local %q vs remote %q", lMoved.RelPath, rMoved.RelPath),
				Local:        copyLocal(lMoved),
				Remote:       copyRemote(rMoved),
				Base:         copyBase(b),
			})
		} else {
			if !isUnderDirSet(lMoved.RelPath, autoRenamedLocalDirs) {
				target := alloc.nextLocalConflictName(lMoved.RelPath)
				if lMoved.IsDir {
					autoRenamedLocalDirs[lMoved.RelPath] = true
				}
				actions = append(actions, Action{
					Kind:          AutoRenameLocalConflict,
					RelPath:       lMoved.RelPath,
					TargetRelPath: target,
					IsDir:         lMoved.IsDir,
					ConflictKind:  ConflictLocalEditRemoteEdit,
					Reason:        fmt.Sprintf("divergent move: local %q vs remote %q", lMoved.RelPath, rMoved.RelPath),
					Local:         copyLocal(lMoved),
					Remote:        copyRemote(rMoved),
					Base:          copyBase(b),
				})
			}
			if rMoved.IsDir {
				actions = append(actions, Action{Kind: MkdirLocal, RelPath: rMoved.RelPath, IsDir: true, Remote: copyRemote(rMoved), Base: copyBase(b)})
			} else {
				actions = append(actions, Action{Kind: Download, RelPath: rMoved.RelPath, Remote: copyRemote(rMoved), Base: copyBase(b)})
			}
		}
	}

	// Resolve move cycles before emitting post-move diffs so swaps never duplicate transfers or overwrite edits.
	recordStepActions(resolvePendingMoves(
		plannedMoves, mode, policy, pending, alloc, caseInsensitiveFS,
	))

	// Step 3d: Match all remaining uncorrelated Base, Local, and Remote entries by pathKey.
	type triple struct {
		key    string
		rel    string
		base   *state.Entry
		local  *watcher.LocalEntry
		remote *backend.RemoteEntry
	}
	triplesByKey := make(map[string]*triple)
	getTriple := func(k, rel string) *triple {
		if t, ok := triplesByKey[k]; ok {
			return t
		}
		t := &triple{key: k, rel: rel}
		triplesByKey[k] = t
		return t
	}
	emitSupersededCaseCollisionCleanup := func(entry *state.Entry) {
		if entry == nil || !isCaseCollisionBase(*entry) || pending.hasPending(entry.RelPath, false) {
			return
		}
		actions = append(actions, Action{
			Kind:    MarkSynced,
			RelPath: entry.RelPath,
			IsDir:   entry.Kind == state.EntryKindDir,
			Reason:  "superseded case-collision tracking entry",
			Base:    entry,
		})
	}
	for _, b := range base {
		if consumedBase[b.RelPath] {
			continue
		}
		k := pathKey(b.RelPath, caseInsensitiveFS)
		t := getTriple(k, b.RelPath)
		if t.base != nil {
			if isBasePreferredForKey(b, *t.base, k, localByKey, remoteByKey) {
				emitSupersededCaseCollisionCleanup(t.base)
				t.base = copyBase(b)
				t.rel = b.RelPath
				continue
			}
			emitSupersededCaseCollisionCleanup(copyBase(b))
			continue
		}
		t.base = copyBase(b)
	}
	for _, l := range local {
		if consumedLocal[l.RelPath] {
			continue
		}
		lCopy := l
		if mapped, under := isUnderDirMoves(l.RelPath, localDirMoves); under {
			lCopy.RelPath = mapped
			lCopy.NormKey = pathutil.NormKey(mapped)
		}
		k := pathKey(lCopy.RelPath, caseInsensitiveFS)
		t := getTriple(k, lCopy.RelPath)
		t.local = copyLocal(lCopy)
		t.rel = lCopy.RelPath
	}
	for _, r := range remote {
		if consumedRemote[r.RelPath] {
			continue
		}
		rCopy := r
		if mapped, under := isUnderDirMoves(r.RelPath, remoteDirMoves); under {
			rCopy.RelPath = mapped
			rCopy.NormKey = pathutil.NormKey(mapped)
		}
		k := pathKey(rCopy.RelPath, caseInsensitiveFS)
		t := getTriple(k, rCopy.RelPath)
		t.remote = copyRemote(rCopy)
		if t.local == nil {
			t.rel = rCopy.RelPath
		}
	}

	keys := make([]string, 0, len(triplesByKey))
	for k := range triplesByKey {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	// Process shallower items first so type-conflict parent blocks guard child entries.
	slices.SortFunc(keys, func(ka, kb string) int {
		da := pathDepth(triplesByKey[ka].rel)
		db := pathDepth(triplesByKey[kb].rel)
		if da != db {
			return da - db
		}
		return strings.Compare(triplesByKey[ka].rel, triplesByKey[kb].rel)
	})

	type deferredDirReplace struct {
		del     Action
		replace Action
	}
	blockedTypeConflictDirs := make(map[string]bool)
	var deferredDirReplaces []deferredDirReplace
	var deferredDirDeletes []Action

	for _, k := range keys {
		t := triplesByKey[k]
		if isUnderDirSet(t.rel, blockedTypeConflictDirs) || isUnderDirSet(t.rel, autoRenamedLocalDirs) {
			continue
		}
		if pending.hasPending(t.rel, caseInsensitiveFS) || pending.hasPendingAncestor(t.rel, caseInsensitiveFS) {
			if t.local != nil {
				survivingLocal[t.rel] = true
			}
			if t.remote != nil {
				survivingRemote[t.rel] = true
			}
			continue
		}

		var itemActs []Action
		var blockDescendants bool
		switch mode {
		case state.ModeBackup:
			itemActs, blockDescendants = planBackupTriple(
				t.rel, policy, backupDeleteRemote, t.base, t.local, t.remote, alloc,
			)
		case state.ModeDownload:
			itemActs, blockDescendants = planDownloadTriple(
				t.rel, policy, downloadDeleteLocal, t.base, t.local, t.remote, alloc,
			)
		default:
			itemActs, blockDescendants = planTwoWayTriple(
				t.rel, policy, t.base, t.local, t.remote, alloc,
			)
		}
		if blockDescendants {
			blockedTypeConflictDirs[t.rel] = true
		}

		// Defer download-mode dir -> file replacements until after child triples run so surviving
		// local children never leave Download(file) targeting an existing non-empty directory.
		if mode == state.ModeDownload && len(itemActs) == 2 &&
			itemActs[0].Kind == DeleteLocal && itemActs[0].IsDir &&
			itemActs[1].Kind == Download && itemActs[1].RelPath == itemActs[0].RelPath {
			deferredDirReplaces = append(deferredDirReplaces, deferredDirReplace{
				del:     itemActs[0],
				replace: itemActs[1],
			})
			if t.local != nil {
				survivingLocal[t.rel] = true
			}
			if t.remote != nil {
				survivingRemote[t.rel] = true
			}
			continue
		}

		localRemoved := false
		remoteRemoved := false
		for _, a := range itemActs {
			if a.Kind == DeleteLocal || a.Kind == AutoRenameLocalConflict {
				localRemoved = true
			}
			if a.Kind == DeleteRemote || a.Kind == AutoRenameRemoteConflict {
				remoteRemoved = true
			}
			// Defer directory deletes until after all children are evaluated so surviving children prevent parent deletion.
			if (a.Kind == DeleteLocal || a.Kind == DeleteRemote) && a.IsDir {
				deferredDirDeletes = append(deferredDirDeletes, a)
				continue
			}
			markSurvivalFromAction(a, survivingLocal, survivingRemote)
			recordStepActions([]Action{a})
		}
		if t.local != nil && !localRemoved {
			survivingLocal[t.rel] = true
		}
		if t.remote != nil && !remoteRemoved {
			survivingRemote[t.rel] = true
		}
	}

	// Finalize deferred download-mode dir -> file replacements once all descendants are classified.
	for _, rep := range deferredDirReplaces {
		if !hasSurvivingDescendant(rep.del.RelPath, survivingLocal, caseInsensitiveFS) {
			actions = append(actions, rep.del, rep.replace)
			continue
		}
		if policy == state.PolicyAutoRename {
			autoRenamedLocalDirs[rep.del.RelPath] = true
			dirKey := pathKey(rep.del.RelPath, caseInsensitiveFS)
			cleanedBase := make(map[string]bool)
			filtered := make([]Action, 0, len(actions))
			for _, a := range actions {
				aKey := pathKey(a.RelPath, caseInsensitiveFS)
				if !isStrictAncestor(dirKey, aKey) {
					filtered = append(filtered, a)
					continue
				}
				if a.Kind == MarkSynced && a.Local == nil && a.Remote == nil && a.Base != nil {
					if !cleanedBase[aKey] {
						cleanedBase[aKey] = true
						filtered = append(filtered, a)
					}
					continue
				}
				if a.Base != nil && !cleanedBase[aKey] {
					cleanedBase[aKey] = true
					filtered = append(filtered, Action{
						Kind:    MarkSynced,
						RelPath: a.RelPath,
						IsDir:   a.IsDir,
						Reason:  "parent directory auto-renamed due to remote file replacement",
						Base:    a.Base,
					})
				}
			}
			actions = filtered

			keptDeferred := make([]Action, 0, len(deferredDirDeletes))
			for _, dd := range deferredDirDeletes {
				ddKey := pathKey(dd.RelPath, caseInsensitiveFS)
				if dd.Kind == DeleteLocal && isStrictAncestor(dirKey, ddKey) {
					if dd.Base != nil && !cleanedBase[ddKey] {
						cleanedBase[ddKey] = true
						actions = append(actions, Action{
							Kind:    MarkSynced,
							RelPath: dd.RelPath,
							IsDir:   dd.IsDir,
							Reason:  "parent directory auto-renamed due to remote file replacement",
							Base:    dd.Base,
						})
					}
					continue
				}
				keptDeferred = append(keptDeferred, dd)
			}
			deferredDirDeletes = keptDeferred
		}

		conflictActs := emitDownloadConflict(
			rep.del.RelPath,
			ConflictLocalEditRemoteEdit,
			"remote replaced directory with file while local directory has surviving items",
			policy,
			alloc,
			rep.del.Base,
			rep.del.Local,
			rep.replace.Remote,
		)
		actions = append(actions, conflictActs...)
	}

	// Emit deferred directory deletes only when no surviving child remains on that side.
	// Note: survivingRemote / survivingLocal maps track paths kept or newly created on each side.
	for _, d := range deferredDirDeletes {
		if d.Kind == DeleteLocal {
			if hasSurvivingDescendant(d.RelPath, survivingLocal, caseInsensitiveFS) {
				if mode != state.ModeDownload && hasSurvivingDescendant(d.RelPath, survivingRemote, caseInsensitiveFS) && d.Local != nil {
					actions = append(actions, Action{
						Kind:    MkdirRemote,
						RelPath: d.RelPath,
						IsDir:   true,
						Local:   d.Local,
						Base:    d.Base,
					})
				}
				continue
			}
			actions = append(actions, d)
			continue
		}
		if d.Kind == DeleteRemote {
			if hasSurvivingDescendant(d.RelPath, survivingRemote, caseInsensitiveFS) {
				// If a remote child is downloading locally (e.g. local_delete_remote_edit + auto_rename),
				// recreate the local parent directory so Download has its parent.
				if hasSurvivingDescendant(d.RelPath, survivingLocal, caseInsensitiveFS) && d.Remote != nil {
					actions = append(actions, Action{
						Kind:    MkdirLocal,
						RelPath: d.RelPath,
						IsDir:   true,
						Remote:  d.Remote,
						Base:    d.Base,
					})
				}
				continue
			}
			actions = append(actions, d)
		}
	}

	return actions
}

func isRemoteDestFreed(
	rAtDest backend.RemoteEntry,
	mode string,
	backupDeleteRemote bool,
	baseByKey map[string]state.Entry,
	localByKey map[string]watcher.LocalEntry,
	remoteByKey map[string]backend.RemoteEntry,
	freedRemote map[string]bool,
	pending *pendingConflictIndex,
	caseInsensitive bool,
	isLocalMoved func(state.Entry) (watcher.LocalEntry, bool),
	isRemoteMoved func(state.Entry) (backend.RemoteEntry, bool),
) bool {
	cur := rAtDest
	visited := make(map[string]bool)
	for {
		if freedRemote[cur.RelPath] {
			return true
		}
		bBase, inBase := baseByKey[pathKey(cur.RelPath, caseInsensitive)]
		if !inBase || (cur.RemoteID != "" && bBase.RemoteID != "" && cur.RemoteID != bBase.RemoteID) {
			return false
		}
		if lNext, moved := isLocalMoved(bBase); moved {
			if _, hasRM := isRemoteMoved(bBase); hasRM {
				return false
			}
			if pending.hasPending(bBase.RelPath, caseInsensitive) || pending.hasPending(lNext.RelPath, caseInsensitive) {
				return false
			}
			if visited[bBase.RelPath] {
				return true
			}
			visited[bBase.RelPath] = true
			rNext, nextOccupied := remoteByKey[pathKey(lNext.RelPath, caseInsensitive)]
			if !nextOccupied || rNext.RelPath == cur.RelPath || freedRemote[rNext.RelPath] {
				return true
			}
			cur = rNext
			continue
		}
		// If bBase was deleted/overwritten locally, DeleteRemote frees it only if no pending conflict
		// blocks deletion, BackupDeleteRemote allows it, and the remote copy was not independently edited.
		if pending.hasPending(cur.RelPath, caseInsensitive) || pending.hasPendingAncestor(cur.RelPath, caseInsensitive) {
			return false
		}
		if mode == state.ModeBackup && !backupDeleteRemote {
			return false
		}
		if lAtDest, hasL := localByKey[pathKey(cur.RelPath, caseInsensitive)]; hasL && bBase.LocalFileID != "" && lAtDest.LocalFileID == bBase.LocalFileID {
			return false
		}
		if cur.IsDir {
			return false
		}
		return !hasRemoteChanged(bBase, cur, false)
	}
}

func isLocalDestFreed(
	lAtDest watcher.LocalEntry,
	mode string,
	downloadDeleteLocal bool,
	baseByKey map[string]state.Entry,
	localByKey map[string]watcher.LocalEntry,
	remoteByKey map[string]backend.RemoteEntry,
	freedLocal map[string]bool,
	pending *pendingConflictIndex,
	caseInsensitive bool,
	isLocalMoved func(state.Entry) (watcher.LocalEntry, bool),
	isRemoteMoved func(state.Entry) (backend.RemoteEntry, bool),
) bool {
	cur := lAtDest
	visited := make(map[string]bool)
	for {
		if freedLocal[cur.RelPath] {
			return true
		}
		bBase, inBase := baseByKey[pathKey(cur.RelPath, caseInsensitive)]
		if !inBase || (cur.LocalFileID != "" && bBase.LocalFileID != "" && cur.LocalFileID != bBase.LocalFileID) {
			return false
		}
		if rNext, moved := isRemoteMoved(bBase); moved {
			if _, hasLM := isLocalMoved(bBase); hasLM {
				return false
			}
			if pending.hasPending(bBase.RelPath, caseInsensitive) || pending.hasPending(rNext.RelPath, caseInsensitive) {
				return false
			}
			if visited[bBase.RelPath] {
				return true
			}
			visited[bBase.RelPath] = true
			lNext, nextOccupied := localByKey[pathKey(rNext.RelPath, caseInsensitive)]
			if !nextOccupied || lNext.RelPath == cur.RelPath || freedLocal[lNext.RelPath] {
				return true
			}
			cur = lNext
			continue
		}
		if mode == state.ModeDownload && !downloadDeleteLocal {
			return false
		}
		if pending.hasPending(cur.RelPath, caseInsensitive) || pending.hasPendingAncestor(cur.RelPath, caseInsensitive) {
			return false
		}
		if rAtDest, hasR := remoteByKey[pathKey(cur.RelPath, caseInsensitive)]; hasR && bBase.RemoteID != "" && rAtDest.RemoteID == bBase.RemoteID {
			return false
		}
		if cur.IsDir {
			return false
		}
		return !hasLocalChanged(bBase, cur)
	}
}

func resolvePendingMoves(
	moves []pendingMoveEntry,
	mode string,
	policy string,
	pending *pendingConflictIndex,
	alloc *conflictNameAllocator,
	caseInsensitive bool,
) []Action {
	if len(moves) == 0 {
		return nil
	}

	var out []Action
	inCycle := make([]bool, len(moves))

	resolveSideCycles := func(kind ActionKind) {
		bySrc := make(map[string]int)
		for i, m := range moves {
			if m.kind == kind {
				bySrc[pathKey(m.fromRel, caseInsensitive)] = i
			}
		}
		visitedGlobal := make([]bool, len(moves))
		for i, m := range moves {
			if m.kind != kind || visitedGlobal[i] {
				continue
			}
			pathPos := make(map[int]int)
			var path []int
			cur := i
			for {
				if pos, ok := pathPos[cur]; ok {
					cycle := path[pos:]
					if len(cycle) > 1 {
						for _, idx := range cycle {
							inCycle[idx] = true
						}
						emitCycleActions(moves, cycle, mode, policy, pending, alloc, caseInsensitive, &out)
					}
					break
				}
				if visitedGlobal[cur] {
					break
				}
				visitedGlobal[cur] = true
				pathPos[cur] = len(path)
				path = append(path, cur)
				nextIdx, ok := bySrc[pathKey(moves[cur].toRel, caseInsensitive)]
				if !ok {
					break
				}
				cur = nextIdx
			}
		}
	}
	resolveSideCycles(MoveLocal)
	resolveSideCycles(MoveRemote)

	for i, m := range moves {
		if inCycle[i] {
			continue
		}
		out = append(out, Action{
			Kind:          m.kind,
			RelPath:       m.fromRel,
			TargetRelPath: m.toRel,
			IsDir:         m.isDir,
			Local:         copyLocal(m.local),
			Remote:        copyRemote(m.remote),
			Base:          copyBase(m.base),
		})
		if !m.isDir {
			out = append(out, planMatchedFileDiff(
				mode, policy, m.toRel, m.base, m.local, m.remote, m.lc, m.rc, pending, alloc, caseInsensitive,
			)...)
		}
	}
	return out
}

func emitCycleActions(
	moves []pendingMoveEntry,
	cycle []int,
	mode string,
	policy string,
	pending *pendingConflictIndex,
	alloc *conflictNameAllocator,
	caseInsensitive bool,
	out *[]Action,
) {
	if len(cycle) == 0 {
		return
	}
	anyDir := false
	anyLocalEdit := false
	anyRemoteConflict := false
	for _, idx := range cycle {
		m := moves[idx]
		if m.isDir {
			anyDir = true
		}
		if m.lc {
			anyLocalEdit = true
		}
		if m.rc && !sameFileContent(m.local, m.remote) {
			anyRemoteConflict = true
		}
	}

	kind := moves[cycle[0]].kind
	// Pure file swap without conflicting edits on the opposite side resolves cleanly with a single transfer per target.
	if !anyDir && kind == MoveRemote && !anyRemoteConflict {
		for _, idx := range cycle {
			m := moves[idx]
			if !pending.hasPending(m.toRel, caseInsensitive) {
				*out = append(*out, Action{
					Kind:    Upload,
					RelPath: m.toRel,
					Local:   copyLocal(m.local),
					Remote:  copyRemote(m.remote),
					Base:    copyBase(m.base),
				})
			}
		}
		return
	}
	if !anyDir && kind == MoveLocal && !anyLocalEdit {
		for _, idx := range cycle {
			m := moves[idx]
			if !pending.hasPending(m.toRel, caseInsensitive) {
				*out = append(*out, Action{
					Kind:    Download,
					RelPath: m.toRel,
					Local:   copyLocal(m.local),
					Remote:  copyRemote(m.remote),
					Base:    copyBase(m.base),
				})
			}
		}
		return
	}

	// Rotate cycle deterministically so the lowest fromRel pivots through a staging temp path.
	startPos := 0
	for p := 1; p < len(cycle); p++ {
		if moves[cycle[p]].fromRel < moves[cycle[startPos]].fromRel {
			startPos = p
		}
	}
	ordered := make([]pendingMoveEntry, len(cycle))
	for p := 0; p < len(cycle); p++ {
		ordered[p] = moves[cycle[(startPos+p)%len(cycle)]]
	}

	pivot := ordered[0]
	tmp := alloc.nextSwapTempPath()
	*out = append(*out, Action{
		Kind:          kind,
		RelPath:       pivot.fromRel,
		TargetRelPath: tmp,
		IsDir:         pivot.isDir,
		Local:         copyLocal(pivot.local),
		Remote:        copyRemote(pivot.remote),
		Base:          copyBase(pivot.base),
	})
	for p := len(ordered) - 1; p >= 1; p-- {
		m := ordered[p]
		*out = append(*out, Action{
			Kind:          kind,
			RelPath:       m.fromRel,
			TargetRelPath: m.toRel,
			IsDir:         m.isDir,
			Local:         copyLocal(m.local),
			Remote:        copyRemote(m.remote),
			Base:          copyBase(m.base),
		})
	}
	*out = append(*out, Action{
		Kind:          kind,
		RelPath:       tmp,
		TargetRelPath: pivot.toRel,
		IsDir:         pivot.isDir,
		Local:         copyLocal(pivot.local),
		Remote:        copyRemote(pivot.remote),
		Base:          copyBase(pivot.base),
	})

	for _, m := range ordered {
		if !m.isDir {
			*out = append(*out, planMatchedFileDiff(
				mode, policy, m.toRel, m.base, m.local, m.remote, m.lc, m.rc, pending, alloc, caseInsensitive,
			)...)
		}
	}
}

func planMatchedFileDiff(
	mode string,
	policy string,
	relPath string,
	base state.Entry,
	local watcher.LocalEntry,
	remote backend.RemoteEntry,
	lc bool,
	rc bool,
	pending *pendingConflictIndex,
	alloc *conflictNameAllocator,
	caseInsensitive bool,
) []Action {
	if pending.hasPending(relPath, caseInsensitive) {
		return nil
	}
	if mode == state.ModeBackup {
		if rc {
			if sameFileContent(local, remote) {
				return []Action{{Kind: MarkSynced, RelPath: relPath, Local: copyLocal(local), Remote: copyRemote(remote), Base: copyBase(base)}}
			}
			return emitBackupConflict(
				relPath, ConflictLocalEditRemoteEdit,
				"external remote edit conflicts with local file",
				policy, alloc, copyBase(base), copyLocal(local), copyRemote(remote),
			)
		}
		if lc {
			return []Action{{Kind: Upload, RelPath: relPath, Local: copyLocal(local), Remote: copyRemote(remote), Base: copyBase(base)}}
		}
		return nil
	}

	if mode == state.ModeDownload {
		if !rc {
			return nil
		}
		if !lc {
			return []Action{{Kind: Download, RelPath: relPath, Local: copyLocal(local), Remote: copyRemote(remote), Base: copyBase(base)}}
		}
		if sameFileContent(local, remote) {
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				Reason:  "concurrent edits converged to identical SHA-256",
				Local:   copyLocal(local),
				Remote:  copyRemote(remote),
				Base:    copyBase(base),
			}}
		}
		return emitDownloadConflict(
			relPath, ConflictLocalEditRemoteEdit,
			"local and remote modified file with differing content",
			policy, alloc, copyBase(base), copyLocal(local), copyRemote(remote),
		)
	}

	if !lc && !rc {
		return nil
	}
	if lc && !rc {
		return []Action{{Kind: Upload, RelPath: relPath, Local: copyLocal(local), Remote: copyRemote(remote), Base: copyBase(base)}}
	}
	if !lc && rc {
		return []Action{{Kind: Download, RelPath: relPath, Local: copyLocal(local), Remote: copyRemote(remote), Base: copyBase(base)}}
	}
	if sameFileContent(local, remote) {
		return []Action{{
			Kind:    MarkSynced,
			RelPath: relPath,
			Reason:  "concurrent edits converged to identical SHA-256",
			Local:   copyLocal(local),
			Remote:  copyRemote(remote),
			Base:    copyBase(base),
		}}
	}
	return emitTwoWayConflict(
		relPath, ConflictLocalEditRemoteEdit,
		"local and remote modified file with differing content",
		policy, alloc, copyBase(base), copyLocal(local), copyRemote(remote),
	)
}

func planTwoWayTriple(
	relPath string,
	policy string,
	base *state.Entry,
	local *watcher.LocalEntry,
	remote *backend.RemoteEntry,
	alloc *conflictNameAllocator,
) ([]Action, bool) {
	switch {
	case base == nil && local != nil && remote == nil:
		if local.IsDir {
			return []Action{{Kind: MkdirRemote, RelPath: relPath, IsDir: true, Local: local}}, false
		}
		return []Action{{Kind: Upload, RelPath: relPath, Local: local}}, false

	case base == nil && local == nil && remote != nil:
		if remote.IsDir {
			return []Action{{Kind: MkdirLocal, RelPath: relPath, IsDir: true, Remote: remote}}, false
		}
		return []Action{{Kind: Download, RelPath: relPath, Remote: remote}}, false

	case base == nil && local != nil && remote != nil:
		if local.IsDir && remote.IsDir {
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				IsDir:   true,
				Reason:  "directory already exists on both sides",
				Local:   local,
				Remote:  remote,
			}}, false
		}
		if local.IsDir != remote.IsDir {
			acts := emitTwoWayConflict(
				relPath, ConflictLocalEditRemoteEdit,
				"directory vs file type conflict",
				policy, alloc, nil, local, remote,
			)
			return acts, true
		}
		if sameFileContent(*local, *remote) {
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				Reason:  "initial files have identical SHA-256",
				Local:   local,
				Remote:  remote,
			}}, false
		}
		return emitTwoWayConflict(
			relPath, ConflictLocalEditRemoteEdit,
			"file created on both local and remote with differing content",
			policy, alloc, nil, local, remote,
		), false

	case base != nil && local != nil && remote != nil:
		if local.IsDir && remote.IsDir {
			if base.Kind != state.EntryKindDir || needsBaseMetadataRefresh(*base, *local, *remote) {
				return []Action{{
					Kind:    MarkSynced,
					RelPath: relPath,
					IsDir:   true,
					Local:   local,
					Remote:  remote,
					Base:    base,
				}}, false
			}
			return nil, false
		}
		if local.IsDir != remote.IsDir {
			localKindChanged := local.IsDir != (base.Kind == state.EntryKindDir)
			remoteKindChanged := remote.IsDir != (base.Kind == state.EntryKindDir)
			if localKindChanged && !remoteKindChanged {
				acts := []Action{{Kind: DeleteRemote, RelPath: relPath, IsDir: remote.IsDir, Remote: remote, Base: base}}
				if local.IsDir {
					acts = append(acts, Action{Kind: MkdirRemote, RelPath: relPath, IsDir: true, Local: local, Base: base})
				} else {
					acts = append(acts, Action{Kind: Upload, RelPath: relPath, Local: local, Base: base})
				}
				return acts, false
			}
			if remoteKindChanged && !localKindChanged {
				acts := []Action{{Kind: DeleteLocal, RelPath: relPath, IsDir: local.IsDir, Local: local, Base: base}}
				if remote.IsDir {
					acts = append(acts, Action{Kind: MkdirLocal, RelPath: relPath, IsDir: true, Remote: remote, Base: base})
				} else {
					acts = append(acts, Action{Kind: Download, RelPath: relPath, Remote: remote, Base: base})
				}
				return acts, false
			}
			return emitTwoWayConflict(
				relPath, ConflictLocalEditRemoteEdit,
				"directory vs file type conflict",
				policy, alloc, base, local, remote,
			), true
		}

		lc := hasLocalChanged(*base, *local)
		rc := hasRemoteChanged(*base, *remote, false)
		if !lc && !rc {
			if needsBaseMetadataRefresh(*base, *local, *remote) {
				return []Action{{Kind: MarkSynced, RelPath: relPath, Local: local, Remote: remote, Base: base}}, false
			}
			return nil, false
		}
		if lc && !rc {
			return []Action{{Kind: Upload, RelPath: relPath, Local: local, Remote: remote, Base: base}}, false
		}
		if !lc && rc {
			return []Action{{Kind: Download, RelPath: relPath, Local: local, Remote: remote, Base: base}}, false
		}
		if sameFileContent(*local, *remote) {
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				Reason:  "concurrent edits converged to identical SHA-256",
				Local:   local,
				Remote:  remote,
				Base:    base,
			}}, false
		}
		return emitTwoWayConflict(
			relPath, ConflictLocalEditRemoteEdit,
			"concurrent local and remote edit",
			policy, alloc, base, local, remote,
		), false

	case base != nil && local != nil && remote == nil:
		if local.IsDir {
			return []Action{{Kind: DeleteLocal, RelPath: relPath, IsDir: true, Local: local, Base: base}}, false
		}
		if !hasLocalChanged(*base, *local) {
			return []Action{{Kind: DeleteLocal, RelPath: relPath, Local: local, Base: base}}, false
		}
		return emitTwoWayConflict(
			relPath, ConflictLocalEditRemoteDelete,
			"local modified file that was deleted remotely",
			policy, alloc, base, local, nil,
		), false

	case base != nil && local == nil && remote != nil:
		if remote.IsDir {
			return []Action{{Kind: DeleteRemote, RelPath: relPath, IsDir: true, Remote: remote, Base: base}}, false
		}
		if !hasRemoteChanged(*base, *remote, false) {
			return []Action{{Kind: DeleteRemote, RelPath: relPath, Remote: remote, Base: base}}, false
		}
		return emitTwoWayConflict(
			relPath, ConflictLocalDeleteRemoteEdit,
			"remote modified file that was deleted locally",
			policy, alloc, base, nil, remote,
		), false

	case base != nil && local == nil && remote == nil:
		return []Action{{
			Kind:    MarkSynced,
			RelPath: relPath,
			IsDir:   base.Kind == state.EntryKindDir,
			Reason:  "deleted on both sides",
			Base:    base,
		}}, false
	}
	return nil, false
}

func planBackupTriple(
	relPath string,
	policy string,
	backupDeleteRemote bool,
	base *state.Entry,
	local *watcher.LocalEntry,
	remote *backend.RemoteEntry,
	alloc *conflictNameAllocator,
) ([]Action, bool) {
	switch {
	case base == nil && local != nil && remote == nil:
		if local.IsDir {
			return []Action{{Kind: MkdirRemote, RelPath: relPath, IsDir: true, Local: local}}, false
		}
		return []Action{{Kind: Upload, RelPath: relPath, Local: local}}, false

	case base == nil && local == nil && remote != nil:
		// Backup invariant: remote-only files or folders never Download or DeleteLocal.
		return nil, false

	case base == nil && local != nil && remote != nil:
		if local.IsDir && remote.IsDir {
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				IsDir:   true,
				Reason:  "directory already exists on both sides",
				Local:   local,
				Remote:  remote,
			}}, false
		}
		if local.IsDir != remote.IsDir {
			return emitBackupConflict(
				relPath, ConflictLocalEditRemoteEdit,
				"initial directory vs file type conflict in backup mode",
				policy, alloc, nil, local, remote,
			), true
		}
		if sameFileContent(*local, *remote) {
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				Reason:  "initial backup files have identical SHA-256",
				Local:   local,
				Remote:  remote,
			}}, false
		}
		return emitBackupConflict(
			relPath, ConflictLocalEditRemoteEdit,
			"initial remote file differs from local backup source",
			policy, alloc, nil, local, remote,
		), false

	case base != nil && local != nil && remote != nil:
		if local.IsDir && remote.IsDir {
			if base.Kind != state.EntryKindDir || needsBaseMetadataRefresh(*base, *local, *remote) {
				return []Action{{Kind: MarkSynced, RelPath: relPath, IsDir: true, Local: local, Remote: remote, Base: base}}, false
			}
			return nil, false
		}
		if local.IsDir != remote.IsDir {
			return emitBackupConflict(
				relPath, ConflictLocalEditRemoteEdit,
				"directory vs file type conflict in backup mode",
				policy, alloc, base, local, remote,
			), true
		}

		lc := hasLocalChanged(*base, *local)
		rc := hasRemoteChanged(*base, *remote, false)
		if !lc && !rc {
			if needsBaseMetadataRefresh(*base, *local, *remote) {
				return []Action{{Kind: MarkSynced, RelPath: relPath, Local: local, Remote: remote, Base: base}}, false
			}
			return nil, false
		}
		if lc && !rc {
			return []Action{{Kind: Upload, RelPath: relPath, Local: local, Remote: remote, Base: base}}, false
		}
		// Any remote divergence (with or without local edit) uses backup conflict policy.
		if sameFileContent(*local, *remote) {
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				Reason:  "external remote edit matches local SHA-256",
				Local:   local,
				Remote:  remote,
				Base:    base,
			}}, false
		}
		return emitBackupConflict(
			relPath, ConflictLocalEditRemoteEdit,
			"external remote edit in backup mode",
			policy, alloc, base, local, remote,
		), false

	case base != nil && local != nil && remote == nil:
		// Remote is missing previously backed-up item -> re-upload local copy.
		if local.IsDir {
			return []Action{{Kind: MkdirRemote, RelPath: relPath, IsDir: true, Local: local, Base: base}}, false
		}
		return []Action{{Kind: Upload, RelPath: relPath, Local: local, Base: base}}, false

	case base != nil && local == nil && remote != nil:
		if !backupDeleteRemote {
			return nil, false
		}
		if remote.IsDir {
			return []Action{{Kind: DeleteRemote, RelPath: relPath, IsDir: true, Remote: remote, Base: base}}, false
		}
		if !hasRemoteChanged(*base, *remote, false) {
			return []Action{{Kind: DeleteRemote, RelPath: relPath, Remote: remote, Base: base}}, false
		}
		if policy == state.PolicyQueue {
			return emitBackupConflict(
				relPath, ConflictLocalDeleteRemoteEdit,
				"remote externally edited file deleted locally",
				policy, alloc, base, nil, remote,
			), false
		}
		target := alloc.nextCloudConflictName(relPath)
		return []Action{{
			Kind:          AutoRenameRemoteConflict,
			RelPath:       relPath,
			TargetRelPath: target,
			ConflictKind:  ConflictLocalDeleteRemoteEdit,
			Reason:        "remote externally edited file deleted locally",
			Remote:        remote,
			Base:          base,
		}}, false

	case base != nil && local == nil && remote == nil:
		return []Action{{
			Kind:    MarkSynced,
			RelPath: relPath,
			IsDir:   base.Kind == state.EntryKindDir,
			Reason:  "deleted on both sides",
			Base:    base,
		}}, false
	}
	return nil, false
}

func planDownloadTriple(
	relPath string,
	policy string,
	downloadDeleteLocal bool,
	base *state.Entry,
	local *watcher.LocalEntry,
	remote *backend.RemoteEntry,
	alloc *conflictNameAllocator,
) ([]Action, bool) {
	switch {
	case base == nil && local != nil && remote == nil:
		// Download invariant: local-only files or folders stay untouched locally and never upload.
		return nil, false

	case base == nil && local == nil && remote != nil:
		if remote.IsDir {
			return []Action{{Kind: MkdirLocal, RelPath: relPath, IsDir: true, Remote: remote}}, false
		}
		return []Action{{Kind: Download, RelPath: relPath, Remote: remote}}, false

	case base == nil && local != nil && remote != nil:
		if local.IsDir && remote.IsDir {
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				IsDir:   true,
				Reason:  "directory already exists on both sides",
				Local:   local,
				Remote:  remote,
			}}, false
		}
		if local.IsDir != remote.IsDir {
			return emitDownloadConflict(
				relPath, ConflictLocalEditRemoteEdit,
				"initial directory vs file type conflict in download mode",
				policy, alloc, nil, local, remote,
			), true
		}
		if sameFileContent(*local, *remote) {
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				Reason:  "initial download files have identical SHA-256",
				Local:   local,
				Remote:  remote,
			}}, false
		}
		return emitDownloadConflict(
			relPath, ConflictLocalEditRemoteEdit,
			"initial local file differs from remote download source",
			policy, alloc, nil, local, remote,
		), false

	case base != nil && local != nil && remote != nil:
		if local.IsDir && remote.IsDir {
			if base.Kind != state.EntryKindDir || needsBaseMetadataRefresh(*base, *local, *remote) {
				return []Action{{Kind: MarkSynced, RelPath: relPath, IsDir: true, Local: local, Remote: remote, Base: base}}, false
			}
			return nil, false
		}
		if local.IsDir != remote.IsDir {
			localKindChanged := local.IsDir != (base.Kind == state.EntryKindDir)
			remoteKindChanged := remote.IsDir != (base.Kind == state.EntryKindDir)
			if remoteKindChanged && !localKindChanged {
				acts := []Action{{Kind: DeleteLocal, RelPath: relPath, IsDir: local.IsDir, Local: local, Base: base}}
				if remote.IsDir {
					acts = append(acts, Action{Kind: MkdirLocal, RelPath: relPath, IsDir: true, Remote: remote, Base: base})
				} else {
					acts = append(acts, Action{Kind: Download, RelPath: relPath, Remote: remote, Base: base})
				}
				return acts, false
			}
			if !remote.IsDir && hasRemoteChanged(*base, *remote, false) {
				return emitDownloadConflict(
					relPath, ConflictLocalEditRemoteEdit,
					"directory vs file type conflict in download mode",
					policy, alloc, base, local, remote,
				), true
			}
			// Only local changed type while remote remained unchanged: keep local untouched and retain Base.
			return nil, true
		}

		lc := hasLocalChanged(*base, *local)
		rc := hasRemoteChanged(*base, *remote, false)
		if !lc && !rc {
			if needsBaseMetadataRefresh(*base, *local, *remote) {
				return []Action{{Kind: MarkSynced, RelPath: relPath, Local: local, Remote: remote, Base: base}}, false
			}
			return nil, false
		}
		if lc && !rc {
			// Preserve local edit untouched without uploading; retain old Base for future remote-change conflict detection.
			return nil, false
		}
		if !lc && rc {
			return []Action{{Kind: Download, RelPath: relPath, Local: local, Remote: remote, Base: base}}, false
		}
		if sameFileContent(*local, *remote) {
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				Reason:  "concurrent edits converged to identical SHA-256",
				Local:   local,
				Remote:  remote,
				Base:    base,
			}}, false
		}
		return emitDownloadConflict(
			relPath, ConflictLocalEditRemoteEdit,
			"concurrent local and remote edit in download mode",
			policy, alloc, base, local, remote,
		), false

	case base != nil && local != nil && remote == nil:
		if !downloadDeleteLocal {
			// Clear Base tracking row only while keeping local file/dir intact on disk.
			return []Action{{
				Kind:    MarkSynced,
				RelPath: relPath,
				IsDir:   base.Kind == state.EntryKindDir,
				Reason:  "remote item deleted; preserving local copy in download mode",
				Base:    base,
			}}, false
		}
		if local.IsDir {
			return []Action{{Kind: DeleteLocal, RelPath: relPath, IsDir: true, Local: local, Base: base}}, false
		}
		if !hasLocalChanged(*base, *local) {
			return []Action{{Kind: DeleteLocal, RelPath: relPath, Local: local, Base: base}}, false
		}
		return emitDownloadConflict(
			relPath, ConflictLocalEditRemoteDelete,
			"local modified file that was deleted remotely",
			policy, alloc, base, local, nil,
		), false

	case base != nil && local == nil && remote != nil:
		// Local is missing previously downloaded item -> re-download from remote.
		if remote.IsDir {
			return []Action{{Kind: MkdirLocal, RelPath: relPath, IsDir: true, Remote: remote, Base: base}}, false
		}
		return []Action{{Kind: Download, RelPath: relPath, Remote: remote, Base: base}}, false

	case base != nil && local == nil && remote == nil:
		return []Action{{
			Kind:    MarkSynced,
			RelPath: relPath,
			IsDir:   base.Kind == state.EntryKindDir,
			Reason:  "deleted on both sides",
			Base:    base,
		}}, false
	}
	return nil, false
}

func markSurvivalFromAction(a Action, survivingLocal, survivingRemote map[string]bool) {
	switch a.Kind {
	case MkdirLocal, Download:
		survivingLocal[a.RelPath] = true
		survivingRemote[a.RelPath] = true
	case MkdirRemote, Upload:
		survivingLocal[a.RelPath] = true
		survivingRemote[a.RelPath] = true
	case MarkSynced:
		if a.Local != nil {
			survivingLocal[a.RelPath] = true
		}
		if a.Remote != nil {
			survivingRemote[a.RelPath] = true
		}
	case RecordConflict:
		if a.Local != nil {
			survivingLocal[a.RelPath] = true
		}
		if a.Remote != nil {
			survivingRemote[a.RelPath] = true
		}
	case AutoRenameLocalConflict:
		if a.TargetRelPath != "" {
			survivingLocal[a.TargetRelPath] = true
		}
		if a.Remote != nil {
			survivingRemote[a.RelPath] = true
		}
	case AutoRenameRemoteConflict:
		if a.TargetRelPath != "" {
			survivingRemote[a.TargetRelPath] = true
		}
		if a.Local != nil {
			survivingLocal[a.RelPath] = true
		}
	}
}

func hasSurvivingDescendant(dir string, surviving map[string]bool, caseInsensitive bool) bool {
	prefix := pathKey(dir, caseInsensitive) + "/"
	for p := range surviving {
		if strings.HasPrefix(pathKey(p, caseInsensitive), prefix) {
			return true
		}
	}
	return false
}

func actionPhase(kind ActionKind) int {
	switch kind {
	case MkdirLocal, MkdirRemote:
		return 1
	case MoveLocal, MoveRemote:
		return 2
	case AutoRenameLocalConflict, AutoRenameRemoteConflict:
		return 3
	case Upload, Download:
		return 4
	case RecordConflict, MarkSynced, SkipUnsyncProtected:
		return 5
	case DeleteLocal, DeleteRemote:
		return 6
	default:
		return 7
	}
}

func actionKindRank(kind ActionKind) int {
	switch kind {
	case MkdirLocal:
		return 1
	case MkdirRemote:
		return 2
	case MoveLocal:
		return 3
	case MoveRemote:
		return 4
	case AutoRenameLocalConflict:
		return 5
	case AutoRenameRemoteConflict:
		return 6
	case Upload:
		return 7
	case Download:
		return 8
	case RecordConflict:
		return 9
	case MarkSynced:
		return 10
	case SkipUnsyncProtected:
		return 11
	case DeleteLocal:
		return 12
	case DeleteRemote:
		return 13
	default:
		return 99
	}
}

func affectsLocalSide(k ActionKind) bool {
	switch k {
	case MkdirLocal, MoveLocal, AutoRenameLocalConflict, Download, DeleteLocal:
		return true
	default:
		return false
	}
}

func affectsRemoteSide(k ActionKind) bool {
	switch k {
	case MkdirRemote, MoveRemote, AutoRenameRemoteConflict, Upload, DeleteRemote:
		return true
	default:
		return false
	}
}

func isCreateOrTransferKind(k ActionKind) bool {
	switch k {
	case MkdirLocal, MkdirRemote, Upload, Download:
		return true
	default:
		return false
	}
}

func compareActionsPriority(a, b Action) int {
	pa, pb := actionPhase(a.Kind), actionPhase(b.Kind)
	if pa != pb {
		return pa - pb
	}
	da, db := pathDepth(a.RelPath), pathDepth(b.RelPath)
	if pa == 6 {
		// Deletes run bottom-up (deepest paths first).
		if da != db {
			return db - da
		}
	} else if da != db {
		// Creations/moves/transfers run top-down (shallowest paths first).
		return da - db
	}
	ka, kb := actionKindRank(a.Kind), actionKindRank(b.Kind)
	if ka != kb {
		return ka - kb
	}
	if c := strings.Compare(a.RelPath, b.RelPath); c != 0 {
		return c
	}
	return strings.Compare(a.TargetRelPath, b.TargetRelPath)
}

// sortActions orders actions topologically while keeping deterministic phase/depth tie-breaking.
func sortActions(actions []Action) []Action {
	n := len(actions)
	if n <= 1 {
		return slices.Clone(actions)
	}

	// Pre-sort by base priority so indices reflect canonical order.
	sortedInput := slices.Clone(actions)
	slices.SortFunc(sortedInput, compareActionsPriority)

	adj := make([][]int, n)
	indeg := make([]int, n)
	addEdge := func(from, to int) {
		if from == to {
			return
		}
		if slices.Contains(adj[from], to) {
			return
		}
		adj[from] = append(adj[from], to)
		indeg[to]++
	}

	// Precompute which directories/paths are themselves being deleted on each side so Delete(child)
	// inside a moved directory only precedes Move when the destination itself is being replaced.
	deletedLocalSet := make(map[string]bool)
	deletedRemoteSet := make(map[string]bool)
	for _, a := range sortedInput {
		if a.Kind == DeleteLocal {
			deletedLocalSet[a.RelPath] = true
		} else if a.Kind == DeleteRemote {
			deletedRemoteSet[a.RelPath] = true
		}
	}

	for i := 0; i < n; i++ {
		ai := sortedInput[i]
		for j := 0; j < n; j++ {
			if i == j {
				continue
			}
			aj := sortedInput[j]

			// Mkdir precedes descendants on the same side (top-down creations and transfers into new dirs).
			if ai.Kind == MkdirLocal && affectsLocalSide(aj.Kind) {
				target := aj.RelPath
				if aj.Kind == MoveLocal && aj.TargetRelPath != "" {
					target = aj.TargetRelPath
				}
				if isStrictAncestor(ai.RelPath, target) {
					addEdge(i, j)
				}
			}
			if ai.Kind == MkdirRemote && affectsRemoteSide(aj.Kind) {
				target := aj.RelPath
				if aj.Kind == MoveRemote && aj.TargetRelPath != "" {
					target = aj.TargetRelPath
				}
				if isStrictAncestor(ai.RelPath, target) {
					addEdge(i, j)
				}
			}

			// Moves precede creates/transfers/auto-renames/conflicts at the freed source path (or inside moved dir).
			if ai.Kind == MoveLocal {
				if (isCreateOrTransferKind(aj.Kind) && affectsLocalSide(aj.Kind)) || aj.Kind == AutoRenameLocalConflict {
					if aj.RelPath == ai.RelPath || (ai.IsDir && isStrictAncestor(ai.RelPath, aj.RelPath)) {
						addEdge(i, j)
					}
				}
				if aj.Kind == MoveLocal {
					// Staging move (P0 -> tmp) creates tmp before (tmp -> P1) consumes tmp.
					if isStagingTempRelPath(ai.TargetRelPath) && aj.RelPath == ai.TargetRelPath {
						addEdge(i, j)
					}
					// Move out of destination before moving into destination (b -> c before a -> b),
					// except when aj is creating a staging temp path.
					if ai.RelPath == aj.TargetRelPath && !isStagingTempRelPath(aj.TargetRelPath) {
						addEdge(i, j)
					}
					// Parent dir move precedes child move from or into the moved subtree.
					if ai.IsDir && !isStagingTempRelPath(ai.TargetRelPath) &&
						(isStrictAncestor(ai.TargetRelPath, aj.RelPath) || isStrictAncestor(ai.TargetRelPath, aj.TargetRelPath)) {
						addEdge(i, j)
					}
				}
				// MoveLocal precedes non-delete operations at its destination or inside a moved dir's destination.
				if (aj.Kind == MkdirLocal || aj.Kind == Upload || aj.Kind == Download || aj.Kind == RecordConflict || aj.Kind == AutoRenameLocalConflict || aj.Kind == MarkSynced) &&
					!isStagingTempRelPath(ai.TargetRelPath) &&
					(aj.RelPath == ai.TargetRelPath || (ai.IsDir && isStrictAncestor(ai.TargetRelPath, aj.RelPath))) {
					addEdge(i, j)
				}
				if ai.IsDir && !isStagingTempRelPath(ai.TargetRelPath) && aj.Kind == DeleteLocal && isStrictAncestor(ai.TargetRelPath, aj.RelPath) && !deletedLocalSet[ai.TargetRelPath] {
					addEdge(i, j)
				}
			}
			if ai.Kind == MoveRemote {
				if (isCreateOrTransferKind(aj.Kind) && affectsRemoteSide(aj.Kind)) || aj.Kind == AutoRenameRemoteConflict {
					if aj.RelPath == ai.RelPath || (ai.IsDir && isStrictAncestor(ai.RelPath, aj.RelPath)) {
						addEdge(i, j)
					}
				}
				if aj.Kind == MoveRemote {
					if isStagingTempRelPath(ai.TargetRelPath) && aj.RelPath == ai.TargetRelPath {
						addEdge(i, j)
					}
					if ai.RelPath == aj.TargetRelPath && !isStagingTempRelPath(aj.TargetRelPath) {
						addEdge(i, j)
					}
					if ai.IsDir && !isStagingTempRelPath(ai.TargetRelPath) &&
						(isStrictAncestor(ai.TargetRelPath, aj.RelPath) || isStrictAncestor(ai.TargetRelPath, aj.TargetRelPath)) {
						addEdge(i, j)
					}
				}
				if (aj.Kind == MkdirRemote || aj.Kind == Download || aj.Kind == Upload || aj.Kind == RecordConflict || aj.Kind == AutoRenameLocalConflict || aj.Kind == AutoRenameRemoteConflict || aj.Kind == MarkSynced) &&
					!isStagingTempRelPath(ai.TargetRelPath) &&
					(aj.RelPath == ai.TargetRelPath || (ai.IsDir && isStrictAncestor(ai.TargetRelPath, aj.RelPath))) {
					addEdge(i, j)
				}
				if ai.IsDir && !isStagingTempRelPath(ai.TargetRelPath) && aj.Kind == DeleteRemote && isStrictAncestor(ai.TargetRelPath, aj.RelPath) && !deletedRemoteSet[ai.TargetRelPath] {
					addEdge(i, j)
				}
			}

			// AutoRename frees RelPath before Download/Upload/Mkdir overwrites it.
			if ai.Kind == AutoRenameLocalConflict && (aj.Kind == Download || aj.Kind == MkdirLocal) && aj.RelPath == ai.RelPath {
				addEdge(i, j)
			}
			if ai.Kind == AutoRenameRemoteConflict && (aj.Kind == Upload || aj.Kind == MkdirRemote) && aj.RelPath == ai.RelPath {
				addEdge(i, j)
			}

			// Type-replacement or overwrite deletes precede creates/moves targeting the freed slot.
			if ai.Kind == DeleteLocal && affectsLocalSide(aj.Kind) {
				if aj.Kind == DeleteLocal {
					if isStrictAncestor(aj.RelPath, ai.RelPath) {
						addEdge(i, j)
					}
				} else if aj.Kind == MoveLocal {
					dest := aj.TargetRelPath
					if isSameOrDescendant(ai.RelPath, dest) || (isStrictAncestor(dest, ai.RelPath) && deletedLocalSet[dest]) {
						addEdge(i, j)
					}
				} else {
					if isSameOrDescendant(ai.RelPath, aj.RelPath) || isSameOrDescendant(aj.RelPath, ai.RelPath) {
						addEdge(i, j)
					}
				}
			}
			if ai.Kind == DeleteRemote && affectsRemoteSide(aj.Kind) {
				if aj.Kind == DeleteRemote {
					if isStrictAncestor(aj.RelPath, ai.RelPath) {
						addEdge(i, j)
					}
				} else if aj.Kind == MoveRemote {
					dest := aj.TargetRelPath
					if isSameOrDescendant(ai.RelPath, dest) || (isStrictAncestor(dest, ai.RelPath) && deletedRemoteSet[dest]) {
						addEdge(i, j)
					}
				} else {
					if isSameOrDescendant(ai.RelPath, aj.RelPath) || isSameOrDescendant(aj.RelPath, ai.RelPath) {
						addEdge(i, j)
					}
				}
			}
		}
	}

	// Kahn topological sort selecting the lowest-priority-index available node.
	done := make([]bool, n)
	out := make([]Action, 0, n)
	for len(out) < n {
		pick := -1
		for i := 0; i < n; i++ {
			if !done[i] && indeg[i] == 0 {
				pick = i
				break
			}
		}
		if pick == -1 {
			// Cycle fallback: pick first remaining node in canonical priority order.
			for i := 0; i < n; i++ {
				if !done[i] {
					pick = i
					break
				}
			}
		}
		done[pick] = true
		out = append(out, sortedInput[pick])
		for _, nxt := range adj[pick] {
			if !done[nxt] && indeg[nxt] > 0 {
				indeg[nxt]--
			}
		}
	}
	return out
}
