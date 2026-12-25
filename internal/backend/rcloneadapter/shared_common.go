package rcloneadapter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"time"
	"unicode"

	"insync-alt/internal/backend"
	"insync-alt/internal/pathutil"

	"golang.org/x/text/unicode/norm"
)

type sharedTopItem struct {
	RawName     string
	VirtualName string
	RemoteID    string
	IsDir       bool
	Entry       backend.RemoteEntry
	DriveID     string
	DriveType   string
	TargetID    string
	ResourceKey string
	PreviewURL  string
}

func sanitizeTopLevelSegment(rawName, fallbackID string) string {
	s := norm.NFC.String(rawName)
	s = strings.Map(func(r rune) rune {
		if r == 0 {
			return -1
		}
		if r == '/' || r == '\\' || r == ':' {
			return '_'
		}
		return r
	}, s)
	if s == "" || s == "." || s == ".." {
		s = sanitizeIDForPath(fallbackID)
	}
	if s == "" || s == "." || s == ".." {
		return "untitled"
	}
	return s
}

func sanitizeIDForPath(id string) string {
	return strings.Map(func(r rune) rune {
		if r == 0 {
			return -1
		}
		switch r {
		case '/', '\\', ':':
			return '_'
		default:
			return r
		}
	}, strings.TrimSpace(id))
}

func shortRemoteID8(id string) string {
	var b strings.Builder
	count := 0
	for _, r := range id {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			count++
			if count >= 8 {
				break
			}
		}
	}
	return b.String()
}

func formatDisambiguatedName(cleanName string, isDir bool, tag string) string {
	if isDir {
		return fmt.Sprintf("%s [%s]", cleanName, tag)
	}
	ext := path.Ext(cleanName)
	stem := strings.TrimSuffix(cleanName, ext)
	if ext == cleanName {
		// Keep dotfiles like ".gitignore" intact without splitting on the leading dot.
		stem = cleanName
		ext = ""
	}
	return fmt.Sprintf("%s [%s]%s", stem, tag, ext)
}

func disambiguateTopLevelNames(items []sharedTopItem) []sharedTopItem {
	if len(items) == 0 {
		return nil
	}

	type groupedItem struct {
		item      sharedTopItem
		cleanName string
	}

	groups := make(map[string][]groupedItem, len(items))
	var groupKeys []string
	for _, it := range items {
		clean := sanitizeTopLevelSegment(it.RawName, it.RemoteID)
		k := pathutil.NormKey(clean)
		if _, exists := groups[k]; !exists {
			groupKeys = append(groupKeys, k)
		}
		groups[k] = append(groups[k], groupedItem{item: it, cleanName: clean})
	}
	slices.Sort(groupKeys)

	usedNormKeys := make(map[string]bool, len(items))
	out := make([]sharedTopItem, 0, len(items))

	// First pass: assign clean names for non-colliding groups so multi-item groups
	// avoid colliding with an existing literal "<name> [<id>]" item.
	for _, k := range groupKeys {
		grp := groups[k]
		if len(grp) != 1 {
			continue
		}
		g := grp[0]
		g.item.VirtualName = g.cleanName
		g.item.Entry.RelPath = g.cleanName
		g.item.Entry.NormKey = pathutil.NormKey(g.cleanName)
		usedNormKeys[g.item.Entry.NormKey] = true
		out = append(out, g.item)
	}

	// Second pass: disambiguate colliding groups deterministically by RemoteID.
	for _, k := range groupKeys {
		grp := groups[k]
		if len(grp) < 2 {
			continue
		}
		slices.SortFunc(grp, func(a, b groupedItem) int {
			if c := strings.Compare(a.item.RemoteID, b.item.RemoteID); c != 0 {
				return c
			}
			return strings.Compare(a.cleanName, b.cleanName)
		})

		shortCounts := make(map[string]int, len(grp))
		shorts := make([]string, len(grp))
		for i, g := range grp {
			s := shortRemoteID8(g.item.RemoteID)
			shorts[i] = s
			if s != "" {
				shortCounts[s]++
			}
		}

		for i, g := range grp {
			tag := shorts[i]
			fullTag := sanitizeIDForPath(g.item.RemoteID)
			if tag == "" || shortCounts[tag] > 1 {
				tag = fullTag
			}
			if tag == "" {
				tag = fmt.Sprintf("%d", i+1)
			}

			candidate := formatDisambiguatedName(g.cleanName, g.item.IsDir, tag)
			if usedNormKeys[pathutil.NormKey(candidate)] && fullTag != "" && fullTag != tag {
				candidate = formatDisambiguatedName(g.cleanName, g.item.IsDir, fullTag)
			}
			for suffix := 2; usedNormKeys[pathutil.NormKey(candidate)]; suffix++ {
				candidate = formatDisambiguatedName(g.cleanName, g.item.IsDir, fmt.Sprintf("%s_%d", tag, suffix))
			}

			normKey := pathutil.NormKey(candidate)
			usedNormKeys[normKey] = true
			g.item.VirtualName = candidate
			g.item.Entry.RelPath = candidate
			g.item.Entry.NormKey = normKey
			out = append(out, g.item)
		}
	}

	slices.SortFunc(out, func(a, b sharedTopItem) int {
		if c := strings.Compare(a.Entry.RelPath, b.Entry.RelPath); c != 0 {
			return c
		}
		return strings.Compare(a.RemoteID, b.RemoteID)
	})
	return out
}

func pruneIncludePaths(includePaths []string, caseInsensitive bool) []string {
	if len(includePaths) == 0 {
		return nil
	}
	var rels []string
	for _, p := range includePaths {
		rel, err := pathutil.NormalizeRelPath(p)
		if err != nil || rel == "" {
			continue
		}
		rels = append(rels, rel)
	}
	if len(rels) == 0 {
		return nil
	}
	slices.Sort(rels)

	keyFor := func(rel string) string {
		if caseInsensitive {
			return pathutil.NormKey(rel)
		}
		return rel
	}

	byKey := make(map[string]string, len(rels))
	for _, rel := range rels {
		k := keyFor(rel)
		if _, exists := byKey[k]; !exists {
			byKey[k] = rel
		}
	}

	out := make([]string, 0, len(byKey))
	for k, rel := range byKey {
		hasAncestor := false
		for i := 0; i < len(k); i++ {
			if k[i] == '/' {
				if _, ok := byKey[k[:i]]; ok {
					hasAncestor = true
					break
				}
			}
		}
		if !hasAncestor {
			out = append(out, rel)
		}
	}
	slices.Sort(out)
	return out
}

func joinRemoteRel(root, rel string) string {
	switch {
	case root == "":
		return rel
	case rel == "":
		return root
	default:
		return root + "/" + rel
	}
}

func listTargetsGeneric(
	ctx context.Context,
	store backend.RemoteStore,
	remoteRoot string,
	includePaths []string,
	caseInsensitive bool,
) ([]backend.RemoteEntry, error) {
	root, err := normalizeRemoteRoot(remoteRoot)
	if err != nil {
		return nil, err
	}
	targets := pruneIncludePaths(includePaths, caseInsensitive)
	if len(targets) == 0 {
		return nil, nil
	}

	keyFor := func(rel string) string {
		if caseInsensitive {
			return pathutil.NormKey(rel)
		}
		return rel
	}

	seen := make(map[string]struct{})
	seenAncestors := make(map[string]struct{})
	var out []backend.RemoteEntry
	addEntry := func(e backend.RemoteEntry) {
		if e.RelPath == "" {
			return
		}
		k := keyFor(e.RelPath)
		if _, ok := seen[k]; ok {
			return
		}
		seen[k] = struct{}{}
		out = append(out, e)
	}

	for _, incPath := range targets {
		fullInc := joinRemoteRel(root, incPath)
		entry, err := store.Stat(ctx, fullInc)
		if errors.Is(err, backend.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if entry.RelPath == "" {
			entry.RelPath = fullInc
			entry.NormKey = pathutil.NormKey(fullInc)
		}
		addEntry(entry)

		if entry.IsDir {
			sub, err := store.List(ctx, fullInc)
			if err != nil && !errors.Is(err, backend.ErrNotFound) {
				return nil, err
			}
			for _, item := range sub {
				addEntry(item)
			}
		}

		dir := path.Dir(incPath)
		if dir == "." || dir == "" {
			continue
		}
		parts := strings.Split(dir, "/")
		for i := 1; i <= len(parts); i++ {
			ancRel := strings.Join(parts[:i], "/")
			fullAnc := joinRemoteRel(root, ancRel)
			ancKey := keyFor(fullAnc)
			if _, ok := seenAncestors[ancKey]; ok {
				continue
			}
			seenAncestors[ancKey] = struct{}{}
			if _, ok := seen[ancKey]; ok {
				continue
			}
			ancEntry, ancErr := store.Stat(ctx, fullAnc)
			if errors.Is(ancErr, backend.ErrNotFound) {
				addEntry(backend.RemoteEntry{
					RelPath: fullAnc,
					NormKey: pathutil.NormKey(fullAnc),
					IsDir:   true,
				})
				continue
			}
			if ancErr != nil {
				return nil, ancErr
			}
			if ancEntry.RelPath == "" {
				ancEntry.RelPath = fullAnc
				ancEntry.NormKey = pathutil.NormKey(fullAnc)
			}
			if ancEntry.IsDir {
				addEntry(ancEntry)
			}
		}
	}

	slices.SortFunc(out, func(a, b backend.RemoteEntry) int {
		if c := strings.Compare(a.RelPath, b.RelPath); c != 0 {
			return c
		}
		return strings.Compare(a.RemoteID, b.RemoteID)
	})
	return out, nil
}

type rangeDownloadMeta struct {
	Size    int64
	ModTime time.Time
	Entry   backend.RemoteEntry
}

type rangeDownloadOps struct {
	Stat func(ctx context.Context) (rangeDownloadMeta, error)
	Open func(ctx context.Context, startOffset, totalSize int64) (io.ReadCloser, error)
}

func downloadWithRangeResume(
	ctx context.Context,
	rel string,
	w io.Writer,
	progress backend.ProgressFunc,
	ops rangeDownloadOps,
) (backend.RemoteEntry, error) {
	if w == nil {
		return backend.RemoteEntry{}, errors.New("rcloneadapter: download writer must not be nil")
	}

	meta, err := ops.Stat(ctx)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	totalSize := meta.Size
	origModTime := meta.ModTime
	latestEntry := meta.Entry

	pw := &progressWriter{
		w:        w,
		total:    totalSize,
		progress: progress,
	}

	resumes := 0
	for {
		rc, err := ops.Open(ctx, pw.written, totalSize)
		if err != nil {
			return backend.RemoteEntry{}, err
		}

		_, copyErr := io.Copy(pw, rc)
		closeErr := rc.Close()
		if copyErr == nil {
			if closeErr != nil {
				return backend.RemoteEntry{}, mapError(closeErr)
			}
			if totalSize >= 0 && pw.written != totalSize {
				return backend.RemoteEntry{}, fmt.Errorf("%w: short download for %q: got %d, want %d", backend.ErrTransient, rel, pw.written, totalSize)
			}
			break
		}

		if pw.writeErr != nil {
			return backend.RemoteEntry{}, copyErr
		}
		mapped := mapError(copyErr)
		if !errors.Is(mapped, backend.ErrTransient) || ctx.Err() != nil ||
			pw.written <= 0 || totalSize <= pw.written || resumes >= maxRangeResumes {
			return backend.RemoteEntry{}, mapped
		}

		fresh, statErr := ops.Stat(ctx)
		if statErr != nil {
			return backend.RemoteEntry{}, statErr
		}
		if fresh.Size != totalSize || !fresh.ModTime.Equal(origModTime) {
			return backend.RemoteEntry{}, fmt.Errorf("%w: remote object changed during download resume for %q", backend.ErrTransient, rel)
		}
		latestEntry = fresh.Entry
		resumes++
	}

	if totalSize == 0 && progress != nil {
		progress(0, 0)
	}
	return latestEntry, nil
}
