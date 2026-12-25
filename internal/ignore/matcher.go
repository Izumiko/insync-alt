package ignore

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"maps"
	"slices"
	"strings"

	gitignore "github.com/sabhiram/go-gitignore"
	"golang.org/x/text/unicode/norm"

	"insync-alt/internal/pathutil"
)

const (
	// GitignoreFileName is the per-directory gitignore rule filename.
	GitignoreFileName = ".gitignore"
	// SyncignoreFileName is the marker filename indicating a directory should be ignored.
	SyncignoreFileName = ".syncignore"
)

var defaultRules = []string{
	".insync-alt.tmp.*",
	".dropbox",
	".dropbox.attr",
	"~$*",
	".~*",
	".DS_Store",
	"Thumbs.db",
	"desktop.ini",
}

var defaultOSJunkLower = map[string]struct{}{
	".ds_store":   {},
	"thumbs.db":   {},
	"desktop.ini": {},
}

// DefaultRules returns a copy of the built-in ignore patterns.
func DefaultRules() []string {
	out := make([]string, len(defaultRules))
	copy(out, defaultRules)
	return out
}

// Options configures a multi-layer Matcher combining built-in defaults, global rules,
// optional per-directory .gitignore files, optional .syncignore directory markers,
// and mapping-specific override rules.
type Options struct {
	GlobalRules       []string
	MappingRules      []string
	RespectGitignore  bool
	RespectSyncignore bool
	CaseInsensitive   bool
	GitignoreFiles    map[string][]string  // normalized dirRel ("" for root) -> raw lines
	GitignoreStamps   map[string]FileStamp // normalized dirRel ("" for root) -> size/mtime when loaded from disk
	SyncignoreDirs    []string             // normalized dirRel ("" for root)
}

// FileStamp captures the size and nanosecond modtime of a .gitignore file when loaded from disk.
type FileStamp struct {
	Size      int64
	ModTimeNS int64
}

type compiledRule struct {
	gi     *gitignore.GitIgnore
	negate bool
}

type ruleSet []compiledRule

func (rs ruleSet) apply(probe string, ignored bool) bool {
	for _, r := range rs {
		if r.gi != nil && r.gi.MatchesPath(probe) {
			ignored = !r.negate
		}
	}
	return ignored
}

// Matcher evaluates default, global, .gitignore, .syncignore, and mapping ignore rules
// against normalized relative paths.
type Matcher struct {
	defaultRules      ruleSet
	globalRules       ruleSet
	mappingRules      ruleSet
	gitignores        map[string]ruleSet
	gitignoreStamps   map[string]FileStamp
	syncignoreDirs    map[string]struct{}
	respectGitignore  bool
	respectSyncignore bool
	caseInsensitive   bool
	fingerprint       string
}

func escapeNonGlobMeta(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	escaped := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if escaped {
			b.WriteByte(ch)
			escaped = false
			continue
		}
		if ch == '\\' {
			b.WriteByte(ch)
			escaped = true
			continue
		}
		switch ch {
		case '$', '+', '(', ')', '{', '}', '|':
			b.WriteByte('\\')
		}
		b.WriteByte(ch)
	}
	return b.String()
}

// normalizePositivePattern anchors relative patterns containing a non-trailing '/' to their rule root,
// escapes regex metacharacters, and ensures go-gitignore treats the line as a positive matcher.
func normalizePositivePattern(body string) string {
	if body == "" {
		return ""
	}
	if strings.HasPrefix(body, "!") || strings.HasPrefix(body, "#") {
		body = `\` + body
	}
	bodyNoTrail := strings.TrimSuffix(body, "/")
	if strings.Contains(bodyNoTrail, "/") && !strings.HasPrefix(body, "/") && !strings.HasPrefix(body, "**/") {
		body = "/" + body
	}
	return escapeNonGlobMeta(norm.NFC.String(body))
}

func compileRuleSet(lines []string) ruleSet {
	if len(lines) == 0 {
		return nil
	}
	rules := make(ruleSet, 0, len(lines))
	for _, line := range lines {
		raw := strings.TrimPrefix(strings.TrimRight(line, "\r"), "\uFEFF")
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}

		negate := false
		body := trimmed
		if strings.HasPrefix(body, "!") {
			negate = true
			body = body[1:]
		}
		if body == "" {
			continue
		}

		positive := normalizePositivePattern(body)
		if positive == "" {
			continue
		}
		rules = append(rules, compiledRule{
			gi:     gitignore.CompileIgnoreLines(positive),
			negate: negate,
		})
	}
	return rules
}

func normalizeSlashRel(relPath string) string {
	s := strings.ReplaceAll(relPath, "\\", "/")
	s = strings.TrimLeft(s, "/")
	s = strings.TrimPrefix(s, "./")
	s = strings.TrimRight(s, "/")
	if s == "" || s == "." {
		return ""
	}
	return norm.NFC.String(s)
}

func dirKey(relPath string, caseInsensitive bool) string {
	s := normalizeSlashRel(relPath)
	if s == "" {
		return ""
	}
	if caseInsensitive {
		return strings.ToLower(s)
	}
	return s
}

func matchBaseName(name, target string, caseInsensitive bool) bool {
	if caseInsensitive {
		return strings.EqualFold(name, target)
	}
	return name == target
}

// IsControlFileName reports whether a file basename is .gitignore or .syncignore.
func IsControlFileName(name string, caseInsensitive bool) bool {
	return matchBaseName(name, GitignoreFileName, caseInsensitive) ||
		matchBaseName(name, SyncignoreFileName, caseInsensitive)
}

// NewMatcher compiles DefaultRules followed by customLines into a Matcher.
func NewMatcher(customLines []string) (*Matcher, error) {
	return NewMatcherWithOptions(Options{
		MappingRules: customLines,
	})
}

// NewMatcherWithOptions compiles all rule layers and .syncignore directory markers into an immutable Matcher.
func NewMatcherWithOptions(opts Options) (*Matcher, error) {
	m := &Matcher{
		defaultRules:      compileRuleSet(defaultRules),
		globalRules:       compileRuleSet(opts.GlobalRules),
		mappingRules:      compileRuleSet(opts.MappingRules),
		respectGitignore:  opts.RespectGitignore,
		respectSyncignore: opts.RespectSyncignore,
		caseInsensitive:   opts.CaseInsensitive,
	}

	var canonicalGitignore map[string][]string
	if opts.RespectGitignore {
		if opts.GitignoreStamps != nil {
			m.gitignoreStamps = make(map[string]FileStamp, len(opts.GitignoreStamps))
			for rawDir, st := range opts.GitignoreStamps {
				m.gitignoreStamps[dirKey(rawDir, opts.CaseInsensitive)] = st
			}
		}
		if len(opts.GitignoreFiles) > 0 {
			m.gitignores = make(map[string]ruleSet, len(opts.GitignoreFiles))
			canonicalGitignore = make(map[string][]string, len(opts.GitignoreFiles))
			for rawDir, lines := range opts.GitignoreFiles {
				k := dirKey(rawDir, opts.CaseInsensitive)
				m.gitignores[k] = compileRuleSet(lines)
				canonicalGitignore[k] = lines
			}
		}
	}

	var canonicalSyncignore []string
	if opts.RespectSyncignore && len(opts.SyncignoreDirs) > 0 {
		m.syncignoreDirs = make(map[string]struct{}, len(opts.SyncignoreDirs))
		for _, rawDir := range opts.SyncignoreDirs {
			k := dirKey(rawDir, opts.CaseInsensitive)
			if _, exists := m.syncignoreDirs[k]; !exists {
				m.syncignoreDirs[k] = struct{}{}
				canonicalSyncignore = append(canonicalSyncignore, k)
			}
		}
		slices.Sort(canonicalSyncignore)
	}

	m.fingerprint = computeFingerprint(opts, canonicalGitignore, canonicalSyncignore)
	return m, nil
}

func computeFingerprint(opts Options, canonicalGitignore map[string][]string, canonicalSyncignore []string) string {
	h := sha256.New()
	writeBool := func(b bool) {
		if b {
			_, _ = h.Write([]byte{1})
		} else {
			_, _ = h.Write([]byte{0})
		}
	}
	var lenBuf [8]byte
	writeStr := func(s string) {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(s)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(s))
	}
	writeLines := func(lines []string) {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(lines)))
		_, _ = h.Write(lenBuf[:])
		for _, line := range lines {
			writeStr(line)
		}
	}

	writeBool(opts.RespectGitignore)
	writeBool(opts.RespectSyncignore)
	writeBool(opts.CaseInsensitive)
	writeLines(opts.GlobalRules)
	writeLines(opts.MappingRules)

	giDirs := slices.Sorted(maps.Keys(canonicalGitignore))
	binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(giDirs)))
	_, _ = h.Write(lenBuf[:])
	for _, dir := range giDirs {
		writeStr(dir)
		writeLines(canonicalGitignore[dir])
	}

	writeLines(canonicalSyncignore)
	return hex.EncodeToString(h.Sum(nil))
}

func (m *Matcher) evalPath(normRel string, isDir bool) bool {
	probe := normRel
	if isDir {
		probe += "/"
	}
	ignored := m.defaultRules.apply(probe, false)
	ignored = m.globalRules.apply(probe, ignored)

	if m.respectGitignore && len(m.gitignores) > 0 {
		if rs, ok := m.gitignores[""]; ok {
			ignored = rs.apply(probe, ignored)
		}
		for i := 0; i < len(normRel); i++ {
			if normRel[i] != '/' {
				continue
			}
			anc := normRel[:i]
			if rs, ok := m.gitignores[dirKey(anc, m.caseInsensitive)]; ok {
				subProbe := normRel[i+1:]
				if isDir {
					subProbe += "/"
				}
				ignored = rs.apply(subProbe, ignored)
			}
		}
	}

	return m.mappingRules.apply(probe, ignored)
}

func isHardcodedIgnoredSeg(seg string) bool {
	if pathutil.IsStagingTempName(seg) {
		return true
	}
	_, ok := defaultOSJunkLower[strings.ToLower(seg)]
	return ok
}

// ShouldIgnore reports whether relPath should be ignored.
func (m *Matcher) ShouldIgnore(relPath string, isDir bool) bool {
	s := normalizeSlashRel(relPath)
	if s == "" {
		return false
	}

	for _, seg := range strings.Split(s, "/") {
		if isHardcodedIgnoredSeg(seg) {
			return true
		}
	}

	if m == nil {
		return false
	}

	if m.respectSyncignore {
		if _, ok := m.syncignoreDirs[""]; ok {
			return true
		}
	}

	for i := 0; i < len(s); i++ {
		if s[i] != '/' {
			continue
		}
		anc := s[:i]
		if m.respectSyncignore {
			if _, ok := m.syncignoreDirs[dirKey(anc, m.caseInsensitive)]; ok {
				return true
			}
		}
		if m.evalPath(anc, true) {
			return true
		}
	}

	if isDir && m.respectSyncignore {
		if _, ok := m.syncignoreDirs[dirKey(s, m.caseInsensitive)]; ok {
			return true
		}
	}

	return m.evalPath(s, isDir)
}

// IsSyncignoreDir reports whether dirRel contains a .syncignore marker when .syncignore handling is enabled.
func (m *Matcher) IsSyncignoreDir(dirRel string) bool {
	if m == nil || !m.respectSyncignore || len(m.syncignoreDirs) == 0 {
		return false
	}
	_, ok := m.syncignoreDirs[dirKey(dirRel, m.caseInsensitive)]
	return ok
}

// RespectGitignore reports whether .gitignore parsing is enabled on this Matcher.
func (m *Matcher) RespectGitignore() bool {
	return m != nil && m.respectGitignore
}

// RespectSyncignore reports whether .syncignore folder exclusion is enabled on this Matcher.
func (m *Matcher) RespectSyncignore() bool {
	return m != nil && m.respectSyncignore
}

// Equal reports whether m and other have identical effective ignore rules, options, and .syncignore markers.
func (m *Matcher) Equal(other *Matcher) bool {
	if m == other {
		return true
	}
	if m == nil || other == nil {
		return false
	}
	return m.fingerprint == other.fingerprint
}

// IsControlFile reports whether relPath names an active .gitignore or .syncignore file for this Matcher.
func (m *Matcher) IsControlFile(relPath string) bool {
	if m == nil || (!m.respectGitignore && !m.respectSyncignore) {
		return false
	}
	s := normalizeSlashRel(relPath)
	if s == "" {
		return false
	}
	base := s
	if idx := strings.LastIndexByte(s, '/'); idx >= 0 {
		base = s[idx+1:]
	}
	if m.respectGitignore && matchBaseName(base, GitignoreFileName, m.caseInsensitive) {
		return true
	}
	if m.respectSyncignore && matchBaseName(base, SyncignoreFileName, m.caseInsensitive) {
		return true
	}
	return false
}

// IsFreshGitignore reports whether a non-ignored .gitignore at relPath matches the
// size and modification time observed when this Matcher was loaded from disk.
func (m *Matcher) IsFreshGitignore(relPath string, size, modTimeNS int64) bool {
	if m == nil || !m.respectGitignore || m.gitignoreStamps == nil {
		return true
	}
	s := normalizeSlashRel(relPath)
	if s == "" {
		return true
	}
	dir := ""
	if idx := strings.LastIndexByte(s, '/'); idx >= 0 {
		dir = s[:idx]
	}
	st, ok := m.gitignoreStamps[dirKey(dir, m.caseInsensitive)]
	return ok && st.Size == size && st.ModTimeNS == modTimeNS
}
