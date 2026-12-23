package ignore

import (
	"strings"

	gitignore "github.com/sabhiram/go-gitignore"
	"golang.org/x/text/unicode/norm"

	"insync-alt/internal/pathutil"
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

// Matcher evaluates default and custom .gitignore-style ignore rules against normalized relative paths.
type Matcher struct {
	gi *gitignore.GitIgnore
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

// normalizePatternLine anchors relative patterns containing a non-trailing '/' to the sync root,
// matching standard .gitignore semantics when passed to go-gitignore.
func normalizePatternLine(line string) string {
	trimmed := strings.TrimSpace(strings.TrimRight(line, "\r"))
	if trimmed == "" || strings.HasPrefix(trimmed, "#") {
		return line
	}

	negate := false
	body := trimmed
	if strings.HasPrefix(body, "!") {
		negate = true
		body = body[1:]
	}

	bodyNoTrail := strings.TrimSuffix(body, "/")
	if strings.Contains(bodyNoTrail, "/") && !strings.HasPrefix(body, "/") && !strings.HasPrefix(body, "**/") {
		body = "/" + body
	}

	body = escapeNonGlobMeta(norm.NFC.String(body))
	if negate {
		return "!" + body
	}
	return body
}

// NewMatcher compiles DefaultRules followed by customLines into a Matcher.
func NewMatcher(customLines []string) (*Matcher, error) {
	lines := make([]string, 0, len(defaultRules)+len(customLines))
	for _, line := range defaultRules {
		lines = append(lines, normalizePatternLine(line))
	}
	for _, line := range customLines {
		lines = append(lines, normalizePatternLine(line))
	}
	return &Matcher{
		gi: gitignore.CompileIgnoreLines(lines...),
	}, nil
}

// ShouldIgnore reports whether relPath should be ignored.
func (m *Matcher) ShouldIgnore(relPath string, isDir bool) bool {
	s := strings.ReplaceAll(relPath, "\\", "/")
	s = strings.TrimLeft(s, "/")
	s = strings.TrimPrefix(s, "./")
	s = strings.TrimRight(s, "/")
	if s == "" {
		return false
	}
	s = norm.NFC.String(s)

	for _, seg := range strings.Split(s, "/") {
		if pathutil.IsStagingTempName(seg) {
			return true
		}
		if _, ok := defaultOSJunkLower[strings.ToLower(seg)]; ok {
			return true
		}
	}

	if m == nil || m.gi == nil {
		return false
	}

	probe := s
	if isDir {
		probe += "/"
	}
	return m.gi.MatchesPath(probe)
}
