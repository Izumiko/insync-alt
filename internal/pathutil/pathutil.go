package pathutil

import (
	"errors"
	"fmt"
	"path"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

const (
	stagingTempPrefix = ".insync-alt.tmp."
	conflictTimeLayout = "2006-01-02 150405"
)

var (
	errEmptyRelPath   = errors.New("pathutil: relative path cannot be empty")
	errInvalidRelPath = errors.New("pathutil: invalid relative path")
)

func isASCIIAlpha(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func hasWindowsDrivePrefix(p string) bool {
	return len(p) >= 2 && isASCIIAlpha(p[0]) && p[1] == ':'
}

// NormalizeRelPath validates a relative sync path and normalizes it to UTF-8 NFC with '/' separators.
func NormalizeRelPath(p string) (string, error) {
	if p == "" {
		return "", errEmptyRelPath
	}
	if !utf8.ValidString(p) || strings.ContainsRune(p, '\x00') {
		return "", fmt.Errorf("%w: %q", errInvalidRelPath, p)
	}

	s := strings.ReplaceAll(p, "\\", "/")
	if strings.HasPrefix(s, "/") || hasWindowsDrivePrefix(s) {
		return "", fmt.Errorf("%w: absolute path %q", errInvalidRelPath, p)
	}

	for _, seg := range strings.Split(s, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: parent traversal in %q", errInvalidRelPath, p)
		}
	}

	cleaned := path.Clean(s)
	if cleaned == "" || cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("%w: %q", errInvalidRelPath, p)
	}

	return norm.NFC.String(cleaned), nil
}

// NormKey returns the canonical case-folded UTF-8 NFC key for a relative path.
func NormKey(relPath string) string {
	s := strings.ReplaceAll(relPath, "\\", "/")
	return strings.ToLower(norm.NFC.String(s))
}

func cleanOverlapPath(p string, caseInsensitive bool) string {
	s := strings.ReplaceAll(p, "\\", "/")
	c := path.Clean(s)
	if len(c) == 2 && hasWindowsDrivePrefix(c) {
		c += "/"
	}
	c = norm.NFC.String(c)
	if caseInsensitive {
		c = strings.ToLower(c)
	}
	return c
}

// PathsOverlap reports whether a and b are identical or one is an ancestor directory of the other.
func PathsOverlap(a, b string, caseInsensitive bool) bool {
	if a == "" || b == "" {
		return false
	}
	ca := cleanOverlapPath(a, caseInsensitive)
	cb := cleanOverlapPath(b, caseInsensitive)
	if ca == cb {
		return true
	}
	prefix := func(p string) string {
		return strings.TrimSuffix(p, "/") + "/"
	}
	return strings.HasPrefix(cb, prefix(ca)) || strings.HasPrefix(ca, prefix(cb))
}

func sanitizeHostname(hostname string) string {
	cleaned := strings.Map(func(r rune) rune {
		if r < 0x20 {
			return -1
		}
		switch r {
		case '<', '>', ':', '"', '/', '\\', '|', '?', '*':
			return -1
		default:
			return r
		}
	}, hostname)
	cleaned = strings.TrimSpace(cleaned)
	if cleaned == "" {
		return "host"
	}
	return norm.NFC.String(cleaned)
}

func conflictName(relPath, label string, ts time.Time, exists func(string) bool) string {
	s := norm.NFC.String(strings.ReplaceAll(relPath, "\\", "/"))
	dir := path.Dir(s)
	base := path.Base(s)
	ext := path.Ext(base)
	stem := strings.TrimSuffix(base, ext)
	if ext == base {
		// Dotfile without secondary extension (e.g. ".gitignore"): keep full name as stem.
		stem = base
		ext = ""
	}

	baseStem := fmt.Sprintf("%s (%s %s)", stem, label, ts.Format(conflictTimeLayout))
	makeCandidate := func(suffix string) string {
		name := baseStem + suffix + ext
		if dir == "." || dir == "" {
			return name
		}
		return dir + "/" + name
	}

	cand := makeCandidate("")
	if exists == nil || !exists(cand) {
		return cand
	}
	for i := 2; ; i++ {
		cand = makeCandidate(fmt.Sprintf("_%d", i))
		if !exists(cand) {
			return cand
		}
	}
}

// LocalConflictName formats a two-way auto_rename conflict path without ':' characters,
// appending _2, _3, ... before the extension when exists reports a collision.
func LocalConflictName(relPath, hostname string, ts time.Time, exists func(string) bool) string {
	return conflictName(relPath, "conflict "+sanitizeHostname(hostname), ts, exists)
}

// CloudConflictName formats a backup-mode cloud conflict path without ':' characters,
// appending _2, _3, ... before the extension when exists reports a collision.
func CloudConflictName(relPath string, ts time.Time, exists func(string) bool) string {
	return conflictName(relPath, "cloud conflict", ts, exists)
}

// IsStagingTempName reports whether baseName matches the staging temp filename pattern ".insync-alt.tmp.<uuid>".
func IsStagingTempName(baseName string) bool {
	return strings.HasPrefix(baseName, stagingTempPrefix) &&
		len(baseName) > len(stagingTempPrefix) &&
		!strings.ContainsAny(baseName, "/\\")
}
