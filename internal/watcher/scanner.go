package watcher

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"insync-alt/internal/ignore"
	"insync-alt/internal/pathutil"
)

// LocalEntry describes a file or directory discovered during a stat-only local tree scan.
type LocalEntry struct {
	RelPath     string
	NormKey     string
	IsDir       bool
	Size        int64
	ModTime     time.Time
	LocalFileID string
	ContentHash string
}

// ScanWarning describes a non-fatal condition (skipped symlink/reparse point or unreadable entry)
// encountered while scanning or watching a local tree.
type ScanWarning struct {
	RelPath string
	Reason  string
	Err     error
}

// ComputeSHA256 streams the file at path and returns its lowercase hex SHA-256 digest.
func ComputeSHA256(path string) (string, error) {
	if strings.TrimSpace(path) == "" {
		return "", errors.New("watcher: empty file path")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("watcher: open %q: %w", path, err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("watcher: stat %q: %w", path, err)
	}
	if info.IsDir() {
		return "", fmt.Errorf("watcher: cannot hash directory %q", path)
	}

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("watcher: read %q: %w", path, err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// ScanLocalTree walks localRoot without computing content hashes, skipping symlinks/reparse
// points and ignored paths while recording non-fatal access errors as ScanWarnings.
func ScanLocalTree(ctx context.Context, localRoot string, matcher *ignore.Matcher) ([]LocalEntry, []ScanWarning, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if strings.TrimSpace(localRoot) == "" {
		return nil, nil, errors.New("watcher: empty localRoot")
	}

	rootInfo, err := os.Stat(localRoot)
	if err != nil {
		return nil, nil, fmt.Errorf("watcher: stat root %q: %w", localRoot, err)
	}
	if !rootInfo.IsDir() {
		return nil, nil, fmt.Errorf("watcher: localRoot %q is not a directory", localRoot)
	}

	return scanFS(ctx, os.DirFS(localRoot), matcher, func(rawRel string) (string, error) {
		return FileID(filepath.Join(localRoot, filepath.FromSlash(rawRel)))
	})
}

func scanFS(
	ctx context.Context,
	fsys fs.FS,
	matcher *ignore.Matcher,
	fileIDFn func(rawRel string) (string, error),
) ([]LocalEntry, []ScanWarning, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if fsys == nil {
		return nil, nil, errors.New("watcher: nil filesystem")
	}
	if matcher != nil && matcher.IsSyncignoreDir("") {
		return nil, nil, nil
	}

	var entries []LocalEntry
	var warnings []ScanWarning

	err := fs.WalkDir(fsys, ".", func(walkPath string, d fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkPath == "." {
			if walkErr != nil {
				return walkErr
			}
			return nil
		}

		relPath, normErr := pathutil.NormalizeRelPath(walkPath)
		if normErr != nil {
			warnings = append(warnings, ScanWarning{
				RelPath: walkPath,
				Reason:  "invalid relative path",
				Err:     normErr,
			})
			return skipEntry(d)
		}

		if walkErr != nil {
			warnings = append(warnings, ScanWarning{
				RelPath: relPath,
				Reason:  warningReason(walkErr),
				Err:     walkErr,
			})
			return nil
		}

		isDir := d.IsDir()
		if isIgnoredRelPath(matcher, relPath, isDir) {
			return skipEntry(d)
		}

		if skip, reason := isReparseOrSpecial(d.Type()); skip {
			warnings = append(warnings, ScanWarning{
				RelPath: relPath,
				Reason:  reason,
			})
			return skipEntry(d)
		}

		info, err := d.Info()
		if err != nil {
			warnings = append(warnings, ScanWarning{
				RelPath: relPath,
				Reason:  warningReason(err),
				Err:     err,
			})
			return skipEntry(d)
		}

		if skip, reason := isReparseOrSpecial(info.Mode()); skip {
			warnings = append(warnings, ScanWarning{
				RelPath: relPath,
				Reason:  reason,
			})
			return skipEntry(d)
		}

		var fid string
		if fileIDFn != nil {
			fid, err = fileIDFn(walkPath)
			if err != nil {
				warnings = append(warnings, ScanWarning{
					RelPath: relPath,
					Reason:  warningReason(err),
					Err:     err,
				})
				return skipEntry(d)
			}
		}

		size := info.Size()
		if isDir {
			size = 0
		}
		entries = append(entries, LocalEntry{
			RelPath:     relPath,
			NormKey:     pathutil.NormKey(relPath),
			IsDir:       isDir,
			Size:        size,
			ModTime:     info.ModTime().UTC(),
			LocalFileID: fid,
		})
		return nil
	})
	if err != nil {
		return nil, nil, err
	}

	slices.SortFunc(entries, func(a, b LocalEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return entries, warnings, nil
}

func skipEntry(d fs.DirEntry) error {
	if d != nil && d.IsDir() {
		return fs.SkipDir
	}
	return nil
}

func isReparseOrSpecial(mode fs.FileMode) (bool, string) {
	if mode&fs.ModeSymlink != 0 {
		return true, "symlink skipped"
	}
	if mode&fs.ModeIrregular != 0 {
		return true, "reparse point skipped"
	}
	if mode&fs.ModeDir == 0 && !mode.IsRegular() {
		return true, "unsupported file type"
	}
	return false, ""
}

func isIgnoredRelPath(matcher *ignore.Matcher, relPath string, isDir bool) bool {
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
	// Check ancestor directories with isDir=true so directory-only rules prune descendants consistently.
	for i := 0; i < len(relPath); i++ {
		if relPath[i] == '/' && matcher.ShouldIgnore(relPath[:i], true) {
			return true
		}
	}
	return matcher.ShouldIgnore(relPath, isDir)
}

func warningReason(err error) string {
	switch {
	case errors.Is(err, fs.ErrPermission):
		return "permission denied"
	case errors.Is(err, fs.ErrNotExist):
		return "not found"
	default:
		return "access failed"
	}
}
