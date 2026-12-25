package ignore

import (
	"context"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"insync-alt/internal/pathutil"
)

const maxGitignoreBytes = 1 << 20 // 1 MiB safety limit per .gitignore file.

type scopedRuleSet struct {
	dirRel string
	rules  ruleSet
}

// LoadMatcher scans localRoot top-down when RespectGitignore or RespectSyncignore is enabled,
// collecting .gitignore rules and .syncignore directory markers into an immutable Matcher.
// Ignored subtrees are pruned before descending.
func LoadMatcher(ctx context.Context, localRoot string, opts Options) (*Matcher, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if (!opts.RespectGitignore && !opts.RespectSyncignore) || strings.TrimSpace(localRoot) == "" {
		return NewMatcherWithOptions(opts)
	}

	defRules := compileRuleSet(defaultRules)
	globalRules := compileRuleSet(opts.GlobalRules)
	mappingRules := compileRuleSet(opts.MappingRules)

	var (
		gitignoreFiles  map[string][]string
		gitignoreStamps map[string]FileStamp
		syncignoreDirs  []string
		stack           []scopedRuleSet
	)
	if opts.RespectGitignore {
		gitignoreFiles = make(map[string][]string)
		gitignoreStamps = make(map[string]FileStamp)
	}

	evalDirWithStack := func(dirRel string) bool {
		probe := dirRel + "/"
		ignored := defRules.apply(probe, false)
		ignored = globalRules.apply(probe, ignored)
		for _, sc := range stack {
			subProbe := probe
			if sc.dirRel != "" {
				subProbe = strings.TrimPrefix(dirRel, sc.dirRel+"/") + "/"
			}
			ignored = sc.rules.apply(subProbe, ignored)
		}
		return mappingRules.apply(probe, ignored)
	}

	var walk func(dirAbs, dirRel string) error
	walk = func(dirAbs, dirRel string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries, err := os.ReadDir(dirAbs)
		if err != nil {
			if dirRel == "" {
				return err
			}
			return nil
		}

		var giFileName string
		hasSyncignore := false
		for _, d := range entries {
			if d.IsDir() || !d.Type().IsRegular() {
				continue
			}
			name := d.Name()
			if opts.RespectSyncignore && matchBaseName(name, SyncignoreFileName, opts.CaseInsensitive) {
				hasSyncignore = true
				break
			}
			if opts.RespectGitignore && giFileName == "" && matchBaseName(name, GitignoreFileName, opts.CaseInsensitive) {
				giFileName = name
			}
		}

		if hasSyncignore {
			syncignoreDirs = append(syncignoreDirs, dirRel)
			return nil
		}

		pushed := false
		if opts.RespectGitignore && giFileName != "" {
			if lines, stamp, ok := readGitignoreFile(filepath.Join(dirAbs, giFileName)); ok {
				gitignoreFiles[dirRel] = lines
				gitignoreStamps[dirRel] = stamp
				stack = append(stack, scopedRuleSet{
					dirRel: dirRel,
					rules:  compileRuleSet(lines),
				})
				pushed = true
			}
		}
		if pushed {
			defer func() {
				stack = stack[:len(stack)-1]
			}()
		}

		for _, d := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if !d.IsDir() {
				continue
			}
			if d.Type()&(fs.ModeSymlink|fs.ModeIrregular) != 0 {
				continue
			}
			name := d.Name()
			if pathutil.IsStagingTempName(name) || isHardcodedIgnoredSeg(name) {
				continue
			}
			rawChild := name
			if dirRel != "" {
				rawChild = dirRel + "/" + name
			}
			childRel, normErr := pathutil.NormalizeRelPath(rawChild)
			if normErr != nil {
				continue
			}
			if evalDirWithStack(childRel) {
				continue
			}
			if err := walk(filepath.Join(dirAbs, name), childRel); err != nil {
				return err
			}
		}
		return nil
	}

	if err := walk(localRoot, ""); err != nil {
		return nil, err
	}

	opts.GitignoreFiles = gitignoreFiles
	opts.GitignoreStamps = gitignoreStamps
	opts.SyncignoreDirs = syncignoreDirs
	return NewMatcherWithOptions(opts)
}

func readGitignoreFile(path string) ([]string, FileStamp, bool) {
	f, err := os.Open(path)
	if err != nil {
		return nil, FileStamp{}, false
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, FileStamp{}, false
	}
	data, err := io.ReadAll(io.LimitReader(f, maxGitignoreBytes))
	if err != nil {
		return nil, FileStamp{}, false
	}
	stamp := FileStamp{
		Size:      info.Size(),
		ModTimeNS: info.ModTime().UTC().UnixNano(),
	}
	return strings.Split(string(data), "\n"), stamp, true
}
