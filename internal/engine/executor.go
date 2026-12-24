package engine

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"golang.org/x/text/unicode/norm"

	"insync-alt/internal/backend"
	"insync-alt/internal/ignore"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/planner"
	"insync-alt/internal/state"
	"insync-alt/internal/watcher"
)

var errLocalVanished = errors.New("engine: local file vanished or changed mid-transfer")

type executorDeps struct {
	store             *state.Store
	batch             *state.BatchWriter
	bus               *ProgressBus
	backoff           BackoffPolicy
	workerCount       int
	hostname          string
	caseInsensitiveFS bool
	now               func() time.Time
}

type executionSession struct {
	deps       executorDeps
	mapping    state.Mapping
	remoteRoot string
	remote     backend.RemoteStore

	mu              sync.Mutex
	baseMap         map[string]state.Entry
	stagedBaseTrees map[string][]state.Entry
	needsRescan     bool
	unsyncWarnings  map[string]string
}

func newExecutionSession(
	deps executorDeps,
	mapping state.Mapping,
	remote backend.RemoteStore,
	base []state.Entry,
	unsyncWarnings map[string]string,
) *executionSession {
	baseMap := make(map[string]state.Entry, len(base))
	for _, b := range base {
		baseMap[b.RelPath] = b
	}
	if unsyncWarnings == nil {
		unsyncWarnings = make(map[string]string)
	}
	return &executionSession{
		deps:            deps,
		mapping:         mapping,
		remoteRoot:      normalizeRemoteRoot(mapping.RemoteRoot),
		remote:          remote,
		baseMap:         baseMap,
		stagedBaseTrees: make(map[string][]state.Entry),
		unsyncWarnings:  unsyncWarnings,
	}
}

func (s *executionSession) execute(ctx context.Context, actions []planner.Action) (bool, error) {
	defer func() {
		_ = s.deps.batch.Flush(context.Background())
		s.deps.bus.ClearMappingTransfers(s.mapping.ID)
	}()

	var transferBatch []planner.Action
	flushBatch := func() error {
		if len(transferBatch) == 0 {
			return nil
		}
		err := s.runTransferBatch(ctx, transferBatch)
		transferBatch = transferBatch[:0]
		return err
	}

	for _, act := range actions {
		if err := ctx.Err(); err != nil {
			return s.needsRescan, err
		}
		if act.Kind == planner.Upload || act.Kind == planner.Download {
			transferBatch = append(transferBatch, act)
			continue
		}
		if err := flushBatch(); err != nil {
			return s.needsRescan, err
		}
		if err := s.runSequentialAction(ctx, act); err != nil {
			return s.needsRescan, err
		}
	}

	if err := flushBatch(); err != nil {
		return s.needsRescan, err
	}
	return s.needsRescan, nil
}

func (s *executionSession) runTransferBatch(ctx context.Context, actions []planner.Action) error {
	workers := s.deps.workerCount
	if workers <= 0 {
		workers = 1
	}
	if workers > len(actions) {
		workers = len(actions)
	}

	batchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var next atomic.Int64
	var errOnce sync.Once
	var firstErr error

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				idx := int(next.Add(1) - 1)
				if idx >= len(actions) {
					return
				}
				if batchCtx.Err() != nil {
					return
				}
				if err := s.runTransfer(batchCtx, actions[idx]); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}
	wg.Wait()
	return firstErr
}

func (s *executionSession) runTransfer(ctx context.Context, act planner.Action) error {
	switch act.Kind {
	case planner.Upload:
		err := s.executeUpload(ctx, act.RelPath)
		if errors.Is(err, errLocalVanished) {
			s.markNeedsRescan()
			return nil
		}
		return err
	case planner.Download:
		return s.executeDownload(ctx, act.RelPath, act.RelPath, act.Remote)
	default:
		return fmt.Errorf("engine: unexpected transfer action %q", act.Kind)
	}
}

func (s *executionSession) runSequentialAction(ctx context.Context, act planner.Action) error {
	switch act.Kind {
	case planner.MkdirLocal:
		return s.executeMkdirLocal(ctx, act)
	case planner.MkdirRemote:
		return s.executeMkdirRemote(ctx, act)
	case planner.MoveLocal:
		return s.executeMoveLocal(ctx, act)
	case planner.MoveRemote:
		return s.executeMoveRemote(ctx, act)
	case planner.AutoRenameLocalConflict:
		return s.executeAutoRenameLocalConflict(ctx, act)
	case planner.AutoRenameRemoteConflict:
		return s.executeAutoRenameRemoteConflict(ctx, act)
	case planner.RecordConflict:
		return s.executeRecordConflict(ctx, act)
	case planner.MarkSynced:
		return s.executeMarkSynced(ctx, act)
	case planner.SkipUnsyncProtected:
		return s.executeSkipUnsyncProtected(ctx, act)
	case planner.DeleteLocal:
		return s.executeDeleteLocal(ctx, act)
	case planner.DeleteRemote:
		return s.executeDeleteRemote(ctx, act)
	default:
		return fmt.Errorf("engine: unsupported action kind %q", act.Kind)
	}
}

func (s *executionSession) markNeedsRescan() {
	s.mu.Lock()
	s.needsRescan = true
	s.mu.Unlock()
}

func (s *executionSession) executeMkdirLocal(ctx context.Context, act planner.Action) error {
	dirAbs := localAbsPath(s.mapping.LocalRoot, act.RelPath)
	if err := os.MkdirAll(dirAbs, 0o755); err != nil {
		return fmt.Errorf("mkdir local %q: %w", act.RelPath, err)
	}
	info, err := os.Stat(dirAbs)
	if err != nil {
		return fmt.Errorf("stat local dir %q: %w", act.RelPath, err)
	}
	fid, err := watcher.FileID(dirAbs)
	if err != nil {
		return fmt.Errorf("fileid local dir %q: %w", act.RelPath, err)
	}

	var remID, remETag string
	var remMtime int64
	if act.Remote != nil {
		remID = act.Remote.RemoteID
		remETag = act.Remote.ETag
		remMtime = toUnixNano(act.Remote.ModTime)
	}

	entry := state.Entry{
		MappingID:     s.mapping.ID,
		RelPath:       act.RelPath,
		Kind:          state.EntryKindDir,
		LocalFileID:   fid,
		RemoteID:      remID,
		LocalMtimeNS:  toUnixNano(info.ModTime()),
		RemoteMtimeNS: remMtime,
		RemoteETag:    remETag,
		SyncState:     "synced",
		UpdatedAt:     s.deps.now().UTC(),
	}
	return s.upsertBase(ctx, entry)
}

func (s *executionSession) executeMkdirRemote(ctx context.Context, act planner.Action) error {
	remPath := joinRemoteRel(s.remoteRoot, act.RelPath)
	var remEntry backend.RemoteEntry
	if err := withRetry(ctx, s.deps.backoff, func() error {
		var err error
		remEntry, err = s.remote.Mkdir(ctx, remPath)
		return err
	}); err != nil {
		return fmt.Errorf("mkdir remote %q: %w", act.RelPath, err)
	}

	var localID string
	var localMtime int64
	if act.Local != nil {
		localID = act.Local.LocalFileID
		localMtime = toUnixNano(act.Local.ModTime)
	} else if diskPath, err := resolveExistingLocalPath(s.mapping.LocalRoot, act.RelPath); err == nil {
		if info, stErr := os.Stat(diskPath); stErr == nil {
			localMtime = toUnixNano(info.ModTime())
		}
		if fid, fErr := watcher.FileID(diskPath); fErr == nil {
			localID = fid
		}
	}

	entry := state.Entry{
		MappingID:     s.mapping.ID,
		RelPath:       act.RelPath,
		Kind:          state.EntryKindDir,
		LocalFileID:   localID,
		RemoteID:      remEntry.RemoteID,
		LocalMtimeNS:  localMtime,
		RemoteMtimeNS: toUnixNano(remEntry.ModTime),
		RemoteETag:    remEntry.ETag,
		SyncState:     "synced",
		UpdatedAt:     s.deps.now().UTC(),
	}
	return s.upsertBase(ctx, entry)
}

func (s *executionSession) executeUpload(ctx context.Context, relPath string) error {
	diskPath, err := resolveExistingLocalPath(s.mapping.LocalRoot, relPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errLocalVanished
		}
		return fmt.Errorf("resolve upload path %q: %w", relPath, err)
	}

	remPath := joinRemoteRel(s.remoteRoot, relPath)
	var (
		remEntry  backend.RemoteEntry
		stBefore  os.FileInfo
		localHash string
		localID   string
	)
	defer s.deps.bus.CompleteTransfer(s.mapping.ID, relPath)

	err = withRetry(ctx, s.deps.backoff, func() error {
		f, openErr := os.Open(diskPath)
		if openErr != nil {
			if errors.Is(openErr, os.ErrNotExist) {
				return errLocalVanished
			}
			return openErr
		}
		defer f.Close()

		info, statErr := f.Stat()
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				return errLocalVanished
			}
			return statErr
		}
		if info.IsDir() {
			return fmt.Errorf("upload target %q is a directory", relPath)
		}
		stBefore = info

		fid, fidErr := watcher.FileID(diskPath)
		if fidErr != nil {
			if errors.Is(fidErr, os.ErrNotExist) {
				return errLocalVanished
			}
			return fidErr
		}
		localID = fid

		hasher := sha256.New()
		reader := io.TeeReader(f, hasher)
		progressCb := func(written, total int64) {
			if total <= 0 {
				total = stBefore.Size()
			}
			s.deps.bus.PublishProgress(TransferItemProgress{
				MappingID:        s.mapping.ID,
				RelPath:          relPath,
				Direction:        "upload",
				BytesTransferred: written,
				TotalBytes:       total,
			})
		}

		uploaded, upErr := s.remote.Upload(ctx, remPath, reader, stBefore.Size(), stBefore.ModTime().UTC(), progressCb)
		if upErr != nil {
			return upErr
		}
		remEntry = uploaded
		localHash = hex.EncodeToString(hasher.Sum(nil))
		return nil
	})
	if err != nil {
		if errors.Is(err, errLocalVanished) {
			return errLocalVanished
		}
		return fmt.Errorf("upload %q: %w", relPath, err)
	}

	stAfter, statErr := os.Stat(diskPath)
	if statErr != nil || stAfter.Size() != stBefore.Size() || !stAfter.ModTime().Equal(stBefore.ModTime()) {
		return errLocalVanished
	}

	entry := state.Entry{
		MappingID:     s.mapping.ID,
		RelPath:       relPath,
		Kind:          state.EntryKindFile,
		LocalFileID:   localID,
		RemoteID:      remEntry.RemoteID,
		Size:          stBefore.Size(),
		LocalMtimeNS:  toUnixNano(stBefore.ModTime()),
		RemoteMtimeNS: toUnixNano(remEntry.ModTime),
		ContentHash:   localHash,
		RemoteETag:    remEntry.ETag,
		SyncState:     "synced",
		UpdatedAt:     s.deps.now().UTC(),
	}
	return s.upsertBase(ctx, entry)
}

func (s *executionSession) executeDownload(ctx context.Context, remoteRelPath, localRelPath string, hint *backend.RemoteEntry) error {
	remPath := joinRemoteRel(s.remoteRoot, remoteRelPath)
	dstPath := localAbsPath(s.mapping.LocalRoot, localRelPath)
	defer s.deps.bus.CompleteTransfer(s.mapping.ID, localRelPath)

	var (
		remEntry       backend.RemoteEntry
		downloadedHash string
		bytesWritten   int64
	)

	err := withRetry(ctx, s.deps.backoff, func() error {
		tmpPath := filepath.Join(s.mapping.LocalRoot, ".insync-alt.tmp."+uuid.NewString())
		cleanupTmp := true
		defer func() {
			if cleanupTmp {
				_ = os.Remove(tmpPath)
			}
		}()

		f, openErr := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if openErr != nil {
			return openErr
		}

		hasher := sha256.New()
		cw := &countingWriter{w: io.MultiWriter(f, hasher)}
		progressCb := func(written, total int64) {
			if total <= 0 && hint != nil {
				total = hint.Size
			}
			s.deps.bus.PublishProgress(TransferItemProgress{
				MappingID:        s.mapping.ID,
				RelPath:          localRelPath,
				Direction:        "download",
				BytesTransferred: written,
				TotalBytes:       total,
			})
		}

		meta, dlErr := s.remote.Download(ctx, remPath, cw, progressCb)
		closeErr := f.Close()
		if dlErr != nil {
			return dlErr
		}
		if closeErr != nil {
			return closeErr
		}

		sum := hex.EncodeToString(hasher.Sum(nil))
		if meta.Size >= 0 && cw.n != meta.Size {
			return fmt.Errorf("download size mismatch for %q: got %d, want %d: %w", remoteRelPath, cw.n, meta.Size, backend.ErrTransient)
		}
		if meta.ContentHash != "" && sum != meta.ContentHash {
			return fmt.Errorf("download sha256 mismatch for %q: %w", remoteRelPath, backend.ErrTransient)
		}

		if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
			return err
		}

		// If an NFD alias exists on disk at a different raw byte path, remove it once tmp is verified.
		if existing, exErr := resolveExistingLocalPath(s.mapping.LocalRoot, localRelPath); exErr == nil && existing != dstPath {
			_ = os.Remove(existing)
		}
		if err := os.Rename(tmpPath, dstPath); err != nil {
			return err
		}
		cleanupTmp = false
		remEntry = meta
		downloadedHash = sum
		bytesWritten = cw.n
		return nil
	})
	if err != nil {
		return fmt.Errorf("download %q -> %q: %w", remoteRelPath, localRelPath, err)
	}

	info, err := os.Stat(dstPath)
	if err != nil {
		return fmt.Errorf("stat downloaded %q: %w", localRelPath, err)
	}
	fid, err := watcher.FileID(dstPath)
	if err != nil {
		return fmt.Errorf("fileid downloaded %q: %w", localRelPath, err)
	}

	size := info.Size()
	if size == 0 && bytesWritten > 0 {
		size = bytesWritten
	}

	entry := state.Entry{
		MappingID:     s.mapping.ID,
		RelPath:       localRelPath,
		Kind:          state.EntryKindFile,
		LocalFileID:   fid,
		RemoteID:      remEntry.RemoteID,
		Size:          size,
		LocalMtimeNS:  toUnixNano(info.ModTime()),
		RemoteMtimeNS: toUnixNano(remEntry.ModTime),
		ContentHash:   downloadedHash,
		RemoteETag:    remEntry.ETag,
		SyncState:     "synced",
		UpdatedAt:     s.deps.now().UTC(),
	}
	return s.upsertBase(ctx, entry)
}

func (s *executionSession) executeMoveLocal(ctx context.Context, act planner.Action) error {
	fromStaging := isStagingRelPath(act.RelPath)
	toStaging := isStagingRelPath(act.TargetRelPath)

	srcAbs, err := resolveExistingLocalPath(s.mapping.LocalRoot, act.RelPath)
	if err != nil {
		return fmt.Errorf("resolve local move source %q: %w", act.RelPath, err)
	}
	dstAbs := localAbsPath(s.mapping.LocalRoot, act.TargetRelPath)
	if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
		return fmt.Errorf("mkdir local move parent %q: %w", act.TargetRelPath, err)
	}

	var staged []state.Entry
	if act.IsDir && toStaging {
		staged = s.snapshotBaseSubtree(act.RelPath)
	}

	if err := os.Rename(srcAbs, dstAbs); err != nil {
		return fmt.Errorf("rename local %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
	}

	if toStaging {
		if act.IsDir {
			s.mu.Lock()
			s.stagedBaseTrees[act.TargetRelPath] = staged
			s.mu.Unlock()
			for _, oldEntry := range staged {
				if err := s.deleteBase(ctx, oldEntry.RelPath); err != nil {
					return err
				}
			}
		}
		return nil
	}

	info, err := os.Stat(dstAbs)
	if err != nil {
		return fmt.Errorf("stat local move dest %q: %w", act.TargetRelPath, err)
	}
	fid, err := watcher.FileID(dstAbs)
	if err != nil {
		return fmt.Errorf("fileid local move dest %q: %w", act.TargetRelPath, err)
	}

	if act.IsDir {
		return s.migrateMovedDirBase(ctx, act, fromStaging, true, fid, info.ModTime())
	}

	if !fromStaging && act.RelPath != act.TargetRelPath {
		if err := s.deleteBase(ctx, act.RelPath); err != nil {
			return err
		}
	}

	entry := buildMovedBaseEntry(s.mapping.ID, act, s.deps.now().UTC())
	entry.LocalFileID = fid
	entry.Size = info.Size()
	entry.LocalMtimeNS = toUnixNano(info.ModTime())
	return s.upsertBase(ctx, entry)
}

func (s *executionSession) executeMoveRemote(ctx context.Context, act planner.Action) error {
	fromStaging := isStagingRelPath(act.RelPath)
	toStaging := isStagingRelPath(act.TargetRelPath)
	remFrom := joinRemoteRel(s.remoteRoot, act.RelPath)
	remTo := joinRemoteRel(s.remoteRoot, act.TargetRelPath)

	var staged []state.Entry
	if act.IsDir && toStaging {
		staged = s.snapshotBaseSubtree(act.RelPath)
	}

	remEntry, err := s.moveRemoteWithFallback(ctx, remFrom, remTo, act.IsDir)
	if err != nil {
		return fmt.Errorf("move remote %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
	}

	if toStaging {
		if act.IsDir {
			s.mu.Lock()
			s.stagedBaseTrees[act.TargetRelPath] = staged
			s.mu.Unlock()
			for _, oldEntry := range staged {
				if err := s.deleteBase(ctx, oldEntry.RelPath); err != nil {
					return err
				}
			}
		}
		return nil
	}

	if act.IsDir {
		if err := s.migrateMovedDirBase(ctx, act, fromStaging, false, remEntry.RemoteID, remEntry.ModTime); err != nil {
			return err
		}
		if !s.remote.Capabilities().SupportsHash {
			s.refreshMovedRemoteDirETags(ctx, act.TargetRelPath, remTo)
		}
		return nil
	}

	if !fromStaging && act.RelPath != act.TargetRelPath {
		if err := s.deleteBase(ctx, act.RelPath); err != nil {
			return err
		}
	}

	entry := buildMovedBaseEntry(s.mapping.ID, act, s.deps.now().UTC())
	entry.RemoteID = remEntry.RemoteID
	entry.RemoteMtimeNS = toUnixNano(remEntry.ModTime)
	entry.RemoteETag = remEntry.ETag
	if remEntry.ContentHash != "" {
		entry.ContentHash = remEntry.ContentHash
	}
	return s.upsertBase(ctx, entry)
}

func (s *executionSession) moveRemoteWithFallback(ctx context.Context, remFrom, remTo string, isDir bool) (backend.RemoteEntry, error) {
	if s.remote.Capabilities().SupportsServerMove {
		var moved backend.RemoteEntry
		err := withRetry(ctx, s.deps.backoff, func() error {
			var mErr error
			moved, mErr = s.remote.Move(ctx, remFrom, remTo)
			return mErr
		})
		return moved, err
	}
	if isDir {
		return backend.RemoteEntry{}, errors.New("server move unsupported for directory")
	}

	tmpPath := filepath.Join(s.mapping.LocalRoot, ".insync-alt.tmp."+uuid.NewString())
	defer func() { _ = os.Remove(tmpPath) }()

	var meta backend.RemoteEntry
	err := withRetry(ctx, s.deps.backoff, func() error {
		f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
		if err != nil {
			return err
		}
		defer f.Close()

		dlMeta, err := s.remote.Download(ctx, remFrom, f, nil)
		if err != nil {
			return err
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		info, err := f.Stat()
		if err != nil {
			return err
		}
		meta, err = s.remote.Upload(ctx, remTo, f, info.Size(), dlMeta.ModTime, nil)
		return err
	})
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if err := withRetry(ctx, s.deps.backoff, func() error {
		delErr := s.remote.Delete(ctx, remFrom)
		if errors.Is(delErr, backend.ErrNotFound) {
			return nil
		}
		return delErr
	}); err != nil {
		return backend.RemoteEntry{}, err
	}
	return meta, nil
}

func (s *executionSession) executeAutoRenameLocalConflict(ctx context.Context, act planner.Action) error {
	// Case 1: path_case_collision (Remote entry collides with another Remote casing on case-insensitive FS).
	if act.ConflictKind == planner.ConflictPathCaseCollision && act.Local == nil && act.Remote != nil {
		if act.IsDir {
			if err := os.MkdirAll(localAbsPath(s.mapping.LocalRoot, act.TargetRelPath), 0o755); err != nil {
				return fmt.Errorf("mkdir case-collision target %q: %w", act.TargetRelPath, err)
			}
			remEntry, err := s.moveRemoteWithFallback(ctx, joinRemoteRel(s.remoteRoot, act.RelPath), joinRemoteRel(s.remoteRoot, act.TargetRelPath), true)
			if err != nil {
				return fmt.Errorf("move remote case-collision dir %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
			}
			info, err := os.Stat(localAbsPath(s.mapping.LocalRoot, act.TargetRelPath))
			if err != nil {
				return err
			}
			fid, err := watcher.FileID(localAbsPath(s.mapping.LocalRoot, act.TargetRelPath))
			if err != nil {
				return err
			}
			if err := s.upsertBase(ctx, state.Entry{
				MappingID:     s.mapping.ID,
				RelPath:       act.TargetRelPath,
				Kind:          state.EntryKindDir,
				LocalFileID:   fid,
				RemoteID:      remEntry.RemoteID,
				LocalMtimeNS:  toUnixNano(info.ModTime()),
				RemoteMtimeNS: toUnixNano(remEntry.ModTime),
				RemoteETag:    remEntry.ETag,
				SyncState:     "synced",
				UpdatedAt:     s.deps.now().UTC(),
			}); err != nil {
				return err
			}
			s.markNeedsRescan()
		} else {
			if err := s.executeDownload(ctx, act.RelPath, act.TargetRelPath, act.Remote); err != nil {
				return err
			}
			remEntry, err := s.moveRemoteWithFallback(ctx, joinRemoteRel(s.remoteRoot, act.RelPath), joinRemoteRel(s.remoteRoot, act.TargetRelPath), false)
			if err != nil {
				return fmt.Errorf("move remote case-collision file %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
			}
			if cur, ok := s.getBase(act.TargetRelPath); ok {
				cur.RemoteID = remEntry.RemoteID
				cur.RemoteMtimeNS = toUnixNano(remEntry.ModTime)
				cur.RemoteETag = remEntry.ETag
				if err := s.upsertBase(ctx, cur); err != nil {
					return err
				}
			}
		}
		return s.appendActivity(ctx, act.TargetRelPath, "conflict_auto_renamed", fmt.Sprintf("auto-renamed case collision %q -> %q", act.RelPath, act.TargetRelPath))
	}

	// Case 2: local file or dir renamed to TargetRelPath and uploaded as conflict copy.
	srcAbs, err := resolveExistingLocalPath(s.mapping.LocalRoot, act.RelPath)
	if err != nil {
		return fmt.Errorf("resolve auto-rename local source %q: %w", act.RelPath, err)
	}
	dstAbs := localAbsPath(s.mapping.LocalRoot, act.TargetRelPath)
	if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
		return err
	}
	if err := os.Rename(srcAbs, dstAbs); err != nil {
		return fmt.Errorf("rename local conflict %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
	}

	if act.IsDir {
		if err := s.uploadDirTree(ctx, act.TargetRelPath); err != nil {
			return err
		}
	} else {
		if err := s.executeUpload(ctx, act.TargetRelPath); err != nil && !errors.Is(err, errLocalVanished) {
			return err
		}
	}

	if act.ConflictKind == planner.ConflictLocalEditRemoteDelete {
		if err := s.deleteBase(ctx, act.RelPath); err != nil {
			return err
		}
	}

	return s.appendActivity(ctx, act.TargetRelPath, "conflict_auto_renamed", fmt.Sprintf("auto-renamed local conflict %q -> %q", act.RelPath, act.TargetRelPath))
}

func (s *executionSession) executeAutoRenameRemoteConflict(ctx context.Context, act planner.Action) error {
	remFrom := joinRemoteRel(s.remoteRoot, act.RelPath)
	remTo := joinRemoteRel(s.remoteRoot, act.TargetRelPath)
	if _, err := s.moveRemoteWithFallback(ctx, remFrom, remTo, act.IsDir); err != nil {
		return fmt.Errorf("auto-rename remote %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
	}
	// Do NOT record TargetRelPath in Base in backup mode: cloud conflict copy is remote-only
	// so BackupDeleteRemote=true will never delete it.
	if act.ConflictKind == planner.ConflictLocalDeleteRemoteEdit && act.Local == nil {
		if err := s.deleteBase(ctx, act.RelPath); err != nil {
			return err
		}
	}
	return s.appendActivity(ctx, act.TargetRelPath, "conflict_auto_renamed", fmt.Sprintf("auto-renamed remote conflict %q -> %q", act.RelPath, act.TargetRelPath))
}

func (s *executionSession) executeRecordConflict(ctx context.Context, act planner.Action) error {
	localJSON := "{}"
	if act.Local != nil {
		if b, err := json.Marshal(act.Local); err == nil {
			localJSON = string(b)
		}
	}
	remoteJSON := "{}"
	if act.Remote != nil {
		if b, err := json.Marshal(act.Remote); err == nil {
			remoteJSON = string(b)
		}
	}

	created, err := s.deps.store.CreateConflict(ctx, state.Conflict{
		MappingID:      s.mapping.ID,
		RelPath:        act.RelPath,
		Kind:           act.ConflictKind,
		LocalMetaJSON:  localJSON,
		RemoteMetaJSON: remoteJSON,
		Status:         state.ConflictPending,
		CreatedAt:      s.deps.now().UTC(),
	})
	if err != nil {
		return fmt.Errorf("create conflict %q: %w", act.RelPath, err)
	}
	s.deps.bus.PublishConflict(EventConflictDetected, created)
	msg := act.Reason
	if msg == "" {
		msg = fmt.Sprintf("conflict detected (%s)", act.ConflictKind)
	}
	return s.appendActivity(ctx, act.RelPath, "conflict_detected", msg)
}

func (s *executionSession) executeMarkSynced(ctx context.Context, act planner.Action) error {
	if act.Local == nil && act.Remote == nil && act.Base != nil {
		return s.deleteBase(ctx, act.RelPath)
	}
	if act.Local == nil && act.Remote == nil {
		return nil
	}

	kind := state.EntryKindFile
	if act.IsDir || (act.Local != nil && act.Local.IsDir) || (act.Remote != nil && act.Remote.IsDir) {
		kind = state.EntryKindDir
	}

	var entry state.Entry
	if act.Base != nil {
		entry = *act.Base
	}
	entry.MappingID = s.mapping.ID
	entry.RelPath = act.RelPath
	entry.Kind = kind
	entry.SyncState = "synced"
	entry.UpdatedAt = s.deps.now().UTC()

	if act.Local != nil {
		entry.LocalFileID = act.Local.LocalFileID
		entry.LocalMtimeNS = toUnixNano(act.Local.ModTime)
		if kind == state.EntryKindFile {
			entry.Size = act.Local.Size
		} else {
			entry.Size = 0
		}
		if act.Local.ContentHash != "" {
			entry.ContentHash = act.Local.ContentHash
		}
	}
	if act.Remote != nil {
		entry.RemoteID = act.Remote.RemoteID
		entry.RemoteMtimeNS = toUnixNano(act.Remote.ModTime)
		entry.RemoteETag = act.Remote.ETag
		if entry.ContentHash == "" && act.Remote.ContentHash != "" {
			entry.ContentHash = act.Remote.ContentHash
		}
		if kind == state.EntryKindFile && entry.Size == 0 {
			entry.Size = act.Remote.Size
		}
	}
	if kind == state.EntryKindFile && entry.ContentHash == "" {
		if diskPath, err := resolveExistingLocalPath(s.mapping.LocalRoot, act.RelPath); err == nil {
			if sum, hErr := watcher.ComputeSHA256(diskPath); hErr == nil {
				entry.ContentHash = sum
			}
		}
	}
	return s.upsertBase(ctx, entry)
}

func (s *executionSession) executeSkipUnsyncProtected(ctx context.Context, act planner.Action) error {
	reason := act.Reason
	if reason == "" {
		reason = "excluded folder preserved locally due to protected contents"
	}
	if prev, ok := s.unsyncWarnings[act.RelPath]; ok && prev == reason {
		return nil
	}
	s.unsyncWarnings[act.RelPath] = reason
	return s.appendActivity(ctx, act.RelPath, "warning", reason)
}

func (s *executionSession) executeDeleteLocal(ctx context.Context, act planner.Action) error {
	diskPath, err := resolveExistingLocalPath(s.mapping.LocalRoot, act.RelPath)
	if err == nil {
		// Use non-recursive os.Remove so unexpected non-empty directories are never wiped silently.
		if remErr := os.Remove(diskPath); remErr != nil && !errors.Is(remErr, os.ErrNotExist) {
			return fmt.Errorf("delete local %q: %w", act.RelPath, remErr)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("resolve delete local %q: %w", act.RelPath, err)
	}
	return s.deleteBase(ctx, act.RelPath)
}

func (s *executionSession) executeDeleteRemote(ctx context.Context, act planner.Action) error {
	remPath := joinRemoteRel(s.remoteRoot, act.RelPath)
	err := withRetry(ctx, s.deps.backoff, func() error {
		delErr := s.remote.Delete(ctx, remPath)
		if errors.Is(delErr, backend.ErrNotFound) {
			return nil
		}
		return delErr
	})
	if err != nil {
		return fmt.Errorf("delete remote %q: %w", act.RelPath, err)
	}
	return s.deleteBase(ctx, act.RelPath)
}

func (s *executionSession) uploadDirTree(ctx context.Context, rootRel string) error {
	rootAbs := localAbsPath(s.mapping.LocalRoot, rootRel)
	return filepath.WalkDir(rootAbs, func(curAbs string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.Type()&fs.ModeSymlink != 0 || d.Type()&fs.ModeIrregular != 0 {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		relOS, err := filepath.Rel(s.mapping.LocalRoot, curAbs)
		if err != nil {
			return err
		}
		rel, err := pathutil.NormalizeRelPath(relOS)
		if err != nil {
			return nil
		}
		if d.IsDir() {
			return s.executeMkdirRemote(ctx, planner.Action{RelPath: rel, IsDir: true})
		}
		err = s.executeUpload(ctx, rel)
		if errors.Is(err, errLocalVanished) {
			return nil
		}
		return err
	})
}

func (s *executionSession) snapshotBaseSubtree(rootRel string) []state.Entry {
	s.mu.Lock()
	defer s.mu.Unlock()
	prefix := rootRel + "/"
	var out []state.Entry
	for k, e := range s.baseMap {
		if k == rootRel || strings.HasPrefix(k, prefix) {
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b state.Entry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out
}

func (s *executionSession) migrateMovedDirBase(
	ctx context.Context,
	act planner.Action,
	fromStaging bool,
	localMoved bool,
	destRootID string,
	destRootMtime time.Time,
) error {
	var subtree []state.Entry
	if fromStaging {
		s.mu.Lock()
		subtree = s.stagedBaseTrees[act.RelPath]
		delete(s.stagedBaseTrees, act.RelPath)
		s.mu.Unlock()
	} else {
		subtree = s.snapshotBaseSubtree(act.RelPath)
	}

	now := s.deps.now().UTC()
	if !fromStaging && act.RelPath != act.TargetRelPath {
		for _, oldEntry := range subtree {
			if err := s.deleteBase(ctx, oldEntry.RelPath); err != nil {
				return err
			}
		}
	}

	if len(subtree) == 0 {
		rootEntry := buildMovedBaseEntry(s.mapping.ID, act, now)
		if localMoved {
			rootEntry.LocalFileID = destRootID
			rootEntry.LocalMtimeNS = toUnixNano(destRootMtime)
		} else {
			rootEntry.RemoteID = destRootID
			rootEntry.RemoteMtimeNS = toUnixNano(destRootMtime)
		}
		return s.upsertBase(ctx, rootEntry)
	}

	// Determine the original base root prefix stored inside subtree entries.
	oldRoot := act.RelPath
	if fromStaging && len(subtree) > 0 {
		oldRoot = subtree[0].RelPath
		for _, e := range subtree[1:] {
			if len(e.RelPath) < len(oldRoot) {
				oldRoot = e.RelPath
			}
		}
	}

	oldPrefix := oldRoot + "/"
	for _, oldEntry := range subtree {
		migrated := oldEntry
		if oldEntry.RelPath == oldRoot {
			migrated.RelPath = act.TargetRelPath
			if localMoved {
				migrated.LocalFileID = destRootID
				migrated.LocalMtimeNS = toUnixNano(destRootMtime)
			} else {
				migrated.RemoteID = destRootID
				migrated.RemoteMtimeNS = toUnixNano(destRootMtime)
			}
		} else {
			suffix := strings.TrimPrefix(oldEntry.RelPath, oldPrefix)
			migrated.RelPath = act.TargetRelPath + "/" + suffix
		}
		migrated.NormKey = pathutil.NormKey(migrated.RelPath)
		migrated.UpdatedAt = now
		if err := s.upsertBase(ctx, migrated); err != nil {
			return err
		}
	}
	return nil
}

func (s *executionSession) refreshMovedRemoteDirETags(ctx context.Context, localDirRel, remDirRel string) {
	var listed []backend.RemoteEntry
	if err := withRetry(ctx, s.deps.backoff, func() error {
		var err error
		listed, err = s.remote.List(ctx, remDirRel)
		return err
	}); err != nil {
		return
	}
	byRel := make(map[string]backend.RemoteEntry, len(listed))
	for _, r := range listed {
		rel, ok := trimRemoteRel(s.remoteRoot, r.RelPath)
		if !ok || rel == "" {
			continue
		}
		byRel[rel] = r
	}
	prefix := localDirRel + "/"
	for _, entry := range s.snapshotBaseSubtree(localDirRel) {
		if entry.RelPath == localDirRel || !strings.HasPrefix(entry.RelPath, prefix) {
			continue
		}
		if r, ok := byRel[entry.RelPath]; ok {
			entry.RemoteID = r.RemoteID
			entry.RemoteETag = r.ETag
			entry.RemoteMtimeNS = toUnixNano(r.ModTime)
			_ = s.upsertBase(ctx, entry)
		}
	}
}

func (s *executionSession) upsertBase(ctx context.Context, e state.Entry) error {
	e.NormKey = pathutil.NormKey(e.RelPath)
	s.mu.Lock()
	s.baseMap[e.RelPath] = e
	s.mu.Unlock()
	return s.deps.batch.EnqueueUpsert(ctx, e)
}

func (s *executionSession) deleteBase(ctx context.Context, relPath string) error {
	s.mu.Lock()
	delete(s.baseMap, relPath)
	s.mu.Unlock()
	return s.deps.batch.EnqueueDelete(ctx, s.mapping.ID, relPath)
}

func (s *executionSession) getBase(relPath string) (state.Entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.baseMap[relPath]
	return e, ok
}

func (s *executionSession) appendActivity(ctx context.Context, relPath, kind, message string) error {
	ev := state.ActivityEvent{
		MappingID: s.mapping.ID,
		RelPath:   relPath,
		Kind:      kind,
		Message:   message,
		CreatedAt: s.deps.now().UTC(),
	}
	if err := s.deps.store.AppendActivity(ctx, ev); err != nil {
		return err
	}
	s.deps.bus.PublishActivity(ev)
	return nil
}

func buildMovedBaseEntry(mappingID string, act planner.Action, now time.Time) state.Entry {
	kind := state.EntryKindFile
	if act.IsDir {
		kind = state.EntryKindDir
	}
	var e state.Entry
	if act.Base != nil {
		e = *act.Base
	}
	e.MappingID = mappingID
	e.RelPath = act.TargetRelPath
	e.Kind = kind
	e.SyncState = "synced"
	e.UpdatedAt = now
	if act.Local != nil {
		e.LocalFileID = act.Local.LocalFileID
		e.LocalMtimeNS = toUnixNano(act.Local.ModTime)
		if !act.IsDir {
			e.Size = act.Local.Size
		} else {
			e.Size = 0
		}
		if act.Local.ContentHash != "" {
			e.ContentHash = act.Local.ContentHash
		}
	}
	if act.Remote != nil {
		e.RemoteID = act.Remote.RemoteID
		e.RemoteMtimeNS = toUnixNano(act.Remote.ModTime)
		e.RemoteETag = act.Remote.ETag
		if e.ContentHash == "" && act.Remote.ContentHash != "" {
			e.ContentHash = act.Remote.ContentHash
		}
	}
	return e
}

type countingWriter struct {
	w io.Writer
	n int64
}

func (c *countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

func isStagingRelPath(relPath string) bool {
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

func localAbsPath(localRoot, relPath string) string {
	return filepath.Join(localRoot, filepath.FromSlash(relPath))
}

// resolveExistingLocalPath resolves relPath on disk, falling back to NFC segment matching
// when the filesystem stores an NFD equivalent (e.g., "Cafe\u0301.txt" vs "Café.txt").
func resolveExistingLocalPath(localRoot, relPath string) (string, error) {
	direct := localAbsPath(localRoot, relPath)
	if _, err := os.Lstat(direct); err == nil {
		return direct, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}

	cur := localRoot
	for _, seg := range strings.Split(relPath, "/") {
		if seg == "" {
			continue
		}
		cand := filepath.Join(cur, seg)
		if _, err := os.Lstat(cand); err == nil {
			cur = cand
			continue
		}
		entries, err := os.ReadDir(cur)
		if err != nil {
			return direct, os.ErrNotExist
		}
		wantNFC := norm.NFC.String(seg)
		var matched string
		for _, d := range entries {
			if norm.NFC.String(d.Name()) == wantNFC {
				matched = d.Name()
				break
			}
		}
		if matched == "" {
			return direct, os.ErrNotExist
		}
		cur = filepath.Join(cur, matched)
	}
	if _, err := os.Lstat(cur); err != nil {
		return direct, err
	}
	return cur, nil
}

// resolveExistingCaseInsensitivePath finds an on-disk entry matching relPath case-insensitively
// (and NFC-normalized) for resolving path_case_collision targets.
func resolveExistingCaseInsensitivePath(localRoot, relPath string) (string, error) {
	if p, err := resolveExistingLocalPath(localRoot, relPath); err == nil {
		return p, nil
	}
	cur := localRoot
	for _, seg := range strings.Split(relPath, "/") {
		if seg == "" {
			continue
		}
		entries, err := os.ReadDir(cur)
		if err != nil {
			return "", err
		}
		wantFold := strings.ToLower(norm.NFC.String(seg))
		var matched string
		for _, d := range entries {
			if strings.ToLower(norm.NFC.String(d.Name())) == wantFold {
				matched = d.Name()
				break
			}
		}
		if matched == "" {
			return "", os.ErrNotExist
		}
		cur = filepath.Join(cur, matched)
	}
	return cur, nil
}

func normalizeRemoteRoot(remoteRoot string) string {
	trimmed := strings.Trim(strings.ReplaceAll(strings.TrimSpace(remoteRoot), "\\", "/"), "/")
	if trimmed == "" || trimmed == "." {
		return ""
	}
	normed, err := pathutil.NormalizeRelPath(trimmed)
	if err != nil {
		return trimmed
	}
	return normed
}

func joinRemoteRel(remoteRoot, relPath string) string {
	if remoteRoot == "" {
		return relPath
	}
	if relPath == "" {
		return remoteRoot
	}
	return path.Join(remoteRoot, relPath)
}

func trimRemoteRel(remoteRoot, fullRel string) (string, bool) {
	if remoteRoot == "" {
		return fullRel, true
	}
	prefix := remoteRoot + "/"
	if !strings.HasPrefix(fullRel, prefix) {
		return "", false
	}
	return strings.TrimPrefix(fullRel, prefix), true
}

func toUnixNano(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UTC().UnixNano()
}

// populateLazyHashes computes SHA-256 on demand ONLY for local files whose size/mtime/file_id
// changed vs Base, whose matching RemoteEntry changed vs Base, or that have no Base while Remote exists.
func populateLazyHashes(
	ctx context.Context,
	localRoot string,
	base []state.Entry,
	local []watcher.LocalEntry,
	remote []backend.RemoteEntry,
	caseInsensitive bool,
) {
	baseByKey := make(map[string]state.Entry, len(base))
	baseLocalIDCount := make(map[string]int, len(base))
	baseByLocalID := make(map[string]state.Entry, len(base))
	for _, b := range base {
		baseByKey[keyForFS(b.RelPath, caseInsensitive)] = b
		if b.LocalFileID != "" {
			baseLocalIDCount[b.LocalFileID]++
			baseByLocalID[b.LocalFileID] = b
		}
	}
	for id, cnt := range baseLocalIDCount {
		if cnt != 1 {
			delete(baseByLocalID, id)
		}
	}

	remoteByKey := make(map[string]backend.RemoteEntry, len(remote))
	remoteIDCount := make(map[string]int, len(remote))
	remoteByID := make(map[string]backend.RemoteEntry, len(remote))
	for _, r := range remote {
		remoteByKey[keyForFS(r.RelPath, caseInsensitive)] = r
		if r.RemoteID != "" {
			remoteIDCount[r.RemoteID]++
			remoteByID[r.RemoteID] = r
		}
	}
	for id, cnt := range remoteIDCount {
		if cnt != 1 {
			delete(remoteByID, id)
		}
	}

	for i := range local {
		if ctx.Err() != nil {
			return
		}
		l := &local[i]
		if l.IsDir || l.ContentHash != "" {
			continue
		}

		lKey := keyForFS(l.RelPath, caseInsensitive)
		b, hasBase := baseByKey[lKey]
		if !hasBase && l.LocalFileID != "" {
			if movedBase, ok := baseByLocalID[l.LocalFileID]; ok {
				b = movedBase
				hasBase = true
			}
		}

		r, hasRemote := remoteByKey[lKey]
		if !hasRemote && hasBase && b.RemoteID != "" {
			if movedRemote, ok := remoteByID[b.RemoteID]; ok {
				r = movedRemote
				hasRemote = true
			}
		}

		needHash := false
		if !hasBase {
			if hasRemote && !r.IsDir {
				needHash = true
			}
		} else if b.Kind == state.EntryKindFile {
			localChanged := l.Size != b.Size ||
				toUnixNano(l.ModTime) != b.LocalMtimeNS ||
				(l.LocalFileID != "" && b.LocalFileID != "" && l.LocalFileID != b.LocalFileID)
			remoteChanged := hasRemote && !r.IsDir && (r.Size != b.Size ||
				toUnixNano(r.ModTime) != b.RemoteMtimeNS ||
				(r.ETag != "" && b.RemoteETag != "" && r.ETag != b.RemoteETag) ||
				(r.ContentHash != "" && b.ContentHash != "" && r.ContentHash != b.ContentHash))
			movedIntoOccupied := b.RelPath != l.RelPath && hasRemote && !r.IsDir
			needHash = localChanged || remoteChanged || movedIntoOccupied
		}

		if !needHash {
			continue
		}

		diskPath, err := resolveExistingLocalPath(localRoot, l.RelPath)
		if err != nil {
			continue
		}
		sum, err := watcher.ComputeSHA256(diskPath)
		if err != nil {
			continue
		}
		l.ContentHash = sum
	}
}

func keyForFS(relPath string, caseInsensitive bool) string {
	if caseInsensitive {
		return pathutil.NormKey(relPath)
	}
	return relPath
}

// collectIgnoredLocalPaths walks any selective-excluded local folder still present on disk
// so planner.Plan sees ignored files inside excluded trees and protects them with SkipUnsyncProtected.
func collectIgnoredLocalPaths(
	ctx context.Context,
	localRoot string,
	rules []state.SelectiveRule,
	matcher *ignore.Matcher,
	caseInsensitive bool,
) ([]string, error) {
	if len(rules) == 0 {
		return nil, nil
	}

	var out []string
	for _, r := range rules {
		if r.Rule != state.SelectiveExclude {
			continue
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		diskPath, err := resolveExistingLocalPath(localRoot, r.RelPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		info, err := os.Lstat(diskPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		if isSpecialOrSymlink(info.Mode()) {
			continue
		}
		if !info.IsDir() {
			if isIgnoredRel(matcher, r.RelPath, false) {
				out = append(out, r.RelPath)
			}
			continue
		}

		err = filepath.WalkDir(diskPath, func(curAbs string, d fs.DirEntry, walkErr error) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if walkErr != nil {
				return nil
			}
			if isSpecialOrSymlink(d.Type()) {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			if pathutil.IsStagingTempName(d.Name()) {
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			relOS, err := filepath.Rel(localRoot, curAbs)
			if err != nil {
				return nil
			}
			rel, err := pathutil.NormalizeRelPath(relOS)
			if err != nil {
				return nil
			}
			if isIgnoredRel(matcher, rel, d.IsDir()) {
				out = append(out, rel)
				if d.IsDir() && !hasRuleUnder(rules, rel, caseInsensitive) {
					return filepath.SkipDir
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	slices.Sort(out)
	return slices.Compact(out), nil
}

func isSpecialOrSymlink(mode fs.FileMode) bool {
	if mode&fs.ModeSymlink != 0 || mode&fs.ModeIrregular != 0 {
		return true
	}
	return mode&fs.ModeDir == 0 && !mode.IsRegular()
}

func isIgnoredRel(matcher *ignore.Matcher, relPath string, isDir bool) bool {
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

func hasRuleUnder(rules []state.SelectiveRule, dirRel string, caseInsensitive bool) bool {
	prefix := keyForFS(dirRel, caseInsensitive) + "/"
	for _, r := range rules {
		if strings.HasPrefix(keyForFS(r.RelPath, caseInsensitive), prefix) {
			return true
		}
	}
	return false
}
