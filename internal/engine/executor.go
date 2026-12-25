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
	matcher           *ignore.Matcher
	workerCount       int
	hostname          string
	caseInsensitiveFS bool
	now               func() time.Time
}

type stagedBaseTree struct {
	origRoot string
	entries  []state.Entry
}

type swapMoveRecord struct {
	isLocal    bool
	fromRel    string
	toRel      string
	isDir      bool
	prevFrom   []state.Entry
	upsertedTo []string
}

type executionSession struct {
	deps       executorDeps
	mapping    state.Mapping
	remoteRoot string
	remote     backend.RemoteStore

	mu                  sync.Mutex
	baseMap             map[string]state.Entry
	stagedBaseTrees     map[string]stagedBaseTree
	deferredSwapDeletes map[string]struct{}
	swapJournal         []swapMoveRecord
	committedDownloads  map[string]backend.RemoteEntry
	committedMkdirs     map[string]bool
	remoteDirMtimes     map[string]time.Time
	touchedLocalDirs    map[string]struct{}
	createdRemoteDirs   map[string]time.Time
	needsRescan         bool
	unsyncWarnings      map[string]string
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
		deps:                deps,
		mapping:             mapping,
		remoteRoot:          normalizeRemoteRoot(mapping.RemoteRoot),
		remote:              remote,
		baseMap:             baseMap,
		stagedBaseTrees:     make(map[string]stagedBaseTree),
		deferredSwapDeletes: make(map[string]struct{}),
		committedDownloads:  make(map[string]backend.RemoteEntry),
		committedMkdirs:     make(map[string]bool),
		remoteDirMtimes:     make(map[string]time.Time),
		touchedLocalDirs:    make(map[string]struct{}),
		createdRemoteDirs:   make(map[string]time.Time),
		unsyncWarnings:      unsyncWarnings,
	}
}

func (s *executionSession) execute(ctx context.Context, actions []planner.Action) (needsRescan bool, err error) {
	defer func() {
		if err != nil && s.hasActiveSwap() {
			if rbErr := s.rollbackSwap(); rbErr != nil {
				err = errors.Join(err, rbErr)
			}
		}
		if flushErr := s.deps.batch.Flush(context.Background()); flushErr != nil {
			err = errors.Join(err, fmt.Errorf("flush batch: %w", flushErr))
		}
		s.deps.bus.ClearMappingTransfers(s.mapping.ID)
		needsRescan = s.needsRescan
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
	s.restoreTouchedLocalDirModTimes(ctx)
	s.restoreCreatedRemoteDirModTimes(ctx)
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
		if s.mapping.Mode == state.ModeDownload {
			return fmt.Errorf("engine: upload action %q forbidden in download mode", act.RelPath)
		}
		err := s.executeUpload(ctx, act.RelPath)
		if errors.Is(err, errLocalVanished) {
			s.markNeedsRescan()
			return nil
		}
		return err
	case planner.Download:
		if act.TargetRelPath != "" && act.ConflictKind == planner.ConflictPathCaseCollision {
			err := s.executeDownloadCaseCollision(ctx, act)
			if errors.Is(err, errLocalVanished) {
				s.markNeedsRescan()
				return nil
			}
			return err
		}
		err := s.executeDownloadWithGuard(ctx, act.RelPath, act.RelPath, act.Remote, true, act.Local)
		if errors.Is(err, errLocalVanished) {
			s.markNeedsRescan()
			return nil
		}
		return err
	default:
		return fmt.Errorf("engine: unexpected transfer action %q", act.Kind)
	}
}

func (s *executionSession) runSequentialAction(ctx context.Context, act planner.Action) error {
	if s.mapping.Mode == state.ModeDownload {
		switch act.Kind {
		case planner.MkdirRemote, planner.MoveRemote, planner.AutoRenameRemoteConflict, planner.DeleteRemote:
			return fmt.Errorf("engine: remote mutation action %q (%q) forbidden in download mode", act.Kind, act.RelPath)
		}
	}
	switch act.Kind {
	case planner.MkdirLocal:
		return s.executeMkdirLocal(ctx, act)
	case planner.MkdirRemote:
		return s.executeMkdirRemote(ctx, act)
	case planner.MoveLocal:
		err := s.executeMoveLocal(ctx, act)
		if errors.Is(err, errLocalVanished) && !s.hasActiveSwap() {
			s.markNeedsRescan()
			return nil
		}
		return err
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
		err := s.executeDeleteLocal(ctx, act)
		if errors.Is(err, errLocalVanished) {
			s.markNeedsRescan()
			return nil
		}
		return err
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
	s.mu.Lock()
	alreadyDone := s.committedMkdirs[act.RelPath]
	s.mu.Unlock()
	if alreadyDone {
		if info, err := os.Stat(dirAbs); err == nil && info.IsDir() {
			return nil
		}
	}
	if err := os.MkdirAll(dirAbs, 0o755); err != nil {
		return fmt.Errorf("mkdir local %q: %w", act.RelPath, err)
	}

	var remID, remETag string
	var remMtime int64
	var remModTime time.Time
	if act.Remote != nil {
		remID = act.Remote.RemoteID
		remETag = act.Remote.ETag
		remMtime = toUnixNano(act.Remote.ModTime)
		remModTime = act.Remote.ModTime
	}
	_ = applyLocalModTime(dirAbs, remModTime)

	info, err := os.Stat(dirAbs)
	if err != nil {
		return fmt.Errorf("stat local dir %q: %w", act.RelPath, err)
	}
	fid, err := watcher.FileID(dirAbs)
	if err != nil {
		return fmt.Errorf("fileid local dir %q: %w", act.RelPath, err)
	}

	if !remModTime.IsZero() && remModTime.Unix() > 0 {
		s.mu.Lock()
		s.remoteDirMtimes[act.RelPath] = remModTime.UTC()
		s.mu.Unlock()
	}
	s.markTouchedLocalDir(act.RelPath)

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
	var localModTime time.Time
	if act.Local != nil {
		localID = act.Local.LocalFileID
		localMtime = toUnixNano(act.Local.ModTime)
		localModTime = act.Local.ModTime
	} else if diskPath, err := resolveExistingLocalPath(s.mapping.LocalRoot, act.RelPath); err == nil {
		if info, stErr := os.Stat(diskPath); stErr == nil {
			localMtime = toUnixNano(info.ModTime())
			localModTime = info.ModTime()
		}
		if fid, fErr := watcher.FileID(diskPath); fErr == nil {
			localID = fid
		}
	}

	if !localModTime.IsZero() && localModTime.Unix() > 0 {
		s.mu.Lock()
		s.createdRemoteDirs[act.RelPath] = localModTime.UTC()
		s.mu.Unlock()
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
		f, openErr := openFileForUpload(diskPath)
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
		reader := io.TeeReader(io.LimitReader(f, stBefore.Size()), hasher)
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

	entrySize := stBefore.Size()
	if remEntry.Size >= 0 {
		entrySize = remEntry.Size
	}
	contentHash := localHash
	if remEntry.ContentHash != "" {
		contentHash = remEntry.ContentHash
	}
	entry := state.Entry{
		MappingID:     s.mapping.ID,
		RelPath:       relPath,
		Kind:          state.EntryKindFile,
		LocalFileID:   localID,
		RemoteID:      remEntry.RemoteID,
		Size:          entrySize,
		LocalMtimeNS:  toUnixNano(stBefore.ModTime()),
		RemoteMtimeNS: toUnixNano(remEntry.ModTime),
		ContentHash:   contentHash,
		RemoteETag:    remEntry.ETag,
		SyncState:     "synced",
		UpdatedAt:     s.deps.now().UTC(),
	}
	if err := s.upsertBase(ctx, entry); err != nil {
		return err
	}

	stAfter, statErr := os.Stat(diskPath)
	if statErr != nil || stAfter.Size() != stBefore.Size() || !stAfter.ModTime().Equal(stBefore.ModTime()) {
		return errLocalVanished
	}
	fidAfter, fidErr := watcher.FileID(diskPath)
	if fidErr != nil || fidAfter != localID {
		return errLocalVanished
	}
	return nil
}

func (s *executionSession) executeDownload(ctx context.Context, remoteRelPath, localRelPath string, hint *backend.RemoteEntry) error {
	return s.executeDownloadWithGuard(ctx, remoteRelPath, localRelPath, hint, false, nil)
}

func (s *executionSession) executeDownloadWithGuard(
	ctx context.Context,
	remoteRelPath, localRelPath string,
	hint *backend.RemoteEntry,
	guard bool,
	expectedLocal *watcher.LocalEntry,
) error {
	dstPath := localAbsPath(s.mapping.LocalRoot, localRelPath)
	if remoteRelPath == localRelPath {
		s.mu.Lock()
		committed, ok := s.committedDownloads[localRelPath]
		s.mu.Unlock()
		if ok && (hint == nil || (committed.RemoteID == hint.RemoteID && committed.ETag == hint.ETag)) {
			if _, statErr := os.Lstat(dstPath); statErr == nil {
				return nil
			}
		}
	}

	tmpPath, remEntry, downloadedHash, bytesWritten, err := s.downloadToVerifiedTemp(ctx, remoteRelPath, localRelPath, hint)
	if err != nil {
		return fmt.Errorf("download %q -> %q: %w", remoteRelPath, localRelPath, err)
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	if guard && (expectedLocal == nil || !expectedLocal.IsDir) {
		if err := s.verifyLocalMatchesExpected(localRelPath, expectedLocal); err != nil {
			if errors.Is(err, errLocalVanished) {
				return errLocalVanished
			}
			return fmt.Errorf("verify local state before download commit %q: %w", localRelPath, err)
		}
	}

	if err := s.commitDownloadedTemp(tmpPath, dstPath, localRelPath); err != nil {
		return fmt.Errorf("download %q -> %q: %w", remoteRelPath, localRelPath, err)
	}
	cleanupTmp = false
	return s.upsertDownloadedBase(ctx, localRelPath, dstPath, remEntry, downloadedHash, bytesWritten)
}

func (s *executionSession) downloadToVerifiedTemp(
	ctx context.Context,
	remoteRelPath string,
	progressRelPath string,
	hint *backend.RemoteEntry,
) (tmpPath string, remEntry backend.RemoteEntry, downloadedHash string, bytesWritten int64, err error) {
	remPath := joinRemoteRel(s.remoteRoot, remoteRelPath)
	defer s.deps.bus.CompleteTransfer(s.mapping.ID, progressRelPath)

	err = withRetry(ctx, s.deps.backoff, func() error {
		candTmp := filepath.Join(s.mapping.LocalRoot, ".insync-alt.tmp."+uuid.NewString())
		cleanupTmp := true
		defer func() {
			if cleanupTmp {
				_ = os.Remove(candTmp)
			}
		}()

		f, openErr := os.OpenFile(candTmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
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
				RelPath:          progressRelPath,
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

		targetModTime := meta.ModTime
		if targetModTime.IsZero() && hint != nil {
			targetModTime = hint.ModTime
		}
		if chtErr := applyLocalModTime(candTmp, targetModTime); chtErr != nil {
			return fmt.Errorf("set modtime %q: %w", progressRelPath, chtErr)
		}

		cleanupTmp = false
		tmpPath = candTmp
		remEntry = meta
		downloadedHash = sum
		bytesWritten = cw.n
		return nil
	})
	return tmpPath, remEntry, downloadedHash, bytesWritten, err
}

func (s *executionSession) commitDownloadedTemp(tmpPath, dstPath, localRelPath string) error {
	existing, exErr := resolveExistingLocalPath(s.mapping.LocalRoot, localRelPath)
	if exErr != nil && !errors.Is(exErr, os.ErrNotExist) {
		return exErr
	}

	var backupPath string
	if exErr == nil && existing != dstPath {
		backupPath = filepath.Join(s.mapping.LocalRoot, ".insync-alt.tmp."+uuid.NewString())
		if err := os.Rename(existing, backupPath); err != nil {
			return err
		}
	}

	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		if backupPath != "" {
			_ = os.Rename(backupPath, existing)
		}
		return err
	}

	if err := os.Rename(tmpPath, dstPath); err != nil {
		if backupPath != "" {
			_ = os.Rename(backupPath, existing)
		}
		return err
	}

	if backupPath != "" {
		if err := os.Remove(backupPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := removeEmptyAliasParents(s.mapping.LocalRoot, existing, dstPath); err != nil {
			return err
		}
	}
	s.markTouchedLocalDir(parentRel(localRelPath))
	return nil
}

func (s *executionSession) upsertCollisionBase(ctx context.Context, relPath, syncState string, rem backend.RemoteEntry) error {
	kind := state.EntryKindFile
	size := rem.Size
	if rem.IsDir {
		kind = state.EntryKindDir
		size = 0
	}
	return s.upsertBase(ctx, state.Entry{
		MappingID:     s.mapping.ID,
		RelPath:       relPath,
		Kind:          kind,
		RemoteID:      rem.RemoteID,
		RemoteETag:    rem.ETag,
		RemoteMtimeNS: toUnixNano(rem.ModTime),
		Size:          size,
		ContentHash:   rem.ContentHash,
		SyncState:     syncState,
		UpdatedAt:     s.deps.now().UTC(),
	})
}

func fillCollisionRemoteMeta(meta backend.RemoteEntry, hint *backend.RemoteEntry, dlHash string, bytesWritten int64) backend.RemoteEntry {
	if hint != nil {
		if meta.RemoteID == "" {
			meta.RemoteID = hint.RemoteID
		}
		if meta.ETag == "" {
			meta.ETag = hint.ETag
		}
		if meta.ModTime.IsZero() {
			meta.ModTime = hint.ModTime
		}
		if meta.Size <= 0 && hint.Size > 0 {
			meta.Size = hint.Size
		}
	}
	if meta.Size <= 0 && bytesWritten > 0 {
		meta.Size = bytesWritten
	}
	if meta.ContentHash == "" && dlHash != "" {
		meta.ContentHash = dlHash
	}
	return meta
}

func (s *executionSession) executeDownloadCaseCollision(ctx context.Context, act planner.Action) error {
	tmpPath, remEntry, dlHash, bytesWritten, err := s.downloadToVerifiedTemp(ctx, act.RelPath, act.TargetRelPath, act.Remote)
	if err != nil {
		return fmt.Errorf("download case collision %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	dstPath := localAbsPath(s.mapping.LocalRoot, act.TargetRelPath)
	if err := s.commitDownloadedTemp(tmpPath, dstPath, act.TargetRelPath); err != nil {
		return fmt.Errorf("download case collision %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
	}
	cleanupTmp = false

	remEntry = fillCollisionRemoteMeta(remEntry, act.Remote, dlHash, bytesWritten)
	if err := s.upsertCollisionBase(ctx, act.RelPath, "case_collision_auto_renamed", remEntry); err != nil {
		return err
	}
	return s.appendActivity(ctx, act.TargetRelPath, "conflict_auto_renamed", fmt.Sprintf("auto-renamed case collision %q -> %q", act.RelPath, act.TargetRelPath))
}

func (s *executionSession) upsertDownloadedBase(
	ctx context.Context,
	localRelPath string,
	dstPath string,
	remEntry backend.RemoteEntry,
	downloadedHash string,
	bytesWritten int64,
) error {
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

func removeEmptyAliasParents(localRoot, existingPath, dstPath string) error {
	cleanRoot := filepath.Clean(localRoot)
	curEx := filepath.Dir(filepath.Clean(existingPath))
	curDst := filepath.Dir(filepath.Clean(dstPath))
	for curEx != cleanRoot && strings.HasPrefix(curEx, cleanRoot+string(filepath.Separator)) {
		if curEx == curDst {
			break
		}
		if infoEx, e1 := os.Lstat(curEx); e1 == nil {
			if infoDst, e2 := os.Lstat(curDst); e2 == nil && os.SameFile(infoEx, infoDst) {
				break
			}
		}
		entries, err := os.ReadDir(curEx)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				curEx = filepath.Dir(curEx)
				curDst = filepath.Dir(curDst)
				continue
			}
			return err
		}
		if len(entries) != 0 {
			break
		}
		if err := os.Remove(curEx); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		curEx = filepath.Dir(curEx)
		curDst = filepath.Dir(curDst)
	}
	return nil
}

func (s *executionSession) executeMoveLocal(ctx context.Context, act planner.Action) error {
	fromStaging := isStagingRelPath(act.RelPath)
	toStaging := isStagingRelPath(act.TargetRelPath)

	srcAbs, err := resolveExistingLocalPath(s.mapping.LocalRoot, act.RelPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) && !fromStaging && !s.hasActiveStagedSwap() {
			return errLocalVanished
		}
		return fmt.Errorf("resolve local move source %q: %w", act.RelPath, err)
	}
	if !fromStaging && act.Local != nil && !act.IsDir {
		if err := s.verifyLocalMatchesExpected(act.RelPath, act.Local); err != nil {
			if errors.Is(err, errLocalVanished) {
				if s.hasActiveStagedSwap() {
					s.markNeedsRescan()
					return fmt.Errorf("local move %q -> %q aborted: source changed during swap", act.RelPath, act.TargetRelPath)
				}
				return errLocalVanished
			}
			return fmt.Errorf("verify local move source %q: %w", act.RelPath, err)
		}
	}
	dstAbs := localAbsPath(s.mapping.LocalRoot, act.TargetRelPath)
	if toStaging {
		if _, statErr := os.Lstat(dstAbs); statErr == nil {
			return fmt.Errorf("swap staging path %q already exists", act.TargetRelPath)
		} else if !errors.Is(statErr, os.ErrNotExist) {
			return fmt.Errorf("stat swap staging path %q: %w", act.TargetRelPath, statErr)
		}
	} else {
		if dstInfo, dstErr := os.Lstat(dstAbs); dstErr == nil {
			srcInfo, srcErr := os.Lstat(srcAbs)
			if srcErr != nil || !os.SameFile(srcInfo, dstInfo) {
				if s.hasActiveStagedSwap() {
					s.markNeedsRescan()
					return fmt.Errorf("local move %q -> %q aborted: destination %q already exists during swap", act.RelPath, act.TargetRelPath, act.TargetRelPath)
				}
				return errLocalVanished
			}
		} else if !errors.Is(dstErr, os.ErrNotExist) {
			return fmt.Errorf("stat local move dest %q: %w", act.TargetRelPath, dstErr)
		}
	}
	if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
		return fmt.Errorf("mkdir local move parent %q: %w", act.TargetRelPath, err)
	}

	var staged []state.Entry
	if !fromStaging {
		staged = s.snapshotBaseEntries(act.RelPath, act.IsDir)
	}

	if err := os.Rename(srcAbs, dstAbs); err != nil {
		return fmt.Errorf("rename local %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
	}
	if !fromStaging {
		s.markTouchedLocalDir(parentRel(act.RelPath))
	}
	if !toStaging {
		s.markTouchedLocalDir(parentRel(act.TargetRelPath))
		if act.IsDir {
			s.markTouchedLocalDir(act.TargetRelPath)
		}
	}

	if toStaging {
		s.mu.Lock()
		s.stagedBaseTrees[act.TargetRelPath] = stagedBaseTree{
			origRoot: act.RelPath,
			entries:  staged,
		}
		s.swapJournal = append(s.swapJournal, swapMoveRecord{
			isLocal:  true,
			fromRel:  act.RelPath,
			toRel:    act.TargetRelPath,
			isDir:    act.IsDir,
			prevFrom: staged,
		})
		s.mu.Unlock()
		s.deferDeleteBaseEntries(staged)
		return nil
	}

	swapActive := s.hasActiveStagedSwap()
	var journalIdx int
	if swapActive {
		var prevFrom []state.Entry
		if !fromStaging {
			prevFrom = staged
		}
		journalIdx = s.appendSwapRecord(swapMoveRecord{
			isLocal:  true,
			fromRel:  act.RelPath,
			toRel:    act.TargetRelPath,
			isDir:    act.IsDir,
			prevFrom: prevFrom,
		})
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
		upserted, err := s.migrateMovedDirBase(ctx, act, fromStaging, true, fid, info.ModTime(), swapActive)
		if swapActive && len(upserted) > 0 {
			s.appendSwapUpserts(journalIdx, upserted)
		}
		if err != nil {
			return err
		}
		if fromStaging {
			return s.finishStagedSource(ctx, act.RelPath)
		}
		return nil
	}

	if !fromStaging && act.RelPath != act.TargetRelPath {
		if swapActive {
			s.deferDeleteBaseEntries(staged)
		} else if err := s.deleteBase(ctx, act.RelPath); err != nil {
			return err
		}
	}

	var stagedTree stagedBaseTree
	if fromStaging {
		stagedTree, _ = s.peekStagedBaseTree(act.RelPath)
		if act.Base == nil && len(stagedTree.entries) > 0 {
			cp := stagedTree.entries[0]
			act.Base = &cp
		}
	}

	entry := buildMovedBaseEntry(s.mapping.ID, act, s.deps.now().UTC())
	if act.Base == nil || !movedLocalChangedFromBase(act.Base, act.Local) {
		entry.LocalFileID = fid
		entry.Size = info.Size()
		entry.LocalMtimeNS = toUnixNano(info.ModTime())
	}
	if err := s.upsertBase(ctx, entry); err != nil {
		return err
	}
	if swapActive {
		s.appendSwapUpserts(journalIdx, []string{entry.RelPath})
	}
	if fromStaging {
		return s.finishStagedSource(ctx, act.RelPath)
	}
	return nil
}

func (s *executionSession) executeMoveRemote(ctx context.Context, act planner.Action) error {
	fromStaging := isStagingRelPath(act.RelPath)
	toStaging := isStagingRelPath(act.TargetRelPath)
	remFrom := joinRemoteRel(s.remoteRoot, act.RelPath)
	remTo := joinRemoteRel(s.remoteRoot, act.TargetRelPath)

	if toStaging {
		var exists bool
		if err := withRetry(ctx, s.deps.backoff, func() error {
			_, statErr := s.remote.Stat(ctx, remTo)
			if errors.Is(statErr, backend.ErrNotFound) {
				exists = false
				return nil
			}
			if statErr != nil {
				return statErr
			}
			exists = true
			return nil
		}); err != nil {
			return fmt.Errorf("stat remote swap staging path %q: %w", act.TargetRelPath, err)
		}
		if exists {
			return fmt.Errorf("remote swap staging path %q already exists", act.TargetRelPath)
		}
	}

	var staged []state.Entry
	if !fromStaging {
		staged = s.snapshotBaseEntries(act.RelPath, act.IsDir)
	}

	remEntry, err := s.moveRemoteWithFallback(ctx, remFrom, remTo, act.IsDir)
	if err != nil {
		return fmt.Errorf("move remote %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
	}

	if toStaging {
		s.mu.Lock()
		s.stagedBaseTrees[act.TargetRelPath] = stagedBaseTree{
			origRoot: act.RelPath,
			entries:  staged,
		}
		s.swapJournal = append(s.swapJournal, swapMoveRecord{
			isLocal:  false,
			fromRel:  act.RelPath,
			toRel:    act.TargetRelPath,
			isDir:    act.IsDir,
			prevFrom: staged,
		})
		s.mu.Unlock()
		s.deferDeleteBaseEntries(staged)
		return nil
	}

	swapActive := s.hasActiveStagedSwap()
	var journalIdx int
	if swapActive {
		var prevFrom []state.Entry
		if !fromStaging {
			prevFrom = staged
		}
		journalIdx = s.appendSwapRecord(swapMoveRecord{
			isLocal:  false,
			fromRel:  act.RelPath,
			toRel:    act.TargetRelPath,
			isDir:    act.IsDir,
			prevFrom: prevFrom,
		})
	}

	if act.IsDir {
		upserted, err := s.migrateMovedDirBase(ctx, act, fromStaging, false, remEntry.RemoteID, remEntry.ModTime, swapActive)
		if swapActive && len(upserted) > 0 {
			s.appendSwapUpserts(journalIdx, upserted)
		}
		if err != nil {
			return err
		}
		if !s.remote.Capabilities().SupportsHash {
			s.refreshMovedRemoteDirETags(ctx, act.TargetRelPath, remTo)
		}
		if fromStaging {
			return s.finishStagedSource(ctx, act.RelPath)
		}
		return nil
	}

	if !fromStaging && act.RelPath != act.TargetRelPath {
		if swapActive {
			s.deferDeleteBaseEntries(staged)
		} else if err := s.deleteBase(ctx, act.RelPath); err != nil {
			return err
		}
	}

	if fromStaging {
		stagedTree, _ := s.peekStagedBaseTree(act.RelPath)
		if act.Base == nil && len(stagedTree.entries) > 0 {
			cp := stagedTree.entries[0]
			act.Base = &cp
		}
	}

	entry := buildMovedBaseEntry(s.mapping.ID, act, s.deps.now().UTC())
	if act.Base == nil || !movedRemoteChangedFromBase(act.Base, act.Remote) {
		entry.RemoteID = remEntry.RemoteID
		entry.RemoteMtimeNS = toUnixNano(remEntry.ModTime)
		entry.RemoteETag = remEntry.ETag
		if remEntry.ContentHash != "" {
			entry.ContentHash = remEntry.ContentHash
		}
	}
	if err := s.upsertBase(ctx, entry); err != nil {
		return err
	}
	if swapActive {
		s.appendSwapUpserts(journalIdx, []string{entry.RelPath})
	}
	if fromStaging {
		return s.finishStagedSource(ctx, act.RelPath)
	}
	return nil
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
		if s.mapping.Mode == state.ModeDownload {
			return fmt.Errorf("engine: cannot auto-rename remote case collision %q in download mode", act.RelPath)
		}
		if act.IsDir {
			targetAbs := localAbsPath(s.mapping.LocalRoot, act.TargetRelPath)
			if err := os.MkdirAll(targetAbs, 0o755); err != nil {
				return fmt.Errorf("mkdir case-collision target %q: %w", act.TargetRelPath, err)
			}
			remEntry, err := s.moveRemoteWithFallback(ctx, joinRemoteRel(s.remoteRoot, act.RelPath), joinRemoteRel(s.remoteRoot, act.TargetRelPath), true)
			if err != nil {
				return fmt.Errorf("move remote case-collision dir %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
			}
			dirModTime := remEntry.ModTime
			if dirModTime.IsZero() && act.Remote != nil {
				dirModTime = act.Remote.ModTime
			}
			_ = applyLocalModTime(targetAbs, dirModTime)
			if !dirModTime.IsZero() && dirModTime.Unix() > 0 {
				s.mu.Lock()
				s.remoteDirMtimes[act.TargetRelPath] = dirModTime.UTC()
				s.mu.Unlock()
			}
			s.markTouchedLocalDir(act.TargetRelPath)
			info, err := os.Stat(targetAbs)
			if err != nil {
				return err
			}
			fid, err := watcher.FileID(targetAbs)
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

	remoteAtSamePath := act.Remote != nil &&
		(act.Remote.RelPath == act.RelPath || act.Remote.RelPath == joinRemoteRel(s.remoteRoot, act.RelPath))
	if act.ConflictKind == planner.ConflictLocalEditRemoteEdit && remoteAtSamePath {
		if !act.Remote.IsDir {
			tmpPath, remEntry, dlHash, bytesWritten, dlErr := s.downloadToVerifiedTemp(ctx, act.RelPath, act.RelPath, act.Remote)
			if dlErr != nil {
				return fmt.Errorf("download remote %q before auto-rename: %w", act.RelPath, dlErr)
			}
			cleanupTmp := true
			defer func() {
				if cleanupTmp {
					_ = os.Remove(tmpPath)
				}
			}()

			if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
				return err
			}
			if err := os.Rename(srcAbs, dstAbs); err != nil {
				return fmt.Errorf("rename local conflict %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
			}
			s.markTouchedLocalDir(parentRel(act.RelPath))
			s.markTouchedLocalDir(parentRel(act.TargetRelPath))
			dstRelAbs := localAbsPath(s.mapping.LocalRoot, act.RelPath)
			if err := s.commitDownloadedTemp(tmpPath, dstRelAbs, act.RelPath); err != nil {
				_ = os.Rename(dstAbs, srcAbs)
				return fmt.Errorf("commit remote %q after auto-rename: %w", act.RelPath, err)
			}
			cleanupTmp = false
			if err := s.upsertDownloadedBase(ctx, act.RelPath, dstRelAbs, remEntry, dlHash, bytesWritten); err != nil {
				return err
			}
			s.mu.Lock()
			s.committedDownloads[act.RelPath] = remEntry
			s.mu.Unlock()
		} else {
			if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
				return err
			}
			if err := os.Rename(srcAbs, dstAbs); err != nil {
				return fmt.Errorf("rename local conflict %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
			}
			s.markTouchedLocalDir(parentRel(act.RelPath))
			s.markTouchedLocalDir(parentRel(act.TargetRelPath))
			if err := s.executeMkdirLocal(ctx, planner.Action{RelPath: act.RelPath, IsDir: true, Remote: act.Remote}); err != nil {
				_ = os.Remove(localAbsPath(s.mapping.LocalRoot, act.RelPath))
				_ = os.Rename(dstAbs, srcAbs)
				return err
			}
			s.mu.Lock()
			s.committedMkdirs[act.RelPath] = true
			s.mu.Unlock()
		}
	} else {
		if err := os.MkdirAll(filepath.Dir(dstAbs), 0o755); err != nil {
			return err
		}
		if err := os.Rename(srcAbs, dstAbs); err != nil {
			return fmt.Errorf("rename local conflict %q -> %q: %w", act.RelPath, act.TargetRelPath, err)
		}
		s.markTouchedLocalDir(parentRel(act.RelPath))
		s.markTouchedLocalDir(parentRel(act.TargetRelPath))
	}

	if s.mapping.Mode != state.ModeDownload {
		if act.IsDir {
			if err := s.uploadDirTree(ctx, act.TargetRelPath); err != nil {
				return err
			}
		} else {
			if err := s.executeUpload(ctx, act.TargetRelPath); err != nil {
				if errors.Is(err, errLocalVanished) {
					s.markNeedsRescan()
				} else {
					return err
				}
			}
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
	if s.mapping.Mode == state.ModeDownload && act.ConflictKind == planner.ConflictPathCaseCollision && act.IsDir && act.Remote != nil {
		msg := act.Reason
		if msg == "" || msg == "case_collision_auto_renamed" {
			msg = fmt.Sprintf("skipped colliding remote directory %q in download mode", act.RelPath)
		}
		if err := s.appendActivity(ctx, act.RelPath, "warning", msg); err != nil {
			return err
		}
		return s.upsertCollisionBase(ctx, act.RelPath, "case_collision_auto_renamed", *act.Remote)
	}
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
	if act.Local != nil && !act.IsDir {
		if err := s.verifyLocalMatchesExpected(act.RelPath, act.Local); err != nil {
			if errors.Is(err, errLocalVanished) {
				return errLocalVanished
			}
			return fmt.Errorf("verify delete local %q: %w", act.RelPath, err)
		}
	}
	diskPath, err := resolveExistingLocalPath(s.mapping.LocalRoot, act.RelPath)
	if err == nil {
		// Use non-recursive os.Remove so unexpected non-empty directories are never wiped silently.
		if remErr := os.Remove(diskPath); remErr != nil && !errors.Is(remErr, os.ErrNotExist) {
			return fmt.Errorf("delete local %q: %w", act.RelPath, remErr)
		}
		s.markTouchedLocalDir(parentRel(act.RelPath))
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
		if isSpecialOrSymlink(d.Type()) {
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
		if isIgnoredRel(s.deps.matcher, rel, d.IsDir()) {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			return s.executeMkdirRemote(ctx, planner.Action{RelPath: rel, IsDir: true})
		}
		err = s.executeUpload(ctx, rel)
		if errors.Is(err, errLocalVanished) {
			s.markNeedsRescan()
			return nil
		}
		return err
	})
}

func (s *executionSession) snapshotBaseEntries(rootRel string, isDir bool) []state.Entry {
	if isDir {
		return s.snapshotBaseSubtree(rootRel)
	}
	if e, ok := s.getBase(rootRel); ok {
		return []state.Entry{e}
	}
	return nil
}

func (s *executionSession) hasActiveSwap() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.stagedBaseTrees) > 0 || len(s.swapJournal) > 0
}

func (s *executionSession) hasActiveStagedSwap() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.stagedBaseTrees) > 0
}

func (s *executionSession) peekStagedBaseTree(stagingRel string) (stagedBaseTree, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.stagedBaseTrees[stagingRel]
	return st, ok
}

func (s *executionSession) appendSwapRecord(rec swapMoveRecord) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.swapJournal = append(s.swapJournal, rec)
	return len(s.swapJournal) - 1
}

func (s *executionSession) appendSwapUpserts(idx int, paths []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if idx >= 0 && idx < len(s.swapJournal) {
		s.swapJournal[idx].upsertedTo = append(s.swapJournal[idx].upsertedTo, paths...)
	}
}

func (s *executionSession) deferDeleteBaseEntries(entries []state.Entry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range entries {
		delete(s.baseMap, e.RelPath)
		s.deferredSwapDeletes[e.RelPath] = struct{}{}
	}
}

func (s *executionSession) finishStagedSource(ctx context.Context, stagingRel string) error {
	s.mu.Lock()
	delete(s.stagedBaseTrees, stagingRel)
	remaining := len(s.stagedBaseTrees)
	var toDelete []string
	if remaining == 0 {
		for rel := range s.deferredSwapDeletes {
			if _, exists := s.baseMap[rel]; !exists {
				toDelete = append(toDelete, rel)
			}
		}
		clear(s.deferredSwapDeletes)
		s.swapJournal = nil
	}
	s.mu.Unlock()

	slices.Sort(toDelete)
	for _, rel := range toDelete {
		if err := s.deps.batch.EnqueueDelete(ctx, s.mapping.ID, rel); err != nil {
			return err
		}
	}
	return nil
}

func (s *executionSession) rollbackSwap() error {
	s.mu.Lock()
	journal := slices.Clone(s.swapJournal)
	s.swapJournal = nil
	clear(s.stagedBaseTrees)
	clear(s.deferredSwapDeletes)
	s.mu.Unlock()

	if len(journal) == 0 {
		return nil
	}

	bgCtx := context.Background()
	var rbErrs []error

	for i := len(journal) - 1; i >= 0; i-- {
		rec := journal[i]
		if rec.isLocal {
			toAbs := localAbsPath(s.mapping.LocalRoot, rec.toRel)
			fromAbs := localAbsPath(s.mapping.LocalRoot, rec.fromRel)
			if err := os.MkdirAll(filepath.Dir(fromAbs), 0o755); err != nil {
				rbErrs = append(rbErrs, fmt.Errorf("rollback mkdir %q: %w", rec.fromRel, err))
				break
			}
			skipRename := false
			if dstInfo, dstErr := os.Lstat(fromAbs); dstErr == nil {
				srcInfo, srcErr := os.Lstat(toAbs)
				if errors.Is(srcErr, os.ErrNotExist) {
					skipRename = true
				} else if srcErr != nil || !os.SameFile(srcInfo, dstInfo) {
					rbErrs = append(rbErrs, fmt.Errorf("rollback local move %q -> %q aborted: destination %q already exists", rec.toRel, rec.fromRel, rec.fromRel))
					break
				}
			} else if !errors.Is(dstErr, os.ErrNotExist) {
				rbErrs = append(rbErrs, fmt.Errorf("rollback stat %q: %w", rec.fromRel, dstErr))
				break
			}
			if !skipRename {
				if err := os.Rename(toAbs, fromAbs); err != nil && !errors.Is(err, os.ErrNotExist) {
					rbErrs = append(rbErrs, fmt.Errorf("rollback local move %q -> %q: %w", rec.toRel, rec.fromRel, err))
					break
				}
			}
		} else {
			rbCtx, cancel := context.WithTimeout(bgCtx, 10*time.Second)
			err := s.rollbackRemoteMove(rbCtx, joinRemoteRel(s.remoteRoot, rec.toRel), joinRemoteRel(s.remoteRoot, rec.fromRel), rec.isDir)
			cancel()
			if err != nil {
				rbErrs = append(rbErrs, fmt.Errorf("rollback remote move %q -> %q: %w", rec.toRel, rec.fromRel, err))
				break
			}
		}

		for _, up := range rec.upsertedTo {
			if err := s.deleteBase(bgCtx, up); err != nil {
				rbErrs = append(rbErrs, err)
			}
		}
		for _, prev := range rec.prevFrom {
			if err := s.upsertBase(bgCtx, prev); err != nil {
				rbErrs = append(rbErrs, err)
			}
		}
	}

	return errors.Join(rbErrs...)
}

func (s *executionSession) rollbackRemoteMove(ctx context.Context, remFrom, remTo string, isDir bool) error {
	if s.remote.Capabilities().SupportsServerMove {
		_, err := s.remote.Move(ctx, remFrom, remTo)
		if errors.Is(err, backend.ErrNotFound) {
			return nil
		}
		return err
	}
	if isDir {
		return errors.New("server move unsupported for directory rollback")
	}

	tmpPath := filepath.Join(s.mapping.LocalRoot, ".insync-alt.tmp."+uuid.NewString())
	defer func() { _ = os.Remove(tmpPath) }()

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	defer f.Close()

	dlMeta, err := s.remote.Download(ctx, remFrom, f, nil)
	if err != nil {
		if errors.Is(err, backend.ErrNotFound) {
			return nil
		}
		return err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if _, err := s.remote.Upload(ctx, remTo, f, info.Size(), dlMeta.ModTime, nil); err != nil {
		return err
	}
	delErr := s.remote.Delete(ctx, remFrom)
	if errors.Is(delErr, backend.ErrNotFound) {
		return nil
	}
	return delErr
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
	deferDeletes bool,
) ([]string, error) {
	var subtree []state.Entry
	oldRoot := act.RelPath
	if fromStaging {
		st, _ := s.peekStagedBaseTree(act.RelPath)
		subtree = st.entries
		if st.origRoot != "" {
			oldRoot = st.origRoot
		}
	} else {
		subtree = s.snapshotBaseSubtree(act.RelPath)
	}

	now := s.deps.now().UTC()
	if !fromStaging && act.RelPath != act.TargetRelPath {
		if deferDeletes {
			s.deferDeleteBaseEntries(subtree)
		} else {
			for _, oldEntry := range subtree {
				if err := s.deleteBase(ctx, oldEntry.RelPath); err != nil {
					return nil, err
				}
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
		if err := s.upsertBase(ctx, rootEntry); err != nil {
			return nil, err
		}
		return []string{rootEntry.RelPath}, nil
	}

	var upserted []string
	var sawRoot bool
	oldPrefix := oldRoot + "/"
	for _, oldEntry := range subtree {
		migrated := oldEntry
		if oldEntry.RelPath == oldRoot {
			sawRoot = true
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
			return upserted, err
		}
		upserted = append(upserted, migrated.RelPath)
	}
	if !sawRoot {
		rootEntry := buildMovedBaseEntry(s.mapping.ID, act, now)
		if localMoved {
			rootEntry.LocalFileID = destRootID
			rootEntry.LocalMtimeNS = toUnixNano(destRootMtime)
		} else {
			rootEntry.RemoteID = destRootID
			rootEntry.RemoteMtimeNS = toUnixNano(destRootMtime)
		}
		if err := s.upsertBase(ctx, rootEntry); err != nil {
			return upserted, err
		}
		upserted = append(upserted, rootEntry.RelPath)
	}
	return upserted, nil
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

func (s *executionSession) deleteBaseSubtree(ctx context.Context, rootRel string) error {
	subtree := s.snapshotBaseSubtree(rootRel)
	sawRoot := false
	for _, entry := range subtree {
		if entry.RelPath == rootRel {
			sawRoot = true
		}
		if err := s.deleteBase(ctx, entry.RelPath); err != nil {
			return err
		}
	}
	if !sawRoot {
		return s.deleteBase(ctx, rootRel)
	}
	return nil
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
	saved, err := s.deps.store.AppendActivity(ctx, ev)
	if err != nil {
		return err
	}
	s.deps.bus.PublishActivity(saved)
	return nil
}

func (s *executionSession) verifyLocalMatchesExpected(relPath string, expected *watcher.LocalEntry) error {
	diskPath, err := resolveExistingLocalPath(s.mapping.LocalRoot, relPath)
	if expected == nil {
		if err == nil {
			return errLocalVanished
		}
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errLocalVanished
		}
		return err
	}
	info, statErr := os.Lstat(diskPath)
	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			return errLocalVanished
		}
		return statErr
	}
	if info.IsDir() || isSpecialOrSymlink(info.Mode()) {
		return errLocalVanished
	}
	if info.Size() != expected.Size || toUnixNano(info.ModTime()) != toUnixNano(expected.ModTime) {
		return errLocalVanished
	}
	if expected.LocalFileID != "" {
		fid, fidErr := watcher.FileID(diskPath)
		if fidErr != nil {
			if errors.Is(fidErr, os.ErrNotExist) {
				return errLocalVanished
			}
			return fidErr
		}
		if fid != expected.LocalFileID {
			return errLocalVanished
		}
	}
	return nil
}

func movedLocalChangedFromBase(base *state.Entry, local *watcher.LocalEntry) bool {
	if base == nil || local == nil {
		return false
	}
	if local.Size != base.Size || toUnixNano(local.ModTime) != base.LocalMtimeNS {
		return true
	}
	if local.LocalFileID != "" && base.LocalFileID != "" && local.LocalFileID != base.LocalFileID {
		return true
	}
	if local.ContentHash != "" && base.ContentHash != "" && local.ContentHash != base.ContentHash {
		return true
	}
	return false
}

func movedRemoteChangedFromBase(base *state.Entry, remote *backend.RemoteEntry) bool {
	if base == nil || remote == nil {
		return false
	}
	if remote.Size != base.Size || toUnixNano(remote.ModTime) != base.RemoteMtimeNS {
		return true
	}
	if remote.ETag != "" && base.RemoteETag != "" && remote.ETag != base.RemoteETag {
		return true
	}
	if remote.ContentHash != "" && base.ContentHash != "" && remote.ContentHash != base.ContentHash {
		return true
	}
	return false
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
	preserveLocal := !act.IsDir && movedLocalChangedFromBase(act.Base, act.Local)
	preserveRemote := !act.IsDir && movedRemoteChangedFromBase(act.Base, act.Remote)
	if act.Local != nil && !preserveLocal {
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
	if act.Remote != nil && !preserveRemote {
		e.RemoteID = act.Remote.RemoteID
		e.RemoteMtimeNS = toUnixNano(act.Remote.ModTime)
		e.RemoteETag = act.Remote.ETag
		if e.ContentHash == "" && act.Remote.ContentHash != "" && !preserveLocal {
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
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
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

func applyLocalModTime(absPath string, modTime time.Time) error {
	if modTime.IsZero() || modTime.Unix() <= 0 {
		return nil
	}
	t := modTime.UTC()
	return os.Chtimes(absPath, t, t)
}

func parentRel(relPath string) string {
	p := path.Dir(relPath)
	if p == "." || p == "/" {
		return ""
	}
	return p
}

func sortRelDirsBottomUp(dirs []string) {
	slices.SortFunc(dirs, func(a, b string) int {
		da := strings.Count(a, "/")
		db := strings.Count(b, "/")
		if da != db {
			return db - da
		}
		if len(a) != len(b) {
			return len(b) - len(a)
		}
		return strings.Compare(b, a)
	})
}

func (s *executionSession) setRemoteDirModTimes(remote []backend.RemoteEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range remote {
		if r.IsDir && !r.ModTime.IsZero() && r.ModTime.Unix() > 0 {
			s.remoteDirMtimes[r.RelPath] = r.ModTime.UTC()
		}
	}
}

func (s *executionSession) markTouchedLocalDir(relDir string) {
	relDir = strings.Trim(relDir, "/")
	if relDir == "" || relDir == "." {
		return
	}
	s.mu.Lock()
	for cur := relDir; cur != "" && cur != "."; cur = parentRel(cur) {
		s.touchedLocalDirs[cur] = struct{}{}
	}
	s.mu.Unlock()
}

func (s *executionSession) restoreTouchedLocalDirModTimes(ctx context.Context) {
	s.mu.Lock()
	if len(s.touchedLocalDirs) == 0 || len(s.remoteDirMtimes) == 0 {
		s.mu.Unlock()
		return
	}
	targets := make(map[string]time.Time)
	var dirs []string
	for relDir := range s.touchedLocalDirs {
		if mt, ok := s.remoteDirMtimes[relDir]; ok && !mt.IsZero() && mt.Unix() > 0 {
			targets[relDir] = mt
			dirs = append(dirs, relDir)
		}
	}
	s.mu.Unlock()
	if len(dirs) == 0 {
		return
	}

	sortRelDirsBottomUp(dirs)
	for _, relDir := range dirs {
		if ctx.Err() != nil {
			return
		}
		dirAbs, err := resolveExistingLocalPath(s.mapping.LocalRoot, relDir)
		if err != nil {
			continue
		}
		info, err := os.Lstat(dirAbs)
		if err != nil || !info.IsDir() {
			continue
		}
		if err := applyLocalModTime(dirAbs, targets[relDir]); err != nil {
			continue
		}
		if postInfo, statErr := os.Stat(dirAbs); statErr == nil {
			if baseEntry, ok := s.getBase(relDir); ok && baseEntry.Kind == state.EntryKindDir {
				baseEntry.LocalMtimeNS = toUnixNano(postInfo.ModTime())
				_ = s.upsertBase(ctx, baseEntry)
			}
		}
	}
}

func (s *executionSession) restoreCreatedRemoteDirModTimes(ctx context.Context) {
	setter, ok := s.remote.(backend.DirModTimeSetter)
	if !ok {
		return
	}

	s.mu.Lock()
	if len(s.createdRemoteDirs) == 0 {
		s.mu.Unlock()
		return
	}
	targets := make(map[string]time.Time, len(s.createdRemoteDirs))
	dirs := make([]string, 0, len(s.createdRemoteDirs))
	for relDir, mt := range s.createdRemoteDirs {
		if !mt.IsZero() && mt.Unix() > 0 {
			targets[relDir] = mt
			dirs = append(dirs, relDir)
		}
	}
	s.mu.Unlock()
	if len(dirs) == 0 {
		return
	}

	sortRelDirsBottomUp(dirs)
	for _, relDir := range dirs {
		if ctx.Err() != nil {
			return
		}
		modTime := targets[relDir]
		remPath := joinRemoteRel(s.remoteRoot, relDir)
		if err := withRetry(ctx, s.deps.backoff, func() error {
			return setter.SetDirModTime(ctx, remPath, modTime)
		}); err != nil {
			continue
		}
		if baseEntry, ok := s.getBase(relDir); ok && baseEntry.Kind == state.EntryKindDir {
			baseEntry.RemoteMtimeNS = toUnixNano(modTime)
			_ = s.upsertBase(ctx, baseEntry)
		}
	}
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

// collectIgnoredLocalPaths collects top-level preserved swap staging entries in localRoot
// and walks any selective-excluded local folder still present on disk so planner.Plan reserves
// stranded swap names and protects ignored files inside excluded trees with SkipUnsyncProtected.
func collectIgnoredLocalPaths(
	ctx context.Context,
	localRoot string,
	rules []state.SelectiveRule,
	matcher *ignore.Matcher,
	caseInsensitive bool,
) ([]string, error) {
	var out []string
	topEntries, err := os.ReadDir(localRoot)
	if err != nil {
		return nil, err
	}
	for _, entry := range topEntries {
		if isSwapTempName(entry.Name()) {
			out = append(out, entry.Name())
		}
	}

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
