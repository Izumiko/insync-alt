package watcher

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"

	"insync-alt/internal/ignore"
	"insync-alt/internal/pathutil"
)

// DefaultDebounce is the default event coalescing window applied by Watcher.
const DefaultDebounce = 500 * time.Millisecond

const (
	defaultStabilityWindow = 50 * time.Millisecond
	defaultMaxFSWQueue     = 16384
)

// EventKind identifies the coalesced filesystem change kind.
type EventKind string

const (
	EventCreate EventKind = "create"
	EventModify EventKind = "modify"
	EventDelete EventKind = "delete"
	EventRename EventKind = "rename"
)

// Event represents a debounced and settled local filesystem change event.
type Event struct {
	RelPath    string
	OldRelPath string
	Kind       EventKind
	IsDir      bool
	FileID     string
}

type pendingPhase uint8

const (
	phaseDebounce pendingPhase = iota
	phaseStabilizing
)

type pendingItem struct {
	relPath         string
	oldRelPath      string
	kind            EventKind
	isDir           bool
	createdInWindow bool
	deletedFileID   string
	phase           pendingPhase
	stableSize      int64
	stableModTime   time.Time
	readyAt         time.Time
}

type matcherUpdateReq struct {
	ctx     context.Context
	matcher *ignore.Matcher
	done    chan error
}

// Watcher monitors a local directory tree recursively via fsnotify, coalescing rapid bursts
// and verifying file size/mtime stability before emitting events.
type Watcher struct {
	absRoot   string
	matcher   *ignore.Matcher
	debounce  time.Duration
	stability time.Duration

	fsw        *fsnotify.Watcher
	eventsCh   chan Event
	warningsCh chan ScanWarning

	stopCh          chan struct{}
	runDoneCh       chan struct{}
	stopOnce        sync.Once
	closeFswOnce    sync.Once
	pumpOnce        sync.Once
	pumpWg          sync.WaitGroup
	matcherUpdateCh chan matcherUpdateReq

	fswMu             sync.Mutex
	fswEventsQ        []fsnotify.Event
	fswErrorsQ        []error
	fswEventsOverflow bool
	fswErrorsOverflow bool
	fswClosed         bool
	fswWake           chan struct{}
	maxFSWQueue       int

	mu                    sync.Mutex
	started               bool
	closed                bool
	closeErr              error
	wg                    sync.WaitGroup
	watchedDirs           map[string]struct{}
	syncignoreWatchedDirs map[string]struct{}
	ignoredDirs           map[string]struct{}
	knownFileID           map[string]string
	pending               map[string]*pendingItem
	suppressedDeletes     map[string]time.Time
}

// New constructs a Watcher rooted at localRoot with the given ignore matcher and debounce window.
// When debounce <= 0, DefaultDebounce (500 ms) is used.
func New(localRoot string, matcher *ignore.Matcher, debounce time.Duration) (*Watcher, error) {
	if strings.TrimSpace(localRoot) == "" {
		return nil, errors.New("watcher: empty localRoot")
	}
	absRoot, err := filepath.Abs(filepath.Clean(localRoot))
	if err != nil {
		return nil, fmt.Errorf("watcher: resolve root %q: %w", localRoot, err)
	}
	info, err := os.Stat(absRoot)
	if err != nil {
		return nil, fmt.Errorf("watcher: stat root %q: %w", absRoot, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("watcher: localRoot %q is not a directory", absRoot)
	}

	if debounce <= 0 {
		debounce = DefaultDebounce
	}
	stability := defaultStabilityWindow
	if debounce < 100*time.Millisecond {
		stability = max(debounce/2, 5*time.Millisecond)
	}

	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, fmt.Errorf("watcher: create fsnotify watcher: %w", err)
	}

	return &Watcher{
		absRoot:               absRoot,
		matcher:               matcher,
		debounce:              debounce,
		stability:             stability,
		fsw:                   fsw,
		eventsCh:              make(chan Event, 256),
		warningsCh:            make(chan ScanWarning, 128),
		stopCh:                make(chan struct{}),
		runDoneCh:             make(chan struct{}),
		matcherUpdateCh:       make(chan matcherUpdateReq),
		fswWake:               make(chan struct{}, 1),
		maxFSWQueue:           defaultMaxFSWQueue,
		watchedDirs:           make(map[string]struct{}),
		syncignoreWatchedDirs: make(map[string]struct{}),
		ignoredDirs:           make(map[string]struct{}),
		knownFileID:           make(map[string]string),
		pending:               make(map[string]*pendingItem),
		suppressedDeletes:     make(map[string]time.Time),
	}, nil
}

// Start attaches recursive directory watches under localRoot and launches the event coalescer.
func (w *Watcher) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errors.New("watcher: closed")
	}
	if w.started {
		w.mu.Unlock()
		return errors.New("watcher: already started")
	}

	// Drain fsnotify's unbuffered Events/Errors channels before walkAndWatch calls
	// fsw.Add across subdirectories, preventing Windows ReadDirectoryChangesW sendEvent deadlocks.
	w.startFSWPump()
	if err := w.walkAndWatch(ctx, w.absRoot, "", false, time.Time{}); err != nil {
		_ = w.closeFSW()
		w.mu.Unlock()
		w.pumpWg.Wait()
		return err
	}

	w.started = true
	w.wg.Add(1)
	w.mu.Unlock()

	go w.run(ctx)
	return nil
}

// Events returns the channel receiving settled filesystem change events.
func (w *Watcher) Events() <-chan Event {
	return w.eventsCh
}

// Warnings returns the channel receiving non-fatal watch and permission warnings.
func (w *Watcher) Warnings() <-chan ScanWarning {
	return w.warningsCh
}

// UpdateMatcher atomically swaps the watcher's ignore matcher and reconciles directory watches
// without interrupting active watching.
func (w *Watcher) UpdateMatcher(ctx context.Context, matcher *ignore.Matcher) error {
	if ctx == nil {
		ctx = context.Background()
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	if !w.started {
		w.matcher = matcher
		w.mu.Unlock()
		return nil
	}
	w.mu.Unlock()

	req := matcherUpdateReq{
		ctx:     ctx,
		matcher: matcher,
		done:    make(chan error, 1),
	}
	select {
	case w.matcherUpdateCh <- req:
	case <-w.stopCh:
		return nil
	case <-w.runDoneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-req.done:
		return err
	case <-w.stopCh:
		return nil
	case <-w.runDoneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close stops watching, drains background goroutines, and closes Events and Warnings channels.
func (w *Watcher) Close() error {
	w.stopOnce.Do(func() {
		close(w.stopCh)
	})

	w.mu.Lock()
	if w.closed {
		err := w.closeErr
		w.mu.Unlock()
		w.wg.Wait()
		w.pumpWg.Wait()
		return err
	}
	w.closed = true
	started := w.started
	err := w.closeFSW()
	w.closeErr = err
	w.mu.Unlock()

	if started {
		w.wg.Wait()
	} else {
		close(w.eventsCh)
		close(w.warningsCh)
	}
	w.pumpWg.Wait()
	return err
}

func (w *Watcher) startFSWPump() {
	w.pumpOnce.Do(func() {
		w.pumpWg.Add(1)
		go w.pumpFSW()
	})
}

func (w *Watcher) signalFSW() {
	select {
	case w.fswWake <- struct{}{}:
	default:
	}
}

func (w *Watcher) pumpFSW() {
	defer w.pumpWg.Done()

	maxQ := w.maxFSWQueue
	if maxQ <= 0 {
		maxQ = defaultMaxFSWQueue
	}

	fsEvents := w.fsw.Events
	fsErrors := w.fsw.Errors
	for fsEvents != nil || fsErrors != nil {
		select {
		case ev, ok := <-fsEvents:
			if !ok {
				fsEvents = nil
				continue
			}
			w.fswMu.Lock()
			if len(w.fswEventsQ) < maxQ {
				w.fswEventsQ = append(w.fswEventsQ, ev)
			} else {
				w.fswEventsOverflow = true
			}
			w.fswMu.Unlock()
			w.signalFSW()
		case err, ok := <-fsErrors:
			if !ok {
				fsErrors = nil
				continue
			}
			w.fswMu.Lock()
			if len(w.fswErrorsQ) < maxQ {
				w.fswErrorsQ = append(w.fswErrorsQ, err)
			} else {
				w.fswErrorsOverflow = true
			}
			w.fswMu.Unlock()
			w.signalFSW()
		}
	}

	w.fswMu.Lock()
	w.fswClosed = true
	w.fswMu.Unlock()
	w.signalFSW()
}

func (w *Watcher) drainFSWBatch() ([]fsnotify.Event, []error, bool, bool, bool) {
	w.fswMu.Lock()
	defer w.fswMu.Unlock()

	events := w.fswEventsQ
	w.fswEventsQ = nil
	errs := w.fswErrorsQ
	w.fswErrorsQ = nil
	eventsOverflow := w.fswEventsOverflow
	w.fswEventsOverflow = false
	errorsOverflow := w.fswErrorsOverflow
	w.fswErrorsOverflow = false
	return events, errs, eventsOverflow, errorsOverflow, w.fswClosed
}

func (w *Watcher) closeFSW() error {
	var err error
	w.closeFswOnce.Do(func() {
		if w.fsw != nil {
			err = w.fsw.Close()
		}
	})
	return err
}

func (w *Watcher) emitWarning(warn ScanWarning) {
	select {
	case w.warningsCh <- warn:
	default:
	}
}

func (w *Watcher) sendEvent(ctx context.Context, ev Event) bool {
	select {
	case w.eventsCh <- ev:
		return true
	case <-ctx.Done():
		return false
	case <-w.stopCh:
		return false
	}
}

func (w *Watcher) run(ctx context.Context) {
	defer func() {
		close(w.runDoneCh)
		_ = w.closeFSW()
		close(w.eventsCh)
		close(w.warningsCh)
		w.wg.Done()
	}()

	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	defer timer.Stop()

	timerActive := false
	armTimer := func(now time.Time) {
		if timerActive && !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		next, ok := w.nextDeadline()
		if !ok {
			timerActive = false
			return
		}
		delay := next.Sub(now)
		if delay < 0 {
			delay = 0
		}
		timer.Reset(delay)
		timerActive = true
	}

	isStopped := func() bool {
		select {
		case <-ctx.Done():
			return true
		case <-w.stopCh:
			return true
		default:
			return false
		}
	}

	var (
		eventsOverflowPending bool
		errorsOverflowPending bool
	)
	tryFlushOverflow := func() {
		if eventsOverflowPending {
			select {
			case w.warningsCh <- ScanWarning{Reason: "watcher event queue overflow; rescan recommended"}:
				eventsOverflowPending = false
			default:
			}
		}
		if errorsOverflowPending {
			select {
			case w.warningsCh <- ScanWarning{Reason: "watcher error queue overflow"}:
				errorsOverflowPending = false
			default:
			}
		}
	}
	nextOverflowSend := func() (chan<- ScanWarning, ScanWarning) {
		if eventsOverflowPending {
			return w.warningsCh, ScanWarning{Reason: "watcher event queue overflow; rescan recommended"}
		}
		if errorsOverflowPending {
			return w.warningsCh, ScanWarning{Reason: "watcher error queue overflow"}
		}
		return nil, ScanWarning{}
	}

	for {
		if isStopped() {
			return
		}
		select {
		case req := <-w.matcherUpdateCh:
			req.done <- w.applyMatcherUpdate(req.ctx, req.matcher)
			armTimer(time.Now())
			continue
		default:
		}

		events, errs, eventsOverflow, errorsOverflow, fswClosed := w.drainFSWBatch()
		if eventsOverflow {
			eventsOverflowPending = true
		}
		if errorsOverflow {
			errorsOverflowPending = true
		}
		tryFlushOverflow()
		if len(events) > 0 || len(errs) > 0 {
			now := time.Now()
			for _, ev := range events {
				if isStopped() {
					return
				}
				w.handleFSEvent(ctx, ev, now)
			}
			for _, err := range errs {
				if isStopped() {
					return
				}
				w.emitWarning(ScanWarning{
					Reason: "watcher error",
					Err:    err,
				})
			}
			tryFlushOverflow()
			now = time.Now()
			if next, ok := w.nextDeadline(); ok && !next.After(now) {
				if !w.flushReady(ctx, now) {
					return
				}
			}
			armTimer(time.Now())
			continue
		}
		if fswClosed && !eventsOverflowPending && !errorsOverflowPending {
			return
		}

		overflowCh, overflowWarn := nextOverflowSend()
		select {
		case <-ctx.Done():
			return
		case <-w.stopCh:
			return
		case overflowCh <- overflowWarn:
			if eventsOverflowPending {
				eventsOverflowPending = false
			} else {
				errorsOverflowPending = false
			}
		case <-w.fswWake:
		case req := <-w.matcherUpdateCh:
			req.done <- w.applyMatcherUpdate(req.ctx, req.matcher)
			armTimer(time.Now())
		case <-timer.C:
			timerActive = false
			if !w.flushReady(ctx, time.Now()) {
				return
			}
			armTimer(time.Now())
		}
	}
}

func (w *Watcher) nextDeadline() (time.Time, bool) {
	var earliest time.Time
	has := false
	for _, p := range w.pending {
		if !has || p.readyAt.Before(earliest) {
			earliest = p.readyAt
			has = true
		}
	}
	return earliest, has
}

func (w *Watcher) handleFSEvent(ctx context.Context, ev fsnotify.Event, now time.Time) {
	if !ev.Has(fsnotify.Create) && !ev.Has(fsnotify.Write) && !ev.Has(fsnotify.Remove) && !ev.Has(fsnotify.Rename) {
		return
	}

	absPath := filepath.Clean(ev.Name)
	relOS, err := filepath.Rel(w.absRoot, absPath)
	if err != nil || relOS == ".." || strings.HasPrefix(relOS, ".."+string(filepath.Separator)) {
		return
	}
	if relOS == "." {
		if ev.Has(fsnotify.Remove) {
			w.emitWarning(ScanWarning{Reason: "local root removed"})
		}
		return
	}

	relPath, normErr := pathutil.NormalizeRelPath(relOS)
	if normErr != nil {
		w.emitWarning(ScanWarning{
			RelPath: filepath.ToSlash(relOS),
			Reason:  "invalid relative path",
			Err:     normErr,
		})
		return
	}

	isControl := w.matcher != nil && w.matcher.IsControlFile(relPath)

	info, statErr := os.Lstat(absPath)
	isRemoveOrGoneRename := ev.Has(fsnotify.Remove) || (ev.Has(fsnotify.Rename) && errors.Is(statErr, os.ErrNotExist))
	if isRemoveOrGoneRename {
		fid := w.knownFileID[relPath]
		_, wasWatchedDir := w.watchedDirs[relPath]
		_, wasIgnoredDir := w.ignoredDirs[relPath]
		_, wasSyncignoreDir := w.syncignoreWatchedDirs[relPath]
		wasDir := wasWatchedDir || wasIgnoredDir || wasSyncignoreDir
		if wasIgnoredDir || wasSyncignoreDir {
			w.removeIgnoredTree(relPath)
		}
		if wasWatchedDir {
			w.removeWatchedTree(relPath, now)
		}
		if exp, suppressed := w.suppressedDeletes[relPath]; suppressed {
			delete(w.suppressedDeletes, relPath)
			if !now.After(exp) {
				return
			}
		}
		if (!isControl || wasDir) && isIgnoredRelPath(w.matcher, relPath, wasDir) {
			return
		}
		w.recordDelete(relPath, wasDir, fid, now)
		return
	}

	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			// Path vanished before stat; a paired Remove/Rename event will settle it if non-ignored.
			return
		}
		if !isControl && !isIgnoredRelPath(w.matcher, relPath, false) {
			w.emitWarning(ScanWarning{
				RelPath: relPath,
				Reason:  warningReason(statErr),
				Err:     statErr,
			})
		}
		return
	}

	isDir := info.IsDir()
	delete(w.suppressedDeletes, relPath)
	if !isDir {
		delete(w.ignoredDirs, relPath)
		delete(w.syncignoreWatchedDirs, relPath)
	}
	if skip, reason := isReparseOrSpecial(info.Mode()); skip {
		if (isDir || !isControl) && !isIgnoredRelPath(w.matcher, relPath, isDir) {
			w.emitWarning(ScanWarning{
				RelPath: relPath,
				Reason:  reason,
			})
		}
		return
	}

	if (isDir || !isControl) && isIgnoredRelPath(w.matcher, relPath, isDir) {
		if isDir {
			w.ignoredDirs[relPath] = struct{}{}
		}
		return
	}

	if isDir {
		if ev.Has(fsnotify.Create) || ev.Has(fsnotify.Rename) {
			if _, watched := w.watchedDirs[relPath]; !watched {
				_ = w.walkAndWatch(ctx, absPath, relPath, true, now)
				return
			}
			if ev.Has(fsnotify.Create) {
				w.recordCreate(relPath, true, now)
			}
		}
		// Ignore Write/Chmod on directories (Windows ReadDirectoryChangesW emits dir Write on child edits).
		return
	}

	if ev.Has(fsnotify.Create) {
		w.recordCreate(relPath, false, now)
		return
	}
	if ev.Has(fsnotify.Write) || ev.Has(fsnotify.Rename) {
		w.recordModify(relPath, now)
	}
}

func (w *Watcher) walkAndWatch(ctx context.Context, startAbs, startRel string, emitCreate bool, now time.Time) error {
	return filepath.WalkDir(startAbs, func(curAbs string, d fs.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-w.stopCh:
			return errors.New("watcher: stopped")
		default:
		}

		var relPath string
		if curAbs == w.absRoot {
			relPath = ""
		} else {
			relOS, err := filepath.Rel(w.absRoot, curAbs)
			if err != nil {
				return nil
			}
			normRel, normErr := pathutil.NormalizeRelPath(relOS)
			if normErr != nil {
				w.emitWarning(ScanWarning{
					RelPath: filepath.ToSlash(relOS),
					Reason:  "invalid relative path",
					Err:     normErr,
				})
				return skipEntry(d)
			}
			relPath = normRel
		}

		if walkErr != nil {
			if curAbs == startAbs && startRel == "" {
				return walkErr
			}
			w.emitWarning(ScanWarning{
				RelPath: relPath,
				Reason:  warningReason(walkErr),
				Err:     walkErr,
			})
			return nil
		}

		if relPath != "" {
			if isIgnoredRelPath(w.matcher, relPath, d.IsDir()) {
				if d.IsDir() {
					w.ignoredDirs[relPath] = struct{}{}
					if w.matcher != nil && w.matcher.IsSyncignoreDir(relPath) {
						if err := w.fsw.Add(curAbs); err != nil {
							w.emitWarning(ScanWarning{
								RelPath: relPath,
								Reason:  warningReason(err),
								Err:     err,
							})
						} else {
							w.syncignoreWatchedDirs[relPath] = struct{}{}
						}
					}
				}
				return skipEntry(d)
			}
			if skip, reason := isReparseOrSpecial(d.Type()); skip {
				w.emitWarning(ScanWarning{
					RelPath: relPath,
					Reason:  reason,
				})
				return skipEntry(d)
			}
		}

		if d.IsDir() {
			if err := w.fsw.Add(curAbs); err != nil {
				if relPath == "" {
					return fmt.Errorf("watcher: watch root %q: %w", curAbs, err)
				}
				w.emitWarning(ScanWarning{
					RelPath: relPath,
					Reason:  warningReason(err),
					Err:     err,
				})
				return fs.SkipDir
			}
			if relPath == "" {
				if w.matcher != nil && w.matcher.IsSyncignoreDir("") {
					return fs.SkipDir
				}
				return nil
			}
			w.watchedDirs[relPath] = struct{}{}
			if fid, err := FileID(curAbs); err == nil && fid != "" {
				w.knownFileID[relPath] = fid
			}
			if emitCreate {
				w.recordCreate(relPath, true, now)
			}
			return nil
		}

		if relPath != "" {
			if fid, err := FileID(curAbs); err == nil && fid != "" {
				w.knownFileID[relPath] = fid
			}
			if emitCreate {
				w.recordCreate(relPath, false, now)
			}
		}
		return nil
	})
}

func (w *Watcher) removeIgnoredTree(dirRel string) {
	prefix := dirRel + "/"
	for d := range w.ignoredDirs {
		if d == dirRel || strings.HasPrefix(d, prefix) {
			delete(w.ignoredDirs, d)
		}
	}
	for d := range w.syncignoreWatchedDirs {
		if d == dirRel || strings.HasPrefix(d, prefix) {
			delete(w.syncignoreWatchedDirs, d)
			_ = w.fsw.Remove(w.absForRel(d))
		}
	}
}

func (w *Watcher) applyMatcherUpdate(ctx context.Context, next *ignore.Matcher) error {
	if w.matcher.Equal(next) {
		return nil
	}
	w.matcher = next

	for k, p := range w.pending {
		if (p.isDir || !next.IsControlFile(k)) && isIgnoredRelPath(next, k, p.isDir) {
			delete(w.pending, k)
		}
	}

	for d := range w.watchedDirs {
		if isIgnoredRelPath(next, d, true) {
			delete(w.watchedDirs, d)
			if next != nil && next.IsSyncignoreDir(d) {
				w.syncignoreWatchedDirs[d] = struct{}{}
				w.ignoredDirs[d] = struct{}{}
			} else {
				_ = w.fsw.Remove(w.absForRel(d))
				w.ignoredDirs[d] = struct{}{}
			}
		}
	}

	for d := range w.syncignoreWatchedDirs {
		if next == nil || !next.IsSyncignoreDir(d) {
			delete(w.syncignoreWatchedDirs, d)
			_ = w.fsw.Remove(w.absForRel(d))
			if next != nil && isIgnoredRelPath(next, d, true) {
				w.ignoredDirs[d] = struct{}{}
			} else {
				delete(w.ignoredDirs, d)
			}
		}
	}

	return w.syncWatches(ctx)
}

func (w *Watcher) syncWatches(ctx context.Context) error {
	if w.matcher != nil && w.matcher.IsSyncignoreDir("") {
		for d := range w.watchedDirs {
			_ = w.fsw.Remove(w.absForRel(d))
		}
		clear(w.watchedDirs)
		for d := range w.syncignoreWatchedDirs {
			_ = w.fsw.Remove(w.absForRel(d))
		}
		clear(w.syncignoreWatchedDirs)
		clear(w.ignoredDirs)
		return nil
	}

	return filepath.WalkDir(w.absRoot, func(curAbs string, d fs.DirEntry, walkErr error) error {
		if ctx != nil {
			if err := ctx.Err(); err != nil {
				return err
			}
		}
		select {
		case <-w.stopCh:
			return errors.New("watcher: stopped")
		default:
		}
		if walkErr != nil {
			return nil
		}
		if curAbs == w.absRoot {
			return nil
		}
		relOS, err := filepath.Rel(w.absRoot, curAbs)
		if err != nil {
			return nil
		}
		relPath, normErr := pathutil.NormalizeRelPath(relOS)
		if normErr != nil {
			return skipEntry(d)
		}

		if isIgnoredRelPath(w.matcher, relPath, d.IsDir()) {
			if d.IsDir() {
				w.ignoredDirs[relPath] = struct{}{}
				if w.matcher != nil && w.matcher.IsSyncignoreDir(relPath) {
					if _, ok := w.syncignoreWatchedDirs[relPath]; !ok {
						if err := w.fsw.Add(curAbs); err == nil {
							w.syncignoreWatchedDirs[relPath] = struct{}{}
						}
					}
				}
			}
			return skipEntry(d)
		}

		if skip, _ := isReparseOrSpecial(d.Type()); skip {
			return skipEntry(d)
		}

		if d.IsDir() {
			delete(w.ignoredDirs, relPath)
			if _, ok := w.watchedDirs[relPath]; !ok {
				if err := w.fsw.Add(curAbs); err != nil {
					w.emitWarning(ScanWarning{
						RelPath: relPath,
						Reason:  warningReason(err),
						Err:     err,
					})
					return fs.SkipDir
				}
				w.watchedDirs[relPath] = struct{}{}
			}
			if _, hasFID := w.knownFileID[relPath]; !hasFID {
				if fid, err := FileID(curAbs); err == nil && fid != "" {
					w.knownFileID[relPath] = fid
				}
			}
			return nil
		}

		if _, hasFID := w.knownFileID[relPath]; !hasFID {
			if fid, err := FileID(curAbs); err == nil && fid != "" {
				w.knownFileID[relPath] = fid
			}
		}
		return nil
	})
}

func (w *Watcher) removeWatchedTree(dirRel string, now time.Time) {
	w.removeIgnoredTree(dirRel)
	prefix := dirRel + "/"
	for d := range w.watchedDirs {
		if d == dirRel || strings.HasPrefix(d, prefix) {
			delete(w.watchedDirs, d)
			_ = w.fsw.Remove(w.absForRel(d))
		}
	}
	for k, p := range w.pending {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		fid := w.knownFileID[k]
		delete(w.knownFileID, k)
		if p.kind == EventRename && p.oldRelPath != "" && p.oldRelPath != dirRel && !strings.HasPrefix(p.oldRelPath, prefix) {
			if w.rewriteRenameToOldDelete(p, fid, p.isDir, now) {
				continue
			}
		}
		delete(w.pending, k)
	}
	for k := range w.knownFileID {
		if k == dirRel || strings.HasPrefix(k, prefix) {
			delete(w.knownFileID, k)
		}
	}
}

func (w *Watcher) absForRel(relPath string) string {
	return filepath.Join(w.absRoot, filepath.FromSlash(relPath))
}

func (w *Watcher) recordCreate(relPath string, isDir bool, now time.Time) {
	fid, err := FileID(w.absForRel(relPath))
	if err == nil && fid != "" {
		if match := w.consumeMatchingPendingDelete(relPath, isDir, fid); match != nil {
			w.knownFileID[relPath] = fid
			w.suppressedDeletes[match.relPath] = now.Add(2 * w.debounce)
			if match.createdInWindow {
				w.pending[relPath] = &pendingItem{
					relPath:         relPath,
					kind:            EventCreate,
					isDir:           isDir,
					createdInWindow: true,
					phase:           phaseDebounce,
					readyAt:         now.Add(w.debounce),
				}
			} else {
				oldOrigin := match.oldRelPath
				if oldOrigin == "" {
					oldOrigin = match.relPath
				}
				w.pending[relPath] = &pendingItem{
					relPath:    relPath,
					oldRelPath: oldOrigin,
					kind:       EventRename,
					isDir:      isDir,
					phase:      phaseDebounce,
					readyAt:    now.Add(w.debounce),
				}
			}
			return
		}
		w.knownFileID[relPath] = fid
	}

	if p, ok := w.pending[relPath]; ok {
		if p.kind == EventDelete {
			p.kind = EventModify
			p.oldRelPath = ""
			p.deletedFileID = ""
			p.createdInWindow = false
		}
		p.isDir = isDir
		p.phase = phaseDebounce
		p.readyAt = now.Add(w.debounce)
		return
	}

	w.pending[relPath] = &pendingItem{
		relPath:         relPath,
		kind:            EventCreate,
		isDir:           isDir,
		createdInWindow: true,
		phase:           phaseDebounce,
		readyAt:         now.Add(w.debounce),
	}
}

func (w *Watcher) consumeMatchingPendingDelete(newRel string, isDir bool, fid string) *pendingItem {
	for path, p := range w.pending {
		if path == newRel || p.kind != EventDelete || p.isDir != isDir || p.deletedFileID != fid {
			continue
		}
		if _, err := os.Lstat(w.absForRel(path)); !errors.Is(err, os.ErrNotExist) {
			continue
		}
		delete(w.pending, path)
		return p
	}
	return nil
}

func (w *Watcher) recordModify(relPath string, now time.Time) {
	if fid, err := FileID(w.absForRel(relPath)); err == nil && fid != "" {
		w.knownFileID[relPath] = fid
	}
	if p, ok := w.pending[relPath]; ok {
		if p.kind == EventDelete {
			p.kind = EventModify
			p.oldRelPath = ""
			p.deletedFileID = ""
			p.createdInWindow = false
		}
		p.isDir = false
		p.phase = phaseDebounce
		p.readyAt = now.Add(w.debounce)
		return
	}

	w.pending[relPath] = &pendingItem{
		relPath: relPath,
		kind:    EventModify,
		isDir:   false,
		phase:   phaseDebounce,
		readyAt: now.Add(w.debounce),
	}
}

func (w *Watcher) rewriteRenameToOldDelete(p *pendingItem, fid string, isDir bool, now time.Time) bool {
	if p.kind != EventRename || p.oldRelPath == "" {
		return false
	}
	oldPath := p.oldRelPath
	if _, existsInPending := w.pending[oldPath]; existsInPending {
		return false
	}
	if _, err := os.Lstat(w.absForRel(oldPath)); !errors.Is(err, os.ErrNotExist) {
		return false
	}
	delete(w.pending, p.relPath)
	delete(w.knownFileID, p.relPath)
	w.suppressedDeletes[p.relPath] = now.Add(2 * w.debounce)
	w.pending[oldPath] = &pendingItem{
		relPath:       oldPath,
		kind:          EventDelete,
		isDir:         p.isDir || isDir,
		deletedFileID: fid,
		phase:         phaseDebounce,
		readyAt:       now.Add(w.debounce),
	}
	return true
}

func (w *Watcher) transitionVanishedToDelete(p *pendingItem, isDir bool, now time.Time) {
	fid := w.knownFileID[p.relPath]
	_, wasWatchedDir := w.watchedDirs[p.relPath]
	_, wasIgnoredDir := w.ignoredDirs[p.relPath]
	if wasWatchedDir {
		w.removeWatchedTree(p.relPath, now)
	} else if wasIgnoredDir || isDir || p.isDir {
		w.removeIgnoredTree(p.relPath)
	}
	delete(w.knownFileID, p.relPath)
	if w.rewriteRenameToOldDelete(p, fid, isDir || wasWatchedDir, now) {
		return
	}
	p.kind = EventDelete
	p.oldRelPath = ""
	p.isDir = p.isDir || isDir || wasWatchedDir
	p.deletedFileID = fid
	p.phase = phaseDebounce
	p.readyAt = now.Add(w.debounce)
}

func (w *Watcher) recordDelete(relPath string, isDir bool, fid string, now time.Time) {
	delete(w.knownFileID, relPath)

	if p, ok := w.pending[relPath]; ok {
		if w.rewriteRenameToOldDelete(p, fid, isDir, now) {
			return
		}
		wasDelete := p.kind == EventDelete
		p.oldRelPath = ""
		p.kind = EventDelete
		p.isDir = p.isDir || isDir
		if fid != "" || !wasDelete {
			p.deletedFileID = fid
		}
		p.phase = phaseDebounce
		p.readyAt = now.Add(w.debounce)
		return
	}

	w.pending[relPath] = &pendingItem{
		relPath:       relPath,
		kind:          EventDelete,
		isDir:         isDir,
		deletedFileID: fid,
		phase:         phaseDebounce,
		readyAt:       now.Add(w.debounce),
	}
}

func (w *Watcher) flushReady(ctx context.Context, now time.Time) bool {
	for k, exp := range w.suppressedDeletes {
		if now.After(exp) {
			delete(w.suppressedDeletes, k)
		}
	}

	var readyKeys []string
	for k, p := range w.pending {
		if !p.readyAt.After(now) {
			readyKeys = append(readyKeys, k)
		}
	}
	slices.Sort(readyKeys)

	for _, k := range readyKeys {
		p, ok := w.pending[k]
		if !ok || p.readyAt.After(now) {
			continue
		}
		if !w.settleItem(ctx, p, now) {
			return false
		}
	}
	return true
}

func (w *Watcher) scheduleStability(p *pendingItem, info fs.FileInfo, now time.Time) {
	p.phase = phaseStabilizing
	p.stableSize = info.Size()
	p.stableModTime = info.ModTime()
	p.readyAt = now.Add(w.stability)
}

func (w *Watcher) emitWithFileID(ctx context.Context, p *pendingItem, absPath string, isDir bool, now time.Time) bool {
	fid, err := FileID(absPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			w.transitionVanishedToDelete(p, isDir, now)
			return true
		}
		delete(w.pending, p.relPath)
		w.emitWarning(ScanWarning{
			RelPath: p.relPath,
			Reason:  warningReason(err),
			Err:     err,
		})
		return true
	}
	delete(w.pending, p.relPath)
	w.knownFileID[p.relPath] = fid
	return w.sendEvent(ctx, Event{
		RelPath:    p.relPath,
		OldRelPath: p.oldRelPath,
		Kind:       p.kind,
		IsDir:      isDir,
		FileID:     fid,
	})
}

func (w *Watcher) settleItem(ctx context.Context, p *pendingItem, now time.Time) bool {
	absPath := w.absForRel(p.relPath)
	info, statErr := os.Lstat(absPath)

	if p.kind == EventDelete {
		if statErr == nil {
			if info.IsDir() {
				delete(w.pending, p.relPath)
				return true
			}
			// Recreated after delete; re-verify stability before emitting Modify.
			p.kind = EventModify
			p.oldRelPath = ""
			p.deletedFileID = ""
			p.createdInWindow = false
			p.isDir = false
			w.scheduleStability(p, info, now)
			return true
		}
		delete(w.pending, p.relPath)
		return w.sendEvent(ctx, Event{
			RelPath: p.relPath,
			Kind:    EventDelete,
			IsDir:   p.isDir,
		})
	}

	if statErr != nil {
		if errors.Is(statErr, os.ErrNotExist) {
			w.transitionVanishedToDelete(p, p.isDir, now)
			return true
		}
		delete(w.pending, p.relPath)
		w.emitWarning(ScanWarning{
			RelPath: p.relPath,
			Reason:  warningReason(statErr),
			Err:     statErr,
		})
		return true
	}

	if skip, reason := isReparseOrSpecial(info.Mode()); skip {
		delete(w.pending, p.relPath)
		w.emitWarning(ScanWarning{
			RelPath: p.relPath,
			Reason:  reason,
		})
		return true
	}

	if p.isDir || info.IsDir() {
		return w.emitWithFileID(ctx, p, absPath, true, now)
	}

	if p.phase == phaseDebounce || info.Size() != p.stableSize || !info.ModTime().Equal(p.stableModTime) {
		w.scheduleStability(p, info, now)
		return true
	}

	return w.emitWithFileID(ctx, p, absPath, false, now)
}
