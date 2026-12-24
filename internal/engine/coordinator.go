package engine

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/ignore"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/planner"
	"insync-alt/internal/state"
	"insync-alt/internal/watcher"
)

const (
	defaultWorkerCount       = 4
	defaultReconcileInterval = 15 * time.Minute
	defaultFallbackPollSec   = 60
	activityRetentionRows    = 10000
	activityRetentionAge     = 30 * 24 * time.Hour
	maxFollowupRescans       = 3
)

// StoreFactory constructs a RemoteStore bound to an account and mapping.
type StoreFactory func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error)

// Options configures a Coordinator instance.
type Options struct {
	Store             *state.Store
	StoreFactory      StoreFactory
	ProgressBus       *ProgressBus
	Backoff           BackoffPolicy
	WorkerCount       int
	DebounceWindow    time.Duration
	ReconcileInterval time.Duration
	Hostname          string
	CaseInsensitiveFS *bool
	Now               func() time.Time
}

type cmdKind uint8

const (
	cmdTriggerScan cmdKind = iota + 1
	cmdPause
	cmdResume
	cmdRetry
	cmdResolveConflict
)

type mappingCmd struct {
	kind       cmdKind
	conflictID string
	resolution string
	done       chan error
}

type mappingActor struct {
	coord          *Coordinator
	mappingID      string
	remote         backend.RemoteStore
	watch          *watcher.Watcher
	unsyncWarnings map[string]string

	triggerCh chan struct{}
	cmdCh     chan mappingCmd

	passMu     sync.Mutex
	passCancel context.CancelFunc
	paused     atomic.Bool
}

// Coordinator orchestrates local watchers, remote change listeners, periodic reconcilers,
// conflict resolution, backoff/recovery, and state tracking across all mappings.
type Coordinator struct {
	store             *state.Store
	storeFactory      StoreFactory
	bus               *ProgressBus
	backoff           BackoffPolicy
	workerCount       int
	debounceWindow    time.Duration
	reconcileInterval time.Duration
	hostname          string
	caseInsensitiveFS bool
	now               func() time.Time

	mu          sync.RWMutex
	started     bool
	stopped     bool
	stopCh      chan struct{}
	cancel      context.CancelFunc
	batchWriter *state.BatchWriter
	actors      map[string]*mappingActor
	states      map[string]string
	wg          sync.WaitGroup
}

// NewCoordinator validates Options and constructs a Coordinator ready for Start.
func NewCoordinator(opts Options) (*Coordinator, error) {
	if opts.Store == nil {
		return nil, errors.New("engine: Options.Store cannot be nil")
	}
	if opts.StoreFactory == nil {
		return nil, errors.New("engine: Options.StoreFactory cannot be nil")
	}

	bus := opts.ProgressBus
	if bus == nil {
		bus = NewProgressBus()
	}
	workerCount := opts.WorkerCount
	if workerCount <= 0 {
		workerCount = defaultWorkerCount
	}
	debounce := opts.DebounceWindow
	if debounce <= 0 {
		debounce = watcher.DefaultDebounce
	}
	reconcileInterval := opts.ReconcileInterval
	if reconcileInterval <= 0 {
		reconcileInterval = defaultReconcileInterval
	}
	hostname := strings.TrimSpace(opts.Hostname)
	if hostname == "" {
		if h, err := os.Hostname(); err == nil && strings.TrimSpace(h) != "" {
			hostname = h
		} else {
			hostname = "host"
		}
	}
	caseInsensitive := runtime.GOOS == "windows"
	if opts.CaseInsensitiveFS != nil {
		caseInsensitive = *opts.CaseInsensitiveFS
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return &Coordinator{
		store:             opts.Store,
		storeFactory:      opts.StoreFactory,
		bus:               bus,
		backoff:           opts.Backoff,
		workerCount:       workerCount,
		debounceWindow:    debounce,
		reconcileInterval: reconcileInterval,
		hostname:          hostname,
		caseInsensitiveFS: caseInsensitive,
		now:               nowFn,
		actors:            make(map[string]*mappingActor),
		states:            make(map[string]string),
		stopCh:            make(chan struct{}),
	}, nil
}

// Start sweeps leftover staging temp files, prunes old activities, initializes per-mapping
// watchers and remote change listeners, and launches background reconciliation loops.
func (c *Coordinator) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return errors.New("engine: coordinator stopped")
	}
	if c.started {
		c.mu.Unlock()
		return errors.New("engine: coordinator already started")
	}

	if err := c.store.PruneActivities(ctx, activityRetentionRows, activityRetentionAge); err != nil {
		c.mu.Unlock()
		return fmt.Errorf("engine: prune activities: %w", err)
	}

	accounts, err := c.store.ListAccounts(ctx)
	if err != nil {
		c.mu.Unlock()
		return fmt.Errorf("engine: list accounts: %w", err)
	}
	acctByID := make(map[string]state.Account, len(accounts))
	for _, a := range accounts {
		acctByID[a.ID] = a
	}

	mappings, err := c.store.ListMappings(ctx)
	if err != nil {
		c.mu.Unlock()
		return fmt.Errorf("engine: list mappings: %w", err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	batchWriter := state.NewBatchWriter(c.store, 1000, 100*time.Millisecond)

	actors := make([]*mappingActor, 0, len(mappings))
	cleanupPartial := func() {
		cancel()
		for _, a := range actors {
			if a.watch != nil {
				_ = a.watch.Close()
			}
		}
		_ = batchWriter.Close()
	}

	for _, m := range mappings {
		acct, ok := acctByID[m.AccountID]
		if !ok {
			cleanupPartial()
			c.mu.Unlock()
			return fmt.Errorf("engine: mapping %q references missing account %q", m.ID, m.AccountID)
		}

		if err := sweepStagingTempFiles(m.LocalRoot); err != nil {
			cleanupPartial()
			c.mu.Unlock()
			return fmt.Errorf("engine: sweep staging files in %q: %w", m.LocalRoot, err)
		}

		remote, err := c.storeFactory(runCtx, acct, m)
		if err != nil {
			cleanupPartial()
			c.mu.Unlock()
			return fmt.Errorf("engine: create remote store for mapping %q: %w", m.ID, err)
		}

		matcher, err := c.buildIgnoreMatcher(ctx, m.ID)
		if err != nil {
			cleanupPartial()
			c.mu.Unlock()
			return fmt.Errorf("engine: build ignore matcher for mapping %q: %w", m.ID, err)
		}

		w, err := watcher.New(m.LocalRoot, matcher, c.debounceWindow)
		if err != nil {
			cleanupPartial()
			c.mu.Unlock()
			return fmt.Errorf("engine: create watcher for mapping %q: %w", m.ID, err)
		}
		if err := w.Start(runCtx); err != nil {
			_ = w.Close()
			cleanupPartial()
			c.mu.Unlock()
			return fmt.Errorf("engine: start watcher for mapping %q: %w", m.ID, err)
		}

		actor := &mappingActor{
			coord:          c,
			mappingID:      m.ID,
			remote:         remote,
			watch:          w,
			unsyncWarnings: make(map[string]string),
			triggerCh:      make(chan struct{}, 1),
			cmdCh:          make(chan mappingCmd, 16),
		}
		actor.paused.Store(m.Paused)
		actors = append(actors, actor)
		c.actors[m.ID] = actor
		if m.Paused {
			c.states[m.ID] = StatePaused
		} else {
			c.states[m.ID] = StateScanning
		}
	}

	c.started = true
	c.cancel = cancel
	c.batchWriter = batchWriter
	c.mu.Unlock()

	for _, actor := range actors {
		if !actor.paused.Load() {
			c.bus.PublishState(actor.mappingID, StateScanning, "")
			actor.enqueueTrigger()
		} else {
			c.bus.PublishState(actor.mappingID, StatePaused, "")
		}
		c.wg.Add(2)
		go actor.runLoop(runCtx)
		go actor.pumpEvents(runCtx)
	}
	return nil
}

// Stop cancels all background workers, closes filesystem watchers, and flushes/closes BatchWriter.
func (c *Coordinator) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return nil
	}
	c.stopped = true
	close(c.stopCh)
	started := c.started
	cancel := c.cancel
	bw := c.batchWriter
	actors := make([]*mappingActor, 0, len(c.actors))
	for _, a := range c.actors {
		actors = append(actors, a)
	}
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	var errs []error
	for _, a := range actors {
		a.cancelActivePass()
		if a.watch != nil {
			if err := a.watch.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	if started {
		c.wg.Wait()
	}
	if bw != nil {
		if err := bw.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// PauseMapping pauses reconciliation for mappingID and cancels any in-flight pass for it.
func (c *Coordinator) PauseMapping(ctx context.Context, mappingID string) error {
	return c.sendActorCmd(ctx, mappingID, mappingCmd{kind: cmdPause}, true)
}

// ResumeMapping unpauses mappingID and triggers an immediate reconciliation pass.
func (c *Coordinator) ResumeMapping(ctx context.Context, mappingID string) error {
	return c.sendActorCmd(ctx, mappingID, mappingCmd{kind: cmdResume}, false)
}

// PauseAll pauses all active mappings.
func (c *Coordinator) PauseAll(ctx context.Context) error {
	var errs []error
	for _, id := range c.mappingIDs() {
		if err := c.PauseMapping(ctx, id); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ResumeAll resumes all paused mappings.
func (c *Coordinator) ResumeAll(ctx context.Context) error {
	var errs []error
	for _, id := range c.mappingIDs() {
		if err := c.ResumeMapping(ctx, id); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// TriggerScan runs a serialized reconciliation pass for mappingID and waits for completion.
func (c *Coordinator) TriggerScan(ctx context.Context, mappingID string) error {
	return c.sendActorCmd(ctx, mappingID, mappingCmd{kind: cmdTriggerScan}, false)
}

// RetryAll resets backoff/degraded state and retries reconciliation across all non-paused mappings.
func (c *Coordinator) RetryAll(ctx context.Context) error {
	var errs []error
	for _, id := range c.mappingIDs() {
		if err := c.sendActorCmd(ctx, id, mappingCmd{kind: cmdRetry}, true); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// ResolveConflict resolves a pending conflict record with keep_local, keep_remote, or keep_both.
func (c *Coordinator) ResolveConflict(ctx context.Context, conflictID, resolution string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if strings.TrimSpace(conflictID) == "" {
		return errors.New("engine: conflictID cannot be empty")
	}
	switch resolution {
	case "keep_local", "keep_remote", "keep_both":
	default:
		return fmt.Errorf("engine: unsupported conflict resolution %q", resolution)
	}

	conflict, err := c.store.GetConflict(ctx, conflictID)
	if err != nil {
		return err
	}
	if conflict.Status != state.ConflictPending {
		return fmt.Errorf("engine: conflict %q is already %s", conflictID, conflict.Status)
	}
	mapping, err := c.store.GetMapping(ctx, conflict.MappingID)
	if err != nil {
		return err
	}
	if mapping.Mode == state.ModeBackup && resolution == "keep_remote" {
		return fmt.Errorf("engine: keep_remote resolution is forbidden on backup mapping %q", mapping.ID)
	}

	return c.sendActorCmd(ctx, conflict.MappingID, mappingCmd{
		kind:       cmdResolveConflict,
		conflictID: conflictID,
		resolution: resolution,
	}, false)
}

// MappingState returns the current runtime state string for mappingID.
func (c *Coordinator) MappingState(mappingID string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.states[mappingID]
}

// Progress returns the live in-memory snapshot of active file transfers.
func (c *Coordinator) Progress() []TransferItemProgress {
	return c.bus.SnapshotProgress()
}

func (c *Coordinator) mappingIDs() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ids := make([]string, 0, len(c.actors))
	for id := range c.actors {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func (c *Coordinator) getActor(mappingID string) (*mappingActor, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if !c.started || c.stopped {
		return nil, errors.New("engine: coordinator not running")
	}
	a, ok := c.actors[mappingID]
	if !ok {
		return nil, fmt.Errorf("engine: unknown mapping %q", mappingID)
	}
	return a, nil
}

func (c *Coordinator) sendActorCmd(ctx context.Context, mappingID string, cmd mappingCmd, interruptActive bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	actor, err := c.getActor(mappingID)
	if err != nil {
		return err
	}
	if interruptActive {
		actor.cancelActivePass()
	}
	cmd.done = make(chan error, 1)
	select {
	case actor.cmdCh <- cmd:
	case <-c.stopCh:
		return errors.New("engine: coordinator stopped")
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-cmd.done:
		return err
	case <-c.stopCh:
		return errors.New("engine: coordinator stopped")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *Coordinator) setMappingState(mappingID, st, errMsg string) {
	c.mu.Lock()
	prev := c.states[mappingID]
	c.states[mappingID] = st
	c.mu.Unlock()

	if prev != st || errMsg != "" {
		c.bus.PublishState(mappingID, st, errMsg)
	}
}

func (c *Coordinator) persistRestingMappingStatus(ctx context.Context, mapping state.Mapping, st string) {
	if mapping.Status == st && mapping.Paused == (st == StatePaused) {
		return
	}
	mapping.Status = st
	mapping.Paused = st == StatePaused
	_, _ = c.store.UpdateMapping(ctx, mapping)
}

func (c *Coordinator) buildIgnoreMatcher(ctx context.Context, mappingID string) (*ignore.Matcher, error) {
	globalRules, err := c.store.ListIgnoreRules(ctx, state.ScopeGlobal)
	if err != nil {
		return nil, err
	}
	mappingRules, err := c.store.ListIgnoreRules(ctx, mappingID)
	if err != nil {
		return nil, err
	}
	lines := make([]string, 0, len(globalRules)+len(mappingRules))
	for _, r := range globalRules {
		lines = append(lines, r.Pattern)
	}
	for _, r := range mappingRules {
		lines = append(lines, r.Pattern)
	}
	return ignore.NewMatcher(lines)
}

func (c *Coordinator) resolveConflictPolicy(ctx context.Context, m state.Mapping) (string, error) {
	if m.ConflictPolicy == state.PolicyQueue || m.ConflictPolicy == state.PolicyAutoRename {
		return m.ConflictPolicy, nil
	}
	val, ok, err := c.store.GetSetting(ctx, "default_conflict_policy")
	if err != nil {
		return "", err
	}
	if ok && (val == state.PolicyQueue || val == state.PolicyAutoRename) {
		return val, nil
	}
	return state.PolicyQueue, nil
}

func (a *mappingActor) enqueueTrigger() {
	select {
	case a.triggerCh <- struct{}{}:
	default:
	}
}

func (a *mappingActor) cancelActivePass() {
	a.passMu.Lock()
	cancel := a.passCancel
	a.passMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (a *mappingActor) pumpEvents(runCtx context.Context) {
	defer a.coord.wg.Done()

	var remoteChanges <-chan backend.ChangeEvent
	if a.remote.Capabilities().SupportsChangeNotify {
		if ch, err := a.remote.WatchChanges(runCtx); err == nil {
			remoteChanges = ch
		}
	}

	reconcileTicker := time.NewTicker(a.coord.reconcileInterval)
	defer reconcileTicker.Stop()

	var pollTicker *time.Ticker
	var pollCh <-chan time.Time
	if remoteChanges == nil {
		m, err := a.coord.store.GetMapping(runCtx, a.mappingID)
		pollSec := defaultFallbackPollSec
		if err == nil && m.PollIntervalSec > 0 {
			pollSec = m.PollIntervalSec
		}
		pollTicker = time.NewTicker(time.Duration(pollSec) * time.Second)
		pollCh = pollTicker.C
		defer pollTicker.Stop()
	}

	watchEvents := a.watch.Events()
	watchWarnings := a.watch.Warnings()

	for {
		select {
		case <-runCtx.Done():
			return
		case _, ok := <-watchEvents:
			if !ok {
				watchEvents = nil
				continue
			}
			a.enqueueTrigger()
		case warn, ok := <-watchWarnings:
			if !ok {
				watchWarnings = nil
				continue
			}
			msg := warn.Reason
			if warn.Err != nil {
				msg = fmt.Sprintf("%s: %v", warn.Reason, warn.Err)
			}
			ev := state.ActivityEvent{
				MappingID: a.mappingID,
				RelPath:   warn.RelPath,
				Kind:      "warning",
				Message:   msg,
				CreatedAt: a.coord.now().UTC(),
			}
			_ = a.coord.store.AppendActivity(runCtx, ev)
			a.coord.bus.PublishActivity(ev)
		case _, ok := <-remoteChanges:
			if !ok {
				remoteChanges = nil
				continue
			}
			a.enqueueTrigger()
		case <-pollCh:
			a.enqueueTrigger()
		case <-reconcileTicker.C:
			_ = a.coord.store.PruneActivities(runCtx, activityRetentionRows, activityRetentionAge)
			a.enqueueTrigger()
		}
	}
}

func (a *mappingActor) runLoop(runCtx context.Context) {
	defer a.coord.wg.Done()

	for {
		// Prioritize explicit commands over background triggers.
		select {
		case cmd := <-a.cmdCh:
			a.handleCmd(runCtx, cmd)
			continue
		default:
		}

		select {
		case <-runCtx.Done():
			return
		case cmd := <-a.cmdCh:
			a.handleCmd(runCtx, cmd)
		case <-a.triggerCh:
			if a.paused.Load() {
				continue
			}
			_ = a.runReconcile(runCtx, "full_reconcile")
		}
	}
}

func (a *mappingActor) handleCmd(runCtx context.Context, cmd mappingCmd) {
	switch cmd.kind {
	case cmdPause:
		a.paused.Store(true)
		m, err := a.coord.store.GetMapping(runCtx, a.mappingID)
		if err == nil {
			m.Paused = true
			m.Status = StatePaused
			_, err = a.coord.store.UpdateMapping(runCtx, m)
		}
		a.coord.setMappingState(a.mappingID, StatePaused, "")
		cmd.done <- err

	case cmdResume:
		a.paused.Store(false)
		m, err := a.coord.store.GetMapping(runCtx, a.mappingID)
		if err == nil {
			m.Paused = false
			m.Status = StateIdle
			_, err = a.coord.store.UpdateMapping(runCtx, m)
		}
		if err != nil {
			cmd.done <- err
			return
		}
		cmd.done <- a.runReconcile(runCtx, "full_reconcile")

	case cmdTriggerScan:
		if a.paused.Load() {
			cmd.done <- fmt.Errorf("engine: mapping %q is paused", a.mappingID)
			return
		}
		cmd.done <- a.runReconcile(runCtx, "full_reconcile")

	case cmdRetry:
		if a.paused.Load() {
			cmd.done <- nil
			return
		}
		if st, err := a.coord.store.GetMappingSyncState(runCtx, a.mappingID); err == nil {
			st.ConsecutiveFailures = 0
			st.LastError = ""
			st.UpdatedAt = a.coord.now().UTC()
			_ = a.coord.store.UpsertMappingSyncState(runCtx, st)
		}
		cmd.done <- a.runReconcile(runCtx, "full_reconcile")

	case cmdResolveConflict:
		cmd.done <- a.resolveConflict(runCtx, cmd.conflictID, cmd.resolution)
	}
}

func (a *mappingActor) runReconcile(runCtx context.Context, triggerMode string) error {
	for pass := 0; pass < maxFollowupRescans; pass++ {
		if a.paused.Load() || runCtx.Err() != nil {
			return runCtx.Err()
		}
		needsRescan, err := a.runSinglePass(runCtx, triggerMode)
		if err != nil {
			return err
		}
		if !needsRescan {
			return nil
		}
	}
	return nil
}

func (a *mappingActor) runSinglePass(runCtx context.Context, triggerMode string) (bool, error) {
	passCtx, passCancel := context.WithCancel(runCtx)
	a.passMu.Lock()
	a.passCancel = passCancel
	a.passMu.Unlock()
	defer func() {
		passCancel()
		a.passMu.Lock()
		a.passCancel = nil
		a.passMu.Unlock()
	}()

	if err := a.coord.batchWriter.Flush(passCtx); err != nil {
		return false, err
	}

	m, err := a.coord.store.GetMapping(passCtx, a.mappingID)
	if err != nil {
		return false, err
	}
	if m.Paused || a.paused.Load() {
		a.coord.setMappingState(a.mappingID, StatePaused, "")
		return false, nil
	}

	a.coord.setMappingState(a.mappingID, StateScanning, "")

	policy, err := a.coord.resolveConflictPolicy(passCtx, m)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}
	matcher, err := a.coord.buildIgnoreMatcher(passCtx, m.ID)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}
	selectiveRules, err := a.coord.store.ListSelectiveRules(passCtx, m.ID)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}
	baseEntries, err := a.coord.store.ListEntries(passCtx, m.ID)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}
	pendingConflicts, err := a.coord.store.ListConflicts(passCtx, m.ID, state.ConflictPending)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}

	localEntries, warnings, err := watcher.ScanLocalTree(passCtx, m.LocalRoot, matcher)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}
	for _, w := range warnings {
		msg := w.Reason
		if w.Err != nil {
			msg = fmt.Sprintf("%s: %v", w.Reason, w.Err)
		}
		ev := state.ActivityEvent{
			MappingID: m.ID,
			RelPath:   w.RelPath,
			Kind:      "warning",
			Message:   msg,
			CreatedAt: a.coord.now().UTC(),
		}
		_ = a.coord.store.AppendActivity(passCtx, ev)
		a.coord.bus.PublishActivity(ev)
	}

	ignoredLocalPaths, err := collectIgnoredLocalPaths(passCtx, m.LocalRoot, selectiveRules, matcher, a.coord.caseInsensitiveFS)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}

	remoteRoot := normalizeRemoteRoot(m.RemoteRoot)
	var rawRemote []backend.RemoteEntry
	if err := withRetry(passCtx, a.coord.backoff, func() error {
		var listErr error
		rawRemote, listErr = a.remote.List(passCtx, remoteRoot)
		if remoteRoot != "" && errors.Is(listErr, backend.ErrNotFound) {
			rawRemote = nil
			return nil
		}
		return listErr
	}); err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}

	remoteEntries := make([]backend.RemoteEntry, 0, len(rawRemote))
	for _, r := range rawRemote {
		rel, ok := trimRemoteRel(remoteRoot, r.RelPath)
		if !ok || rel == "" {
			continue
		}
		r.RelPath = rel
		r.NormKey = pathutil.NormKey(rel)
		remoteEntries = append(remoteEntries, r)
	}

	populateLazyHashes(passCtx, m.LocalRoot, baseEntries, localEntries, remoteEntries, a.coord.caseInsensitiveFS)

	planRes := planner.Plan(planner.PlanInput{
		Mapping:                 m,
		EffectiveConflictPolicy: policy,
		Hostname:                a.coord.hostname,
		Now:                     a.coord.now().UTC(),
		CaseInsensitiveFS:       a.coord.caseInsensitiveFS,
		Base:                    baseEntries,
		Local:                   localEntries,
		Remote:                  remoteEntries,
		SelectiveRules:          selectiveRules,
		IgnoreMatcher:           matcher,
		PendingConflicts:        pendingConflicts,
		IgnoredLocalPaths:       ignoredLocalPaths,
	})

	if hasMutationActions(planRes.Actions) {
		a.coord.setMappingState(a.mappingID, StateSyncing, "")
	}

	// Clear stale unsync warning keys if paths are no longer protected in this plan.
	activeProtected := make(map[string]bool)
	for _, act := range planRes.Actions {
		if act.Kind == planner.SkipUnsyncProtected {
			activeProtected[act.RelPath] = true
		}
	}
	for k := range a.unsyncWarnings {
		if !activeProtected[k] {
			delete(a.unsyncWarnings, k)
		}
	}

	sess := newExecutionSession(a.coord.execDeps(), m, a.remote, baseEntries, a.unsyncWarnings)
	needsRescan, err := sess.execute(passCtx, planRes.Actions)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}

	now := a.coord.now().UTC()
	_ = a.coord.store.UpsertMappingSyncState(runCtx, state.MappingSyncState{
		MappingID:           m.ID,
		LastMode:            triggerMode,
		LastSuccessAt:       now,
		ConsecutiveFailures: 0,
		LastError:           "",
		UpdatedAt:           now,
	})

	remainingConflicts, err := a.coord.store.ListConflicts(runCtx, m.ID, state.ConflictPending)
	if err == nil && len(remainingConflicts) > 0 {
		a.coord.persistRestingMappingStatus(runCtx, m, StateConflict)
		a.coord.setMappingState(a.mappingID, StateConflict, "")
	} else {
		a.coord.persistRestingMappingStatus(runCtx, m, StateIdle)
		a.coord.setMappingState(a.mappingID, StateIdle, "")
	}
	return needsRescan, nil
}

func (a *mappingActor) failPass(runCtx context.Context, m state.Mapping, triggerMode string, err error) (bool, error) {
	if a.paused.Load() {
		a.coord.persistRestingMappingStatus(runCtx, m, StatePaused)
		a.coord.setMappingState(a.mappingID, StatePaused, "")
		return false, nil
	}
	if errors.Is(err, context.Canceled) && runCtx.Err() != nil {
		return false, err
	}
	if errors.Is(err, context.Canceled) {
		// Interrupted by pause/retry command; caller handles state transition.
		return false, err
	}

	now := a.coord.now().UTC()
	prev, getErr := a.coord.store.GetMappingSyncState(runCtx, m.ID)
	failures := 1
	var lastSuccess time.Time
	if getErr == nil {
		failures = prev.ConsecutiveFailures + 1
		lastSuccess = prev.LastSuccessAt
	}
	_ = a.coord.store.UpsertMappingSyncState(runCtx, state.MappingSyncState{
		MappingID:           m.ID,
		LastMode:            triggerMode,
		LastSuccessAt:       lastSuccess,
		ConsecutiveFailures: failures,
		LastError:           err.Error(),
		UpdatedAt:           now,
	})
	a.coord.persistRestingMappingStatus(runCtx, m, StateDegraded)
	a.coord.setMappingState(a.mappingID, StateDegraded, err.Error())

	ev := state.ActivityEvent{
		MappingID: m.ID,
		Kind:      "error",
		Message:   err.Error(),
		CreatedAt: now,
	}
	_ = a.coord.store.AppendActivity(runCtx, ev)
	a.coord.bus.PublishActivity(ev)
	return false, err
}

func (a *mappingActor) resolveConflict(ctx context.Context, conflictID, resolution string) error {
	c, err := a.coord.store.GetConflict(ctx, conflictID)
	if err != nil {
		return err
	}
	if c.Status != state.ConflictPending {
		return fmt.Errorf("engine: conflict %q is already %s", conflictID, c.Status)
	}
	m, err := a.coord.store.GetMapping(ctx, a.mappingID)
	if err != nil {
		return err
	}
	if m.Mode == state.ModeBackup && resolution == "keep_remote" {
		return fmt.Errorf("engine: keep_remote resolution is forbidden on backup mapping %q", m.ID)
	}

	if err := a.coord.batchWriter.Flush(ctx); err != nil {
		return err
	}
	baseEntries, err := a.coord.store.ListEntries(ctx, m.ID)
	if err != nil {
		return err
	}
	sess := newExecutionSession(a.coord.execDeps(), m, a.remote, baseEntries, a.unsyncWarnings)
	defer func() {
		_ = a.coord.batchWriter.Flush(context.Background())
		a.coord.bus.ClearMappingTransfers(m.ID)
	}()

	if err := a.executeConflictResolution(ctx, sess, m, c, resolution); err != nil {
		return err
	}
	if err := a.coord.batchWriter.Flush(ctx); err != nil {
		return err
	}
	if err := a.coord.store.ResolveConflictRecord(ctx, c.ID, resolution); err != nil {
		return err
	}

	resolved, err := a.coord.store.GetConflict(ctx, c.ID)
	if err == nil {
		a.coord.bus.PublishConflict(EventConflictResolved, resolved)
	}
	_ = sess.appendActivity(ctx, c.RelPath, "conflict_resolved", fmt.Sprintf("resolved %s conflict with %s", c.Kind, resolution))

	if sess.needsRescan && !a.paused.Load() {
		_ = a.runReconcile(ctx, "full_reconcile")
		return nil
	}

	if a.paused.Load() {
		a.coord.setMappingState(m.ID, StatePaused, "")
		return nil
	}
	remaining, err := a.coord.store.ListConflicts(ctx, m.ID, state.ConflictPending)
	if err == nil && len(remaining) > 0 {
		a.coord.persistRestingMappingStatus(ctx, m, StateConflict)
		a.coord.setMappingState(m.ID, StateConflict, "")
	} else {
		a.coord.persistRestingMappingStatus(ctx, m, StateIdle)
		a.coord.setMappingState(m.ID, StateIdle, "")
	}
	return nil
}

func (a *mappingActor) executeConflictResolution(
	ctx context.Context,
	sess *executionSession,
	m state.Mapping,
	c state.Conflict,
	resolution string,
) error {
	remoteRoot := normalizeRemoteRoot(m.RemoteRoot)
	remRel := joinRemoteRel(remoteRoot, c.RelPath)

	localDiskPath, localErr := resolveExistingLocalPath(m.LocalRoot, c.RelPath)
	var localInfo os.FileInfo
	hasLocal := false
	if localErr == nil {
		if st, stErr := os.Lstat(localDiskPath); stErr == nil {
			localInfo = st
			hasLocal = true
		}
	}

	var remEntry backend.RemoteEntry
	hasRemote := false
	if err := withRetry(ctx, a.coord.backoff, func() error {
		st, stErr := a.remote.Stat(ctx, remRel)
		if errors.Is(stErr, backend.ErrNotFound) {
			hasRemote = false
			return nil
		}
		if stErr != nil {
			return stErr
		}
		remEntry = st
		hasRemote = true
		return nil
	}); err != nil {
		return err
	}

	existsOnEither := func(candidate string) bool {
		if _, err := resolveExistingLocalPath(m.LocalRoot, candidate); err == nil {
			return true
		}
		if _, err := a.remote.Stat(ctx, joinRemoteRel(remoteRoot, candidate)); err == nil {
			return true
		}
		return false
	}

	switch resolution {
	case "keep_local":
		if c.Kind == planner.ConflictPathCaseCollision {
			if hasRemote {
				if err := sess.executeDeleteRemote(ctx, planner.Action{RelPath: c.RelPath, IsDir: remEntry.IsDir}); err != nil {
					return err
				}
			}
			return nil
		}
		if !hasLocal {
			if hasRemote {
				return sess.executeDeleteRemote(ctx, planner.Action{RelPath: c.RelPath, IsDir: remEntry.IsDir})
			}
			return sess.deleteBase(ctx, c.RelPath)
		}
		if hasRemote && remEntry.IsDir != localInfo.IsDir() {
			if err := sess.executeDeleteRemote(ctx, planner.Action{RelPath: c.RelPath, IsDir: remEntry.IsDir}); err != nil {
				return err
			}
		}
		if localInfo.IsDir() {
			if err := sess.executeMkdirRemote(ctx, planner.Action{RelPath: c.RelPath, IsDir: true}); err != nil {
				return err
			}
			sess.markNeedsRescan()
			return nil
		}
		return sess.executeUpload(ctx, c.RelPath)

	case "keep_remote":
		if c.Kind == planner.ConflictPathCaseCollision {
			if err := a.clearCollidingCasings(ctx, sess, remoteRoot, c); err != nil {
				return err
			}
		}
		if !hasRemote {
			if hasLocal {
				if localInfo.IsDir() {
					if err := os.RemoveAll(localDiskPath); err != nil {
						return err
					}
					return sess.deleteBase(ctx, c.RelPath)
				}
				return sess.executeDeleteLocal(ctx, planner.Action{RelPath: c.RelPath, IsDir: false})
			}
			return sess.deleteBase(ctx, c.RelPath)
		}
		if hasLocal && localInfo.IsDir() != remEntry.IsDir {
			if localInfo.IsDir() {
				if err := os.RemoveAll(localDiskPath); err != nil {
					return err
				}
			} else if err := os.Remove(localDiskPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		if remEntry.IsDir {
			if err := sess.executeMkdirLocal(ctx, planner.Action{RelPath: c.RelPath, IsDir: true, Remote: &remEntry}); err != nil {
				return err
			}
			sess.markNeedsRescan()
			return nil
		}
		return sess.executeDownload(ctx, c.RelPath, c.RelPath, &remEntry)

	case "keep_both":
		if m.Mode == state.ModeBackup {
			if hasRemote {
				cloudCopy := pathutil.CloudConflictName(c.RelPath, a.coord.now().UTC(), existsOnEither)
				if _, err := sess.moveRemoteWithFallback(ctx, remRel, joinRemoteRel(remoteRoot, cloudCopy), remEntry.IsDir); err != nil {
					return err
				}
			}
			if !hasLocal {
				return sess.deleteBase(ctx, c.RelPath)
			}
			if localInfo.IsDir() {
				if err := sess.executeMkdirRemote(ctx, planner.Action{RelPath: c.RelPath, IsDir: true}); err != nil {
					return err
				}
				sess.markNeedsRescan()
				return nil
			}
			return sess.executeUpload(ctx, c.RelPath)
		}

		// Two-way keep_both:
		if c.Kind == planner.ConflictPathCaseCollision {
			if !hasRemote {
				return nil
			}
			copyRel := pathutil.LocalConflictName(c.RelPath, a.coord.hostname, a.coord.now().UTC(), existsOnEither)
			return sess.executeAutoRenameLocalConflict(ctx, planner.Action{
				Kind:          planner.AutoRenameLocalConflict,
				RelPath:       c.RelPath,
				TargetRelPath: copyRel,
				IsDir:         remEntry.IsDir,
				ConflictKind:  planner.ConflictPathCaseCollision,
				Remote:        &remEntry,
			})
		}

		if hasLocal && !hasRemote {
			copyRel := pathutil.LocalConflictName(c.RelPath, a.coord.hostname, a.coord.now().UTC(), existsOnEither)
			return sess.executeAutoRenameLocalConflict(ctx, planner.Action{
				Kind:          planner.AutoRenameLocalConflict,
				RelPath:       c.RelPath,
				TargetRelPath: copyRel,
				IsDir:         localInfo.IsDir(),
				ConflictKind:  planner.ConflictLocalEditRemoteDelete,
				Local:         &watcher.LocalEntry{RelPath: c.RelPath, IsDir: localInfo.IsDir()},
			})
		}
		if !hasLocal && hasRemote {
			if remEntry.IsDir {
				if err := sess.executeMkdirLocal(ctx, planner.Action{RelPath: c.RelPath, IsDir: true, Remote: &remEntry}); err != nil {
					return err
				}
				sess.markNeedsRescan()
				return nil
			}
			return sess.executeDownload(ctx, c.RelPath, c.RelPath, &remEntry)
		}
		if hasLocal && hasRemote {
			copyRel := pathutil.LocalConflictName(c.RelPath, a.coord.hostname, a.coord.now().UTC(), existsOnEither)
			if err := sess.executeAutoRenameLocalConflict(ctx, planner.Action{
				Kind:          planner.AutoRenameLocalConflict,
				RelPath:       c.RelPath,
				TargetRelPath: copyRel,
				IsDir:         localInfo.IsDir(),
				ConflictKind:  planner.ConflictLocalEditRemoteEdit,
				Local:         &watcher.LocalEntry{RelPath: c.RelPath, IsDir: localInfo.IsDir()},
				Remote:        &remEntry,
			}); err != nil {
				return err
			}
			if remEntry.IsDir {
				if err := sess.executeMkdirLocal(ctx, planner.Action{RelPath: c.RelPath, IsDir: true, Remote: &remEntry}); err != nil {
					return err
				}
				sess.markNeedsRescan()
				return nil
			}
			return sess.executeDownload(ctx, c.RelPath, c.RelPath, &remEntry)
		}
		return sess.deleteBase(ctx, c.RelPath)
	}
	return nil
}

func (a *mappingActor) clearCollidingCasings(ctx context.Context, sess *executionSession, remoteRoot string, c state.Conflict) error {
	var all []backend.RemoteEntry
	if err := withRetry(ctx, a.coord.backoff, func() error {
		var err error
		all, err = a.remote.List(ctx, remoteRoot)
		return err
	}); err != nil {
		return err
	}
	for _, r := range all {
		rel, ok := trimRemoteRel(remoteRoot, r.RelPath)
		if !ok || rel == "" {
			continue
		}
		if pathutil.NormKey(rel) == c.NormKey && rel != c.RelPath {
			if err := sess.executeDeleteRemote(ctx, planner.Action{RelPath: rel, IsDir: r.IsDir}); err != nil {
				return err
			}
		}
	}
	if p, err := resolveExistingCaseInsensitivePath(sess.mapping.LocalRoot, c.RelPath); err == nil {
		if st, stErr := os.Lstat(p); stErr == nil {
			if st.IsDir() {
				_ = os.RemoveAll(p)
			} else {
				_ = os.Remove(p)
			}
		}
	}
	return nil
}

func (c *Coordinator) execDeps() executorDeps {
	return executorDeps{
		store:             c.store,
		batch:             c.batchWriter,
		bus:               c.bus,
		backoff:           c.backoff,
		workerCount:       c.workerCount,
		hostname:          c.hostname,
		caseInsensitiveFS: c.caseInsensitiveFS,
		now:               c.now,
	}
}

func hasMutationActions(actions []planner.Action) bool {
	for _, a := range actions {
		switch a.Kind {
		case planner.MkdirLocal, planner.MkdirRemote,
			planner.MoveLocal, planner.MoveRemote,
			planner.AutoRenameLocalConflict, planner.AutoRenameRemoteConflict,
			planner.Upload, planner.Download,
			planner.DeleteLocal, planner.DeleteRemote:
			return true
		}
	}
	return false
}

func sweepStagingTempFiles(localRoot string) error {
	entries, err := os.ReadDir(localRoot)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !pathutil.IsStagingTempName(entry.Name()) {
			continue
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			continue
		}
		target := filepath.Join(localRoot, entry.Name())
		if entry.IsDir() {
			if err := os.RemoveAll(target); err != nil {
				return err
			}
		} else {
			if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}
