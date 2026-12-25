package engine

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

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
	maxPendingWatchEvents    = 4096
)

// StoreFactory constructs a RemoteStore bound to an account and mapping.
type StoreFactory func(ctx context.Context, account state.Account, mapping state.Mapping) (backend.RemoteStore, error)

type targetedRemoteLister interface {
	ListTargets(ctx context.Context, remoteRelRoot string, includePaths []string) ([]backend.RemoteEntry, error)
}

// Options configures a Coordinator instance.
type Options struct {
	Store                 *state.Store
	StoreFactory          StoreFactory
	ProgressBus           *ProgressBus
	Backoff               BackoffPolicy
	WorkerCount           int
	DebounceWindow        time.Duration
	ReconcileInterval     time.Duration
	Hostname              string
	CaseInsensitiveFS     *bool
	Now                   func() time.Time
	TolerateStartupErrors bool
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
	localRoot      string
	remoteRoot     string
	remoteMu       sync.Mutex
	remote         backend.RemoteStore
	watch          *watcher.Watcher
	lastMatcher    *ignore.Matcher
	unsyncWarnings map[string]string
	initialState   string
	initialErr     string

	triggerMu           sync.Mutex
	pendingForceTrigger bool
	pendingWatchEvents  map[string]watcher.Event
	triggerCh           chan struct{}
	cmdCh               chan mappingCmd

	actorCtx       context.Context
	actorCancel    context.CancelFunc
	wg             sync.WaitGroup
	watchCloseOnce sync.Once
	watchCloseErr  error

	passMu     sync.Mutex
	passCancel context.CancelFunc
	paused     atomic.Bool
}

// Coordinator orchestrates local watchers, remote change listeners, periodic reconcilers,
// conflict resolution, backoff/recovery, and state tracking across all mappings.
type Coordinator struct {
	store                 *state.Store
	storeFactory          StoreFactory
	bus                   *ProgressBus
	backoff               BackoffPolicy
	workerCount           int
	debounceWindow        time.Duration
	reconcileInterval     time.Duration
	hostname              string
	caseInsensitiveFS     bool
	now                   func() time.Time
	tolerateStartupErrors bool

	mu          sync.RWMutex
	started     bool
	stopped     bool
	stopCh      chan struct{}
	stopDone    chan struct{}
	stopErr     error
	runCtx      context.Context
	cancel      context.CancelFunc
	batchWriter *state.BatchWriter
	actors      map[string]*mappingActor
	draining    map[*mappingActor]struct{}
	mappingBusy map[string]chan struct{}
	states      map[string]string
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
		store:                 opts.Store,
		storeFactory:          opts.StoreFactory,
		bus:                   bus,
		backoff:               opts.Backoff,
		workerCount:           workerCount,
		debounceWindow:        debounce,
		reconcileInterval:     reconcileInterval,
		hostname:              hostname,
		caseInsensitiveFS:     caseInsensitive,
		now:                   nowFn,
		tolerateStartupErrors: opts.TolerateStartupErrors,
		actors:                make(map[string]*mappingActor),
		draining:              make(map[*mappingActor]struct{}),
		mappingBusy:           make(map[string]chan struct{}),
		states:                make(map[string]string),
		stopCh:                make(chan struct{}),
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
	pausedByID := make(map[string]bool, len(mappings))
	var pendingActivities []state.ActivityEvent
	cleanupPartial := func() {
		cancel()
		for _, a := range actors {
			_ = a.cancelAndCloseWatch()
		}
		clear(c.actors)
		clear(c.states)
		_ = batchWriter.Close()
	}

	for _, m := range mappings {
		acct, ok := acctByID[m.AccountID]
		if !ok {
			cleanupPartial()
			c.mu.Unlock()
			return fmt.Errorf("engine: mapping %q references missing account %q", m.ID, m.AccountID)
		}

		actor, evs, err := c.buildActor(ctx, runCtx, acct, m)
		if err != nil {
			cleanupPartial()
			c.mu.Unlock()
			return err
		}
		pendingActivities = append(pendingActivities, evs...)
		actors = append(actors, actor)
		pausedByID[m.ID] = m.Paused
		c.actors[m.ID] = actor
		c.states[m.ID] = c.initialActorState(actor, m.Paused)
	}

	// Reserve WaitGroup slots before releasing c.mu so Stop/RemoveMapping cannot race with wg.Add.
	for _, actor := range actors {
		actor.wg.Add(2)
	}
	c.started = true
	c.runCtx = runCtx
	c.cancel = cancel
	c.batchWriter = batchWriter
	c.mu.Unlock()

	for _, ev := range pendingActivities {
		c.bus.PublishActivity(ev)
	}

	for _, actor := range actors {
		c.startActor(actor, pausedByID[actor.mappingID])
	}
	return nil
}

func (c *Coordinator) buildActor(
	dbCtx context.Context,
	runCtx context.Context,
	acct state.Account,
	m state.Mapping,
) (*mappingActor, []state.ActivityEvent, error) {
	leftoverSwaps, err := sweepStagingTempFiles(m.LocalRoot)
	if err != nil {
		return nil, nil, fmt.Errorf("engine: sweep staging files in %q: %w", m.LocalRoot, err)
	}
	var pendingActivities []state.ActivityEvent
	for _, swapName := range leftoverSwaps {
		ev := state.ActivityEvent{
			MappingID: m.ID,
			RelPath:   swapName,
			Kind:      "warning",
			Message:   fmt.Sprintf("leftover swap staging entry %q preserved for manual recovery", swapName),
			CreatedAt: c.now().UTC(),
		}
		saved, appErr := c.store.AppendActivity(dbCtx, ev)
		if appErr != nil {
			return nil, nil, fmt.Errorf("engine: record swap staging warning for %q: %w", swapName, appErr)
		}
		pendingActivities = append(pendingActivities, saved)
	}

	actorCtx, actorCancel := context.WithCancel(runCtx)
	var initialState, initialErr string
	remote, err := c.storeFactory(actorCtx, acct, m)
	if err != nil {
		if !c.tolerateStartupErrors {
			actorCancel()
			return nil, nil, fmt.Errorf("engine: create remote store for mapping %q: %w", m.ID, err)
		}
		remote = nil
		initialState = classifyErrorState(err)
		initialErr = err.Error()
		now := c.now().UTC()
		prev, getErr := c.store.GetMappingSyncState(dbCtx, m.ID)
		failures := 1
		var lastSuccess time.Time
		if getErr == nil {
			failures = prev.ConsecutiveFailures + 1
			lastSuccess = prev.LastSuccessAt
		}
		_ = c.store.UpsertMappingSyncState(dbCtx, state.MappingSyncState{
			MappingID:           m.ID,
			LastMode:            "startup",
			LastSuccessAt:       lastSuccess,
			ConsecutiveFailures: failures,
			LastError:           initialErr,
			UpdatedAt:           now,
		})
		if !m.Paused {
			c.persistRestingMappingStatus(dbCtx, m, initialState)
		}
	}

	matcher, err := c.buildIgnoreMatcher(dbCtx, m.ID, m.LocalRoot)
	if err != nil {
		actorCancel()
		return nil, nil, fmt.Errorf("engine: build ignore matcher for mapping %q: %w", m.ID, err)
	}

	w, err := watcher.New(m.LocalRoot, matcher, c.debounceWindow)
	if err != nil {
		actorCancel()
		return nil, nil, fmt.Errorf("engine: create watcher for mapping %q: %w", m.ID, err)
	}
	if err := w.Start(actorCtx); err != nil {
		_ = w.Close()
		actorCancel()
		return nil, nil, fmt.Errorf("engine: start watcher for mapping %q: %w", m.ID, err)
	}

	actor := &mappingActor{
		coord:          c,
		mappingID:      m.ID,
		localRoot:      m.LocalRoot,
		remoteRoot:     normalizeRemoteRoot(m.RemoteRoot),
		remote:         remote,
		watch:          w,
		lastMatcher:    matcher,
		unsyncWarnings: make(map[string]string),
		initialState:   initialState,
		initialErr:     initialErr,
		triggerCh:      make(chan struct{}, 1),
		cmdCh:          make(chan mappingCmd, 16),
		actorCtx:       actorCtx,
		actorCancel:    actorCancel,
	}
	actor.paused.Store(m.Paused)
	return actor, pendingActivities, nil
}

func (c *Coordinator) initialActorState(actor *mappingActor, paused bool) string {
	if paused {
		return StatePaused
	}
	if actor.getRemote() == nil && actor.initialState != "" {
		return actor.initialState
	}
	return StateScanning
}

func (c *Coordinator) startActor(actor *mappingActor, paused bool) {
	hasRemote := actor.getRemote() != nil
	c.mu.Lock()
	if !c.stopped && c.actors[actor.mappingID] == actor {
		if paused {
			c.bus.PublishState(actor.mappingID, StatePaused, "")
		} else if !hasRemote && actor.initialState != "" {
			c.bus.PublishState(actor.mappingID, actor.initialState, actor.initialErr)
		} else {
			c.bus.PublishState(actor.mappingID, StateScanning, "")
			actor.enqueueTrigger()
		}
	}
	c.mu.Unlock()
	go actor.runLoop(actor.actorCtx)
	go actor.pumpEvents(actor.actorCtx)
}

func (c *Coordinator) lockMapping(ctx context.Context, mappingID string) (func(), error) {
	for {
		c.mu.Lock()
		if !c.started || c.stopped {
			c.mu.Unlock()
			return nil, errors.New("engine: coordinator not running")
		}
		if busy := c.mappingBusy[mappingID]; busy != nil {
			c.mu.Unlock()
			select {
			case <-busy:
				continue
			case <-c.stopCh:
				return nil, errors.New("engine: coordinator stopped")
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		doneCh := make(chan struct{})
		c.mappingBusy[mappingID] = doneCh
		c.mu.Unlock()
		return func() {
			c.mu.Lock()
			delete(c.mappingBusy, mappingID)
			close(doneCh)
			c.mu.Unlock()
		}, nil
	}
}

// AddMapping builds and starts a live actor for mappingID on a running Coordinator.
func (c *Coordinator) AddMapping(ctx context.Context, mappingID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	unlock, err := c.lockMapping(ctx, mappingID)
	if err != nil {
		return err
	}
	defer unlock()
	return c.addMappingLocked(ctx, mappingID)
}

func (c *Coordinator) addMappingLocked(ctx context.Context, mappingID string) error {
	return c.startMappingLocked(ctx, mappingID, false, false)
}

func (c *Coordinator) startMappingLocked(ctx context.Context, mappingID string, resetState, allowMissing bool) error {
	c.mu.RLock()
	if !c.started || c.stopped {
		c.mu.RUnlock()
		return errors.New("engine: coordinator not running")
	}
	if _, exists := c.actors[mappingID]; exists {
		c.mu.RUnlock()
		return fmt.Errorf("engine: mapping %q already active", mappingID)
	}
	runCtx := c.runCtx
	c.mu.RUnlock()

	m, err := c.store.GetMapping(ctx, mappingID)
	if err != nil {
		if allowMissing && errors.Is(err, state.ErrNotFound) {
			return nil
		}
		return err
	}
	acct, err := c.store.GetAccount(ctx, m.AccountID)
	if err != nil {
		return err
	}

	actor, pendingActivities, err := c.buildActor(ctx, runCtx, acct, m)
	if err != nil {
		return err
	}
	if resetState {
		if err := c.store.ResetMappingState(ctx, m.ID); err != nil {
			_ = actor.cancelAndCloseWatch()
			return err
		}
	}

	c.mu.Lock()
	if !c.started || c.stopped {
		c.mu.Unlock()
		_ = actor.cancelAndCloseWatch()
		return errors.New("engine: coordinator not running")
	}
	if _, exists := c.actors[m.ID]; exists {
		c.mu.Unlock()
		_ = actor.cancelAndCloseWatch()
		return fmt.Errorf("engine: mapping %q already active", m.ID)
	}
	// Reserve WaitGroup slots before releasing c.mu so Stop/RemoveMapping cannot race with wg.Add.
	actor.wg.Add(2)
	c.actors[m.ID] = actor
	c.states[m.ID] = c.initialActorState(actor, m.Paused)
	c.mu.Unlock()

	for _, ev := range pendingActivities {
		c.bus.PublishActivity(ev)
	}
	c.startActor(actor, m.Paused)
	return nil
}

// RemoveMapping stops the actor and watcher for mappingID, clears active transfers on ProgressBus,
// and flushes BatchWriter so subsequent database deletes do not race with queued writes.
// It is idempotent when mappingID is not active.
func (c *Coordinator) RemoveMapping(ctx context.Context, mappingID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	unlock, err := c.lockMapping(ctx, mappingID)
	if err != nil {
		return err
	}
	defer unlock()
	return c.removeMappingLocked(ctx, mappingID)
}

func (c *Coordinator) removeMappingLocked(ctx context.Context, mappingID string) error {
	c.mu.Lock()
	if !c.started || c.stopped {
		c.mu.Unlock()
		return errors.New("engine: coordinator not running")
	}
	actor, ok := c.actors[mappingID]
	if !ok {
		c.mu.Unlock()
		return nil
	}
	delete(c.actors, mappingID)
	delete(c.states, mappingID)
	c.draining[actor] = struct{}{}
	bw := c.batchWriter
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		delete(c.draining, actor)
		c.mu.Unlock()
	}()

	watchErr := actor.stop()
	c.bus.ClearMappingTransfers(mappingID)
	var flushErr error
	if bw != nil {
		flushErr = bw.Flush(ctx)
	}
	return errors.Join(watchErr, flushErr)
}

// ReloadMapping restarts the actor for mappingID from current Store state.
// If mappingID no longer exists in Store, it is left removed.
func (c *Coordinator) ReloadMapping(ctx context.Context, mappingID string) error {
	return c.ReloadMappingWithReset(ctx, mappingID, false)
}

// ReloadMappingWithReset restarts the actor for mappingID from current Store state,
// optionally resetting persisted snapshot entries, conflicts, and sync metadata
// after the replacement actor has been constructed cleanly.
// If mappingID no longer exists in Store, it is left removed.
func (c *Coordinator) ReloadMappingWithReset(ctx context.Context, mappingID string, resetState bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	unlock, err := c.lockMapping(ctx, mappingID)
	if err != nil {
		return err
	}
	defer unlock()
	if err := c.removeMappingLocked(ctx, mappingID); err != nil {
		return err
	}
	return c.startMappingLocked(ctx, mappingID, resetState, true)
}

// ReloadAllMappings reconciles live actors against all mappings currently persisted in Store.
func (c *Coordinator) ReloadAllMappings(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.RLock()
	running := c.started && !c.stopped
	c.mu.RUnlock()
	if !running {
		return errors.New("engine: coordinator not running")
	}

	mappings, err := c.store.ListMappings(ctx)
	if err != nil {
		return err
	}
	desired := make(map[string]struct{}, len(mappings))
	for _, m := range mappings {
		desired[m.ID] = struct{}{}
	}

	var errs []error
	for _, id := range c.mappingIDs() {
		if _, keep := desired[id]; !keep {
			if err := c.RemoveMapping(ctx, id); err != nil {
				errs = append(errs, err)
			}
		}
	}
	for _, m := range mappings {
		if err := c.ReloadMapping(ctx, m.ID); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// NotifyMappingChanged enqueues a non-blocking reconciliation trigger for mappingID if active and unpaused.
func (c *Coordinator) NotifyMappingChanged(mappingID string) {
	c.mu.RLock()
	actor := c.actors[mappingID]
	running := c.started && !c.stopped
	c.mu.RUnlock()
	if running && actor != nil && !actor.paused.Load() {
		actor.enqueueTrigger()
	}
}

// States returns a shallow copy of current runtime states across all active mappings.
func (c *Coordinator) States() map[string]string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	out := make(map[string]string, len(c.states))
	for id, st := range c.states {
		out[id] = st
	}
	return out
}

// ProgressBus returns the Coordinator's in-memory ProgressBus.
func (c *Coordinator) ProgressBus() *ProgressBus {
	return c.bus
}

// Stop cancels all background workers, closes filesystem watchers, and flushes/closes BatchWriter.
func (c *Coordinator) Stop(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	c.mu.Lock()
	if c.stopped {
		stopDone := c.stopDone
		c.mu.Unlock()
		if stopDone != nil {
			select {
			case <-stopDone:
			default:
				select {
				case <-stopDone:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		c.mu.RLock()
		err := c.stopErr
		c.mu.RUnlock()
		return err
	}
	c.stopped = true
	close(c.stopCh)
	stopDone := make(chan struct{})
	c.stopDone = stopDone
	cancel := c.cancel
	bw := c.batchWriter
	actors := make([]*mappingActor, 0, len(c.actors)+len(c.draining))
	for _, a := range c.actors {
		actors = append(actors, a)
	}
	for a := range c.draining {
		actors = append(actors, a)
	}
	clear(c.actors)
	c.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	var watchErrs []error
	for _, a := range actors {
		if err := a.cancelAndCloseWatch(); err != nil {
			watchErrs = append(watchErrs, err)
		}
	}
	watchErr := errors.Join(watchErrs...)

	go func() {
		defer close(stopDone)
		for _, a := range actors {
			a.wg.Wait()
		}
		var batchErr error
		if bw != nil {
			batchErr = bw.Close()
		}
		c.mu.Lock()
		c.stopErr = errors.Join(watchErr, batchErr)
		c.mu.Unlock()
	}()

	select {
	case <-stopDone:
		c.mu.RLock()
		err := c.stopErr
		c.mu.RUnlock()
		return err
	default:
	}

	select {
	case <-stopDone:
		c.mu.RLock()
		err := c.stopErr
		c.mu.RUnlock()
		return err
	case <-ctx.Done():
		return errors.Join(watchErr, ctx.Err())
	}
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
	if mapping.Mode == state.ModeDownload && resolution == "keep_local" {
		return fmt.Errorf("engine: keep_local resolution is forbidden on download mapping %q", mapping.ID)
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
	case <-actor.actorCtx.Done():
		return fmt.Errorf("engine: mapping %q stopped", mappingID)
	case <-c.stopCh:
		return errors.New("engine: coordinator stopped")
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-cmd.done:
		return err
	case <-actor.actorCtx.Done():
		return fmt.Errorf("engine: mapping %q stopped", mappingID)
	case <-c.stopCh:
		return errors.New("engine: coordinator stopped")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (a *mappingActor) setState(st, errMsg string) {
	c := a.coord
	c.mu.Lock()
	if c.stopped || c.actors[a.mappingID] != a {
		c.mu.Unlock()
		return
	}
	prev := c.states[a.mappingID]
	c.states[a.mappingID] = st
	if prev != st || errMsg != "" {
		c.bus.PublishState(a.mappingID, st, errMsg)
	}
	c.mu.Unlock()
}

func (c *Coordinator) persistRestingMappingStatus(ctx context.Context, mapping state.Mapping, st string) {
	if ctx.Err() != nil {
		return
	}
	if mapping.Status == st {
		return
	}
	_ = c.store.UpdateMappingStatus(ctx, mapping.ID, st)
}

func (c *Coordinator) buildIgnoreMatcher(ctx context.Context, mappingID, localRoot string) (*ignore.Matcher, error) {
	globalRules, err := c.store.ListIgnoreRules(ctx, state.ScopeGlobal)
	if err != nil {
		return nil, err
	}
	mappingRules, err := c.store.ListIgnoreRules(ctx, mappingID)
	if err != nil {
		return nil, err
	}
	respectGitignore, respectSyncignore, err := c.store.ResolveIgnoreOptions(ctx, mappingID)
	if err != nil {
		return nil, err
	}
	globalLines := make([]string, 0, len(globalRules))
	for _, r := range globalRules {
		globalLines = append(globalLines, r.Pattern)
	}
	mappingLines := make([]string, 0, len(mappingRules))
	for _, r := range mappingRules {
		mappingLines = append(mappingLines, r.Pattern)
	}
	return ignore.LoadMatcher(ctx, localRoot, ignore.Options{
		GlobalRules:       globalLines,
		MappingRules:      mappingLines,
		RespectGitignore:  respectGitignore,
		RespectSyncignore: respectSyncignore,
		CaseInsensitive:   c.caseInsensitiveFS,
	})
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
	a.triggerMu.Lock()
	a.pendingForceTrigger = true
	select {
	case a.triggerCh <- struct{}{}:
	default:
	}
	a.triggerMu.Unlock()
}

func (a *mappingActor) enqueueWatchTrigger(ev watcher.Event) {
	a.triggerMu.Lock()
	if !a.pendingForceTrigger {
		if ev.RelPath == "" || ignore.IsControlFileName(path.Base(ev.RelPath), a.coord.caseInsensitiveFS) {
			a.pendingForceTrigger = true
			a.pendingWatchEvents = nil
		} else {
			if a.pendingWatchEvents == nil {
				a.pendingWatchEvents = make(map[string]watcher.Event)
			}
			if _, exists := a.pendingWatchEvents[ev.RelPath]; !exists && len(a.pendingWatchEvents) >= maxPendingWatchEvents {
				a.pendingForceTrigger = true
				a.pendingWatchEvents = nil
			} else {
				a.pendingWatchEvents[ev.RelPath] = ev
			}
		}
	}
	select {
	case a.triggerCh <- struct{}{}:
	default:
	}
	a.triggerMu.Unlock()
}

func (a *mappingActor) drainTrigger() {
	a.triggerMu.Lock()
	a.pendingForceTrigger = false
	a.pendingWatchEvents = nil
	select {
	case <-a.triggerCh:
	default:
	}
	a.triggerMu.Unlock()
}

func (a *mappingActor) shouldRunTriggeredPass(ctx context.Context) bool {
	a.triggerMu.Lock()
	force := a.pendingForceTrigger
	events := a.pendingWatchEvents
	a.pendingForceTrigger = false
	a.pendingWatchEvents = nil
	a.triggerMu.Unlock()

	if force {
		return true
	}
	if len(events) == 0 {
		return false
	}
	for _, ev := range events {
		if !a.isAlreadySyncedWatchEvent(ctx, ev) {
			return true
		}
	}
	return false
}

func (a *mappingActor) isAlreadySyncedWatchEvent(ctx context.Context, ev watcher.Event) bool {
	if ev.RelPath == "" || a.localRoot == "" {
		return false
	}
	absPath := filepath.Join(a.localRoot, filepath.FromSlash(ev.RelPath))
	switch ev.Kind {
	case watcher.EventCreate, watcher.EventModify:
		entry, err := a.coord.store.GetEntry(ctx, a.mappingID, ev.RelPath)
		if err != nil || entry.SyncState != "synced" {
			return false
		}
		info, err := os.Lstat(absPath)
		if err != nil || isSpecialOrSymlink(info.Mode()) {
			return false
		}
		if info.IsDir() {
			if entry.Kind != state.EntryKindDir {
				return false
			}
			fid, err := watcher.FileID(absPath)
			return err == nil && fid != "" && fid == entry.LocalFileID
		}
		if entry.Kind != state.EntryKindFile ||
			info.Size() != entry.Size ||
			toUnixNano(info.ModTime()) != entry.LocalMtimeNS ||
			entry.ContentHash == "" ||
			info.Size() > 4<<20 {
			return false
		}
		fid, err := watcher.FileID(absPath)
		if err != nil || fid == "" || fid != entry.LocalFileID {
			return false
		}
		sum, err := watcher.ComputeSHA256(absPath)
		return err == nil && sum == entry.ContentHash

	case watcher.EventDelete:
		if ev.IsDir {
			return false
		}
		if _, err := a.coord.store.GetEntry(ctx, a.mappingID, ev.RelPath); !errors.Is(err, state.ErrNotFound) {
			return false
		}
		_, err := os.Lstat(absPath)
		return errors.Is(err, os.ErrNotExist)

	default:
		return false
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

func (a *mappingActor) getRemote() backend.RemoteStore {
	a.remoteMu.Lock()
	defer a.remoteMu.Unlock()
	return a.remote
}

func (a *mappingActor) ensureRemote(ctx context.Context) (backend.RemoteStore, error) {
	a.remoteMu.Lock()
	if a.remote != nil {
		r := a.remote
		a.remoteMu.Unlock()
		return r, nil
	}
	a.remoteMu.Unlock()

	m, err := a.coord.store.GetMapping(ctx, a.mappingID)
	if err != nil {
		return nil, err
	}
	acct, err := a.coord.store.GetAccount(ctx, m.AccountID)
	if err != nil {
		return nil, err
	}
	r, err := a.coord.storeFactory(a.actorCtx, acct, m)
	if err != nil {
		return nil, err
	}

	a.remoteMu.Lock()
	if a.remote == nil {
		a.remote = r
	} else {
		r = a.remote
	}
	a.remoteMu.Unlock()
	return r, nil
}

func (a *mappingActor) cancelAndCloseWatch() error {
	if a.actorCancel != nil {
		a.actorCancel()
	}
	a.cancelActivePass()
	a.watchCloseOnce.Do(func() {
		if a.watch != nil {
			a.watchCloseErr = a.watch.Close()
		}
	})
	return a.watchCloseErr
}

func (a *mappingActor) stop() error {
	err := a.cancelAndCloseWatch()
	a.wg.Wait()
	return err
}

func (a *mappingActor) pumpEvents(runCtx context.Context) {
	defer a.wg.Done()

	var remoteChanges <-chan backend.ChangeEvent
	if r := a.getRemote(); r != nil && r.Capabilities().SupportsChangeNotify {
		if ch, err := r.WatchChanges(runCtx); err == nil && ch != nil {
			remoteChanges = ch
		}
	}

	reconcileTicker := time.NewTicker(a.coord.reconcileInterval)
	defer reconcileTicker.Stop()

	var pollTicker *time.Ticker
	var pollCh <-chan time.Time
	startPoll := func() {
		if pollTicker != nil {
			return
		}
		m, err := a.coord.store.GetMapping(runCtx, a.mappingID)
		pollSec := defaultFallbackPollSec
		if err == nil && m.PollIntervalSec > 0 {
			pollSec = m.PollIntervalSec
		}
		pollTicker = time.NewTicker(time.Duration(pollSec) * time.Second)
		pollCh = pollTicker.C
	}
	stopPoll := func() {
		if pollTicker != nil {
			pollTicker.Stop()
			pollTicker = nil
			pollCh = nil
		}
	}
	defer stopPoll()

	if remoteChanges == nil {
		startPoll()
	}

	watchEvents := a.watch.Events()
	watchWarnings := a.watch.Warnings()

	for {
		select {
		case <-runCtx.Done():
			return
		case ev, ok := <-watchEvents:
			if !ok {
				watchEvents = nil
				continue
			}
			a.enqueueWatchTrigger(ev)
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
			if saved, appErr := a.coord.store.AppendActivity(runCtx, ev); appErr == nil {
				ev = saved
			}
			a.coord.bus.PublishActivity(ev)
			if strings.Contains(warn.Reason, "overflow") {
				a.enqueueTrigger()
			}
		case ev, ok := <-remoteChanges:
			if !ok {
				remoteChanges = nil
				if runCtx.Err() == nil {
					startPoll()
					a.enqueueTrigger()
				}
				continue
			}
			caseSensitive := true
			if r := a.getRemote(); r != nil {
				caseSensitive = r.Capabilities().CaseSensitive
			}
			if remoteChangeAffectsRoot(a.remoteRoot, ev, caseSensitive) {
				a.enqueueTrigger()
			}
		case <-pollCh:
			a.enqueueTrigger()
			if r := a.getRemote(); r != nil && r.Capabilities().SupportsChangeNotify && remoteChanges == nil {
				if ch, err := r.WatchChanges(runCtx); err == nil && ch != nil {
					remoteChanges = ch
					stopPoll()
				}
			}
		case <-reconcileTicker.C:
			_ = a.coord.store.PruneActivities(runCtx, activityRetentionRows, activityRetentionAge)
			a.enqueueTrigger()
		}
	}
}

func (a *mappingActor) runLoop(runCtx context.Context) {
	defer a.wg.Done()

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
			if !a.shouldRunTriggeredPass(runCtx) {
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
		a.drainTrigger()
		err := a.coord.store.SetMappingPaused(runCtx, a.mappingID, true, StatePaused)
		a.setState(StatePaused, "")
		cmd.done <- err

	case cmdResume:
		a.paused.Store(false)
		err := a.coord.store.SetMappingPaused(runCtx, a.mappingID, false, StateIdle)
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
	lastNeedsRescan := false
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
		lastNeedsRescan = true
	}
	if lastNeedsRescan && !a.paused.Load() && runCtx.Err() == nil {
		a.enqueueTrigger()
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
		a.setState(StatePaused, "")
		return false, nil
	}

	a.setState(StateScanning, "")
	a.drainTrigger()

	remote, err := a.ensureRemote(passCtx)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}

	policy, err := a.coord.resolveConflictPolicy(passCtx, m)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}
	matcher, err := a.coord.buildIgnoreMatcher(passCtx, m.ID, m.LocalRoot)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}
	if a.watch != nil && !a.lastMatcher.Equal(matcher) {
		if err := a.watch.UpdateMatcher(passCtx, matcher); err != nil {
			return a.failPass(runCtx, m, triggerMode, err)
		}
		a.lastMatcher = matcher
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
	if hasStaleControlFiles(matcher, localEntries, a.coord.caseInsensitiveFS) {
		return true, nil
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
		if saved, appErr := a.coord.store.AppendActivity(passCtx, ev); appErr == nil {
			ev = saved
		}
		a.coord.bus.PublishActivity(ev)
	}

	ignoredLocalPaths, err := collectIgnoredLocalPaths(passCtx, m.LocalRoot, selectiveRules, matcher, a.coord.caseInsensitiveFS)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}

	remoteRoot := normalizeRemoteRoot(m.RemoteRoot)
	var rawRemote []backend.RemoteEntry
	if m.SelectiveDefault == state.SelectiveDefaultExclude {
		includePaths := selectiveIncludeTargets(selectiveRules, a.coord.caseInsensitiveFS)
		if len(includePaths) > 0 {
			if err := withRetry(passCtx, a.coord.backoff, func() error {
				var listErr error
				if tl, ok := remote.(targetedRemoteLister); ok {
					rawRemote, listErr = tl.ListTargets(passCtx, remoteRoot, includePaths)
				} else {
					rawRemote, listErr = listTargetsFallback(passCtx, remote, remoteRoot, includePaths, a.coord.caseInsensitiveFS)
				}
				if remoteRoot != "" && errors.Is(listErr, backend.ErrNotFound) {
					rawRemote = nil
					return nil
				}
				return listErr
			}); err != nil {
				return a.failPass(runCtx, m, triggerMode, err)
			}
		}
	} else {
		if err := withRetry(passCtx, a.coord.backoff, func() error {
			var listErr error
			rawRemote, listErr = remote.List(passCtx, remoteRoot)
			if remoteRoot != "" && errors.Is(listErr, backend.ErrNotFound) {
				rawRemote = nil
				return nil
			}
			return listErr
		}); err != nil {
			return a.failPass(runCtx, m, triggerMode, err)
		}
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
		a.setState(StateSyncing, "")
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

	sess := newExecutionSession(a.coord.execDeps(matcher), m, remote, baseEntries, a.unsyncWarnings)
	sess.setRemoteDirModTimes(remoteEntries)
	needsRescan, err := sess.execute(passCtx, planRes.Actions)
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, err)
	}
	if runCtx.Err() != nil {
		return false, runCtx.Err()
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
	if err != nil {
		return a.failPass(runCtx, m, triggerMode, fmt.Errorf("list pending conflicts: %w", err))
	}
	if len(remainingConflicts) > 0 {
		a.coord.persistRestingMappingStatus(runCtx, m, StateConflict)
		a.setState(StateConflict, "")
	} else {
		a.coord.persistRestingMappingStatus(runCtx, m, StateIdle)
		a.setState(StateIdle, "")
	}
	return needsRescan, nil
}

func (a *mappingActor) failPass(runCtx context.Context, m state.Mapping, triggerMode string, err error) (bool, error) {
	if runCtx.Err() != nil {
		return false, runCtx.Err()
	}
	if a.paused.Load() {
		a.coord.persistRestingMappingStatus(runCtx, m, StatePaused)
		a.setState(StatePaused, "")
		return false, nil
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
	st := classifyErrorState(err)
	a.coord.persistRestingMappingStatus(runCtx, m, st)
	a.setState(st, err.Error())

	ev := state.ActivityEvent{
		MappingID: m.ID,
		Kind:      "error",
		Message:   err.Error(),
		CreatedAt: now,
	}
	if saved, appErr := a.coord.store.AppendActivity(runCtx, ev); appErr == nil {
		ev = saved
	}
	a.coord.bus.PublishActivity(ev)

	if m.Mode == state.ModeTwoWay && errors.Is(err, backend.ErrPermissionDenied) {
		hintEv := state.ActivityEvent{
			MappingID: m.ID,
			Kind:      "warning",
			Message:   "remote appears read-only (permission denied); consider switching this mapping mode to download",
			CreatedAt: now,
		}
		if saved, appErr := a.coord.store.AppendActivity(runCtx, hintEv); appErr == nil {
			hintEv = saved
		}
		a.coord.bus.PublishActivity(hintEv)
	}
	return false, err
}

func (a *mappingActor) resolveConflict(ctx context.Context, conflictID, resolution string) (retErr error) {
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
	if m.Mode == state.ModeDownload && resolution == "keep_local" {
		return fmt.Errorf("engine: keep_local resolution is forbidden on download mapping %q", m.ID)
	}

	if err := a.coord.batchWriter.Flush(ctx); err != nil {
		return err
	}
	matcher, err := a.coord.buildIgnoreMatcher(ctx, m.ID, m.LocalRoot)
	if err != nil {
		return err
	}
	baseEntries, err := a.coord.store.ListEntries(ctx, m.ID)
	if err != nil {
		return err
	}
	remote, err := a.ensureRemote(ctx)
	if err != nil {
		return err
	}
	sess := newExecutionSession(a.coord.execDeps(matcher), m, remote, baseEntries, a.unsyncWarnings)
	defer func() {
		if flushErr := a.coord.batchWriter.Flush(context.Background()); flushErr != nil {
			retErr = errors.Join(retErr, flushErr)
		}
		a.coord.bus.ClearMappingTransfers(m.ID)
	}()

	if err := a.executeConflictResolution(ctx, sess, remote, m, c, resolution); err != nil {
		return err
	}
	sess.restoreTouchedLocalDirModTimes(ctx)
	sess.restoreCreatedRemoteDirModTimes(ctx)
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

	if ctx.Err() != nil {
		return ctx.Err()
	}
	if a.paused.Load() {
		a.setState(StatePaused, "")
		return nil
	}
	remaining, err := a.coord.store.ListConflicts(ctx, m.ID, state.ConflictPending)
	if err != nil {
		return fmt.Errorf("list pending conflicts: %w", err)
	}
	if len(remaining) > 0 {
		a.coord.persistRestingMappingStatus(ctx, m, StateConflict)
		a.setState(StateConflict, "")
	} else {
		a.coord.persistRestingMappingStatus(ctx, m, StateIdle)
		a.setState(StateIdle, "")
	}
	return nil
}

func (a *mappingActor) executeConflictResolution(
	ctx context.Context,
	sess *executionSession,
	remote backend.RemoteStore,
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
		st, stErr := remote.Stat(ctx, remRel)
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

	var existsErr error
	var remoteNormOnce bool
	var remoteNormSet map[string]bool
	remoteParent := path.Dir(c.RelPath)
	if remoteParent == "." {
		remoteParent = ""
	}
	remoteListRoot := joinRemoteRel(remoteRoot, remoteParent)

	existsOnEither := func(candidate string) bool {
		if existsErr != nil {
			return false
		}
		var locErr error
		if a.coord.caseInsensitiveFS {
			_, locErr = resolveExistingCaseInsensitivePath(m.LocalRoot, candidate)
		} else {
			_, locErr = resolveExistingLocalPath(m.LocalRoot, candidate)
		}
		if locErr == nil {
			return true
		}
		if !errors.Is(locErr, os.ErrNotExist) {
			existsErr = locErr
			return false
		}

		remCand := joinRemoteRel(remoteRoot, candidate)
		var notFound bool
		err := withRetry(ctx, a.coord.backoff, func() error {
			_, sErr := remote.Stat(ctx, remCand)
			if errors.Is(sErr, backend.ErrNotFound) {
				notFound = true
				return nil
			}
			return sErr
		})
		if err != nil {
			existsErr = err
			return false
		}
		if !notFound {
			return true
		}

		if a.coord.caseInsensitiveFS && remote.Capabilities().CaseSensitive {
			if !remoteNormOnce {
				remoteNormOnce = true
				listed, listErr := listRemoteLevelOrSubtree(ctx, a.coord.backoff, remote, remoteListRoot)
				if listErr != nil {
					existsErr = listErr
					return false
				}
				remoteNormSet = make(map[string]bool, len(listed))
				for _, item := range listed {
					rel, ok := trimRemoteRel(remoteRoot, item.RelPath)
					if ok && rel != "" {
						remoteNormSet[pathutil.NormKey(rel)] = true
					}
				}
			}
			if remoteNormSet[pathutil.NormKey(candidate)] {
				return true
			}
		}
		return false
	}

	switch resolution {
	case "keep_local":
		if m.Mode == state.ModeDownload {
			return fmt.Errorf("engine: keep_local resolution is forbidden on download mapping %q", m.ID)
		}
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
				if err := sess.executeDeleteRemote(ctx, planner.Action{RelPath: c.RelPath, IsDir: remEntry.IsDir}); err != nil {
					return err
				}
				if remEntry.IsDir {
					return sess.deleteBaseSubtree(ctx, c.RelPath)
				}
				return nil
			}
			return sess.deleteBaseSubtree(ctx, c.RelPath)
		}
		if hasRemote && remEntry.IsDir != localInfo.IsDir() {
			if err := sess.executeDeleteRemote(ctx, planner.Action{RelPath: c.RelPath, IsDir: remEntry.IsDir}); err != nil {
				return err
			}
			if remEntry.IsDir {
				if err := sess.deleteBaseSubtree(ctx, c.RelPath); err != nil {
					return err
				}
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
			if m.Mode == state.ModeDownload {
				return a.resolveDownloadKeepRemoteCaseCollision(ctx, sess, remote, remoteRoot, remoteListRoot, c, hasRemote, remEntry)
			}
			return a.resolveKeepRemoteCaseCollision(ctx, sess, remote, remoteRoot, c, hasRemote, remEntry)
		}
		if !hasRemote {
			if hasLocal {
				if localInfo.IsDir() {
					if err := os.RemoveAll(localDiskPath); err != nil {
						return err
					}
					return sess.deleteBaseSubtree(ctx, c.RelPath)
				}
				return sess.executeDeleteLocal(ctx, planner.Action{RelPath: c.RelPath, IsDir: false})
			}
			return sess.deleteBaseSubtree(ctx, c.RelPath)
		}
		if hasLocal && localInfo.IsDir() != remEntry.IsDir {
			return a.replaceLocalTypeForKeepRemote(ctx, sess, localDiskPath, localInfo.IsDir(), c.RelPath, remEntry)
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
				if existsErr != nil {
					return existsErr
				}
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

		// Two-way / Download keep_both:
		if c.Kind == planner.ConflictPathCaseCollision {
			if m.Mode == state.ModeDownload {
				if !hasRemote {
					return sess.deleteBase(ctx, c.RelPath)
				}
				copyRel := pathutil.LocalConflictName(c.RelPath, a.coord.hostname, a.coord.now().UTC(), existsOnEither)
				if existsErr != nil {
					return existsErr
				}
				if remEntry.IsDir {
					copyAbs := localAbsPath(m.LocalRoot, copyRel)
					if err := os.MkdirAll(copyAbs, 0o755); err != nil {
						return fmt.Errorf("mkdir case-collision target %q: %w", copyRel, err)
					}
					_ = applyLocalModTime(copyAbs, remEntry.ModTime)
					sess.markTouchedLocalDir(copyRel)
					return sess.upsertCollisionBase(ctx, c.RelPath, "case_collision_resolved", remEntry)
				}
				tmpPath, dlMeta, dlHash, bytesWritten, dlErr := sess.downloadToVerifiedTemp(ctx, c.RelPath, copyRel, &remEntry)
				if dlErr != nil {
					return dlErr
				}
				cleanupTmp := true
				defer func() {
					if cleanupTmp {
						_ = os.Remove(tmpPath)
					}
				}()
				dstPath := localAbsPath(m.LocalRoot, copyRel)
				if err := sess.commitDownloadedTemp(tmpPath, dstPath, copyRel); err != nil {
					return err
				}
				cleanupTmp = false
				dlMeta = fillCollisionRemoteMeta(dlMeta, &remEntry, dlHash, bytesWritten)
				return sess.upsertCollisionBase(ctx, c.RelPath, "case_collision_resolved", dlMeta)
			}
			if !hasRemote {
				return nil
			}
			copyRel := pathutil.LocalConflictName(c.RelPath, a.coord.hostname, a.coord.now().UTC(), existsOnEither)
			if existsErr != nil {
				return existsErr
			}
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
			if existsErr != nil {
				return existsErr
			}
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
			if existsErr != nil {
				return existsErr
			}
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

func (a *mappingActor) resolveDownloadKeepRemoteCaseCollision(
	ctx context.Context,
	sess *executionSession,
	remote backend.RemoteStore,
	remoteRoot string,
	remoteListRoot string,
	c state.Conflict,
	hasRemote bool,
	remEntry backend.RemoteEntry,
) error {
	primary, foundPrimary, err := a.findCaseCollisionPrimary(ctx, sess, remote, remoteRoot, remoteListRoot, c)
	if err != nil {
		return err
	}
	if foundPrimary {
		if _, locErr := resolveExistingCaseInsensitivePath(sess.mapping.LocalRoot, primary.RelPath); errors.Is(locErr, os.ErrNotExist) {
			if primary.IsDir {
				if err := sess.executeMkdirLocal(ctx, planner.Action{RelPath: primary.RelPath, IsDir: true, Remote: &primary}); err != nil {
					return err
				}
				sess.markNeedsRescan()
			} else {
				if err := sess.executeDownload(ctx, primary.RelPath, primary.RelPath, &primary); err != nil {
					return err
				}
			}
		} else if locErr != nil {
			return locErr
		}
	}

	if !hasRemote {
		return sess.deleteBase(ctx, c.RelPath)
	}
	return sess.upsertCollisionBase(ctx, c.RelPath, "case_collision_ignored", remEntry)
}

func (a *mappingActor) findCaseCollisionPrimary(
	ctx context.Context,
	sess *executionSession,
	remote backend.RemoteStore,
	remoteRoot string,
	remoteListRoot string,
	c state.Conflict,
) (backend.RemoteEntry, bool, error) {
	listed, err := listRemoteLevelOrSubtree(ctx, a.coord.backoff, remote, remoteListRoot)
	if err != nil {
		return backend.RemoteEntry{}, false, err
	}
	var candidates []backend.RemoteEntry
	for _, item := range listed {
		rel, ok := trimRemoteRel(remoteRoot, item.RelPath)
		if !ok || rel == "" || rel == c.RelPath {
			continue
		}
		if pathutil.NormKey(rel) != c.NormKey {
			continue
		}
		item.RelPath = rel
		item.NormKey = pathutil.NormKey(rel)
		candidates = append(candidates, item)
	}
	if len(candidates) == 0 {
		return backend.RemoteEntry{}, false, nil
	}
	slices.SortFunc(candidates, func(x, y backend.RemoteEntry) int {
		px := collisionCandidatePriority(sess, x.RelPath)
		py := collisionCandidatePriority(sess, y.RelPath)
		if px != py {
			return px - py
		}
		return strings.Compare(x.RelPath, y.RelPath)
	})
	return candidates[0], true, nil
}

func collisionCandidatePriority(sess *executionSession, relPath string) int {
	if b, ok := sess.getBase(relPath); ok {
		if !strings.HasPrefix(b.SyncState, "case_collision_") {
			return 0
		}
		return 3
	}
	return 2
}

func listRemoteLevelOrSubtree(
	ctx context.Context,
	backoff BackoffPolicy,
	remote backend.RemoteStore,
	remoteListRoot string,
) ([]backend.RemoteEntry, error) {
	var listed []backend.RemoteEntry
	err := withRetry(ctx, backoff, func() error {
		var lErr error
		if dl, ok := remote.(backend.DirLister); ok {
			listed, lErr = dl.ListDir(ctx, remoteListRoot)
		} else {
			listed, lErr = remote.List(ctx, remoteListRoot)
		}
		if remoteListRoot != "" && errors.Is(lErr, backend.ErrNotFound) {
			listed = nil
			return nil
		}
		return lErr
	})
	return listed, err
}

func (a *mappingActor) resolveKeepRemoteCaseCollision(
	ctx context.Context,
	sess *executionSession,
	remote backend.RemoteStore,
	remoteRoot string,
	c state.Conflict,
	hasRemote bool,
	remEntry backend.RemoteEntry,
) error {
	if !hasRemote {
		if err := a.clearCollidingRemoteCasings(ctx, sess, remote, remoteRoot, c); err != nil {
			return err
		}
		p, err := resolveExistingCaseInsensitivePath(sess.mapping.LocalRoot, c.RelPath)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return sess.deleteBase(ctx, c.RelPath)
			}
			return err
		}
		st, stErr := os.Lstat(p)
		if stErr != nil {
			if errors.Is(stErr, os.ErrNotExist) {
				return sess.deleteBase(ctx, c.RelPath)
			}
			return stErr
		}
		if st.IsDir() {
			if err := os.RemoveAll(p); err != nil {
				return err
			}
			return sess.deleteBaseSubtree(ctx, c.RelPath)
		} else if err := os.Remove(p); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return sess.deleteBase(ctx, c.RelPath)
	}

	var (
		tmpPath      string
		dlMeta       backend.RemoteEntry
		dlHash       string
		bytesWritten int64
	)
	if !remEntry.IsDir {
		var dlErr error
		tmpPath, dlMeta, dlHash, bytesWritten, dlErr = sess.downloadToVerifiedTemp(ctx, c.RelPath, c.RelPath, &remEntry)
		if dlErr != nil {
			return dlErr
		}
		defer func() {
			if tmpPath != "" {
				_ = os.Remove(tmpPath)
			}
		}()
	}

	var (
		collidingPath string
		backupPath    string
		backupWasDir  bool
	)
	p, err := resolveExistingCaseInsensitivePath(sess.mapping.LocalRoot, c.RelPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil {
		st, stErr := os.Lstat(p)
		if stErr != nil && !errors.Is(stErr, os.ErrNotExist) {
			return stErr
		}
		if stErr == nil {
			collidingPath = p
			backupWasDir = st.IsDir()
			backupPath = filepath.Join(sess.mapping.LocalRoot, ".insync-alt.tmp."+uuid.NewString())
			if err := os.Rename(collidingPath, backupPath); err != nil {
				return err
			}
		}
	}

	dstPath := localAbsPath(sess.mapping.LocalRoot, c.RelPath)
	restoreBackup := func() {
		if backupPath == "" {
			return
		}
		if remEntry.IsDir {
			_ = os.RemoveAll(dstPath)
		} else {
			_ = os.Remove(dstPath)
		}
		_ = os.Rename(backupPath, collidingPath)
	}

	if remEntry.IsDir {
		if err := sess.executeMkdirLocal(ctx, planner.Action{RelPath: c.RelPath, IsDir: true, Remote: &remEntry}); err != nil {
			restoreBackup()
			return err
		}
		sess.markNeedsRescan()
	} else {
		if err := sess.commitDownloadedTemp(tmpPath, dstPath, c.RelPath); err != nil {
			restoreBackup()
			return err
		}
		tmpPath = ""
	}

	if err := a.clearCollidingRemoteCasings(ctx, sess, remote, remoteRoot, c); err != nil {
		restoreBackup()
		return err
	}

	if !remEntry.IsDir {
		if err := sess.upsertDownloadedBase(ctx, c.RelPath, dstPath, dlMeta, dlHash, bytesWritten); err != nil {
			restoreBackup()
			return err
		}
	}

	if backupPath != "" {
		var remErr error
		if backupWasDir {
			remErr = os.RemoveAll(backupPath)
		} else {
			remErr = os.Remove(backupPath)
		}
		if remErr != nil && !errors.Is(remErr, os.ErrNotExist) {
			return remErr
		}
		if collidingPath != dstPath {
			if pErr := removeEmptyAliasParents(sess.mapping.LocalRoot, collidingPath, dstPath); pErr != nil {
				return pErr
			}
		}
	}
	return nil
}

func (a *mappingActor) replaceLocalTypeForKeepRemote(
	ctx context.Context,
	sess *executionSession,
	localDiskPath string,
	localIsDir bool,
	relPath string,
	remEntry backend.RemoteEntry,
) error {
	var (
		tmpPath      string
		dlMeta       backend.RemoteEntry
		dlHash       string
		bytesWritten int64
	)
	if !remEntry.IsDir {
		var dlErr error
		tmpPath, dlMeta, dlHash, bytesWritten, dlErr = sess.downloadToVerifiedTemp(ctx, relPath, relPath, &remEntry)
		if dlErr != nil {
			return dlErr
		}
		defer func() {
			if tmpPath != "" {
				_ = os.Remove(tmpPath)
			}
		}()
	}

	backupPath := filepath.Join(sess.mapping.LocalRoot, ".insync-alt.tmp."+uuid.NewString())
	if err := os.Rename(localDiskPath, backupPath); err != nil {
		return err
	}
	dstPath := localAbsPath(sess.mapping.LocalRoot, relPath)
	restoreBackup := func() {
		if remEntry.IsDir {
			_ = os.RemoveAll(dstPath)
		} else {
			_ = os.Remove(dstPath)
		}
		_ = os.Rename(backupPath, localDiskPath)
	}

	if remEntry.IsDir {
		if err := sess.executeMkdirLocal(ctx, planner.Action{RelPath: relPath, IsDir: true, Remote: &remEntry}); err != nil {
			restoreBackup()
			return err
		}
		sess.markNeedsRescan()
	} else {
		if err := sess.commitDownloadedTemp(tmpPath, dstPath, relPath); err != nil {
			restoreBackup()
			return err
		}
		tmpPath = ""
		if localIsDir {
			if err := sess.deleteBaseSubtree(ctx, relPath); err != nil {
				restoreBackup()
				return err
			}
		}
		if err := sess.upsertDownloadedBase(ctx, relPath, dstPath, dlMeta, dlHash, bytesWritten); err != nil {
			restoreBackup()
			return err
		}
	}

	var remErr error
	if localIsDir {
		remErr = os.RemoveAll(backupPath)
	} else {
		remErr = os.Remove(backupPath)
	}
	if remErr != nil && !errors.Is(remErr, os.ErrNotExist) {
		return remErr
	}
	return nil
}

func (a *mappingActor) clearCollidingRemoteCasings(ctx context.Context, sess *executionSession, remote backend.RemoteStore, remoteRoot string, c state.Conflict) error {
	var all []backend.RemoteEntry
	if err := withRetry(ctx, a.coord.backoff, func() error {
		var err error
		all, err = remote.List(ctx, remoteRoot)
		if remoteRoot != "" && errors.Is(err, backend.ErrNotFound) {
			all = nil
			return nil
		}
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
			if r.IsDir {
				if err := sess.deleteBaseSubtree(ctx, rel); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func (c *Coordinator) execDeps(matcher *ignore.Matcher) executorDeps {
	return executorDeps{
		store:             c.store,
		batch:             c.batchWriter,
		bus:               c.bus,
		backoff:           c.backoff,
		matcher:           matcher,
		workerCount:       c.workerCount,
		hostname:          c.hostname,
		caseInsensitiveFS: c.caseInsensitiveFS,
		now:               c.now,
	}
}

func classifyErrorState(err error) string {
	if isNetworkOfflineError(err) {
		return StateOffline
	}
	return StateDegraded
}

func isNetworkOfflineError(err error) bool {
	if err == nil {
		return false
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return opErr.Op == "dial" || opErr.Op == "lookup"
	}
	return false
}

func remoteChangeAffectsRoot(remoteRoot string, ev backend.ChangeEvent, caseSensitive bool) bool {
	root := normalizeRemoteRoot(remoteRoot)
	if root == "" {
		return true
	}
	evPath := strings.Trim(strings.TrimSpace(strings.ReplaceAll(ev.RelPath, "\\", "/")), "/")
	if evPath == "" || evPath == "." {
		return true
	}
	cmpPath, cmpRoot := evPath, root
	if !caseSensitive {
		cmpPath = strings.ToLower(cmpPath)
		cmpRoot = strings.ToLower(cmpRoot)
	}
	if cmpPath == cmpRoot {
		return true
	}
	if strings.HasPrefix(cmpPath, cmpRoot+"/") {
		return true
	}
	// Ancestor directory change (e.g. parent of remoteRoot renamed/deleted) can affect remoteRoot.
	if strings.HasPrefix(cmpRoot, cmpPath+"/") {
		return true
	}
	return false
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

func hasStaleControlFiles(matcher *ignore.Matcher, entries []watcher.LocalEntry, caseInsensitive bool) bool {
	if matcher == nil || (!matcher.RespectGitignore() && !matcher.RespectSyncignore()) {
		return false
	}
	matchName := func(a, b string) bool {
		if caseInsensitive {
			return strings.EqualFold(a, b)
		}
		return a == b
	}
	for _, e := range entries {
		if e.IsDir {
			continue
		}
		base := path.Base(e.RelPath)
		if matcher.RespectSyncignore() && matchName(base, ignore.SyncignoreFileName) {
			return true
		}
		if matcher.RespectGitignore() && matchName(base, ignore.GitignoreFileName) {
			if !matcher.IsFreshGitignore(e.RelPath, e.Size, toUnixNano(e.ModTime)) {
				return true
			}
		}
	}
	return false
}

func isSwapTempName(baseName string) bool {
	return strings.HasPrefix(baseName, ".insync-alt.tmp.swap-") &&
		len(baseName) > len(".insync-alt.tmp.swap-") &&
		!strings.ContainsAny(baseName, "/\\")
}

func sweepStagingTempFiles(localRoot string) ([]string, error) {
	entries, err := os.ReadDir(localRoot)
	if err != nil {
		return nil, err
	}
	var leftoverSwaps []string
	for _, entry := range entries {
		name := entry.Name()
		if !pathutil.IsStagingTempName(name) {
			continue
		}
		if isSwapTempName(name) {
			leftoverSwaps = append(leftoverSwaps, name)
			continue
		}
		if entry.Type()&fs.ModeSymlink != 0 {
			continue
		}
		target := filepath.Join(localRoot, name)
		if entry.IsDir() {
			if err := os.RemoveAll(target); err != nil {
				return nil, err
			}
		} else {
			if err := os.Remove(target); err != nil && !errors.Is(err, os.ErrNotExist) {
				return nil, err
			}
		}
	}
	slices.Sort(leftoverSwaps)
	return leftoverSwaps, nil
}

func selectiveIncludeTargets(rules []state.SelectiveRule, caseInsensitive bool) []string {
	if len(rules) == 0 {
		return nil
	}
	var rels []string
	for _, r := range rules {
		if r.Rule != state.SelectiveInclude {
			continue
		}
		rel, err := pathutil.NormalizeRelPath(r.RelPath)
		if err != nil || rel == "" {
			continue
		}
		rels = append(rels, rel)
	}
	if len(rels) == 0 {
		return nil
	}
	slices.Sort(rels)

	byKey := make(map[string]string, len(rels))
	for _, rel := range rels {
		k := keyForFS(rel, caseInsensitive)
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

func listTargetsFallback(
	ctx context.Context,
	remote backend.RemoteStore,
	remoteRoot string,
	includePaths []string,
	caseInsensitive bool,
) ([]backend.RemoteEntry, error) {
	if len(includePaths) == 0 {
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

	for _, incPath := range includePaths {
		fullInc := joinRemoteRel(remoteRoot, incPath)
		entry, err := remote.Stat(ctx, fullInc)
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
			sub, err := remote.List(ctx, fullInc)
			if err != nil && !errors.Is(err, backend.ErrNotFound) {
				return nil, err
			}
			for _, item := range sub {
				addEntry(item)
			}
		}

		if dir := parentRel(incPath); dir != "" {
			parts := strings.Split(dir, "/")
			for i := 1; i <= len(parts); i++ {
				ancRel := strings.Join(parts[:i], "/")
				fullAnc := joinRemoteRel(remoteRoot, ancRel)
				ancKey := keyFor(fullAnc)
				if _, ok := seenAncestors[ancKey]; ok {
					continue
				}
				seenAncestors[ancKey] = struct{}{}
				if _, ok := seen[ancKey]; ok {
					continue
				}
				ancEntry, ancErr := remote.Stat(ctx, fullAnc)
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
	}

	slices.SortFunc(out, func(a, b backend.RemoteEntry) int {
		if c := strings.Compare(a.RelPath, b.RelPath); c != 0 {
			return c
		}
		return strings.Compare(a.RemoteID, b.RemoteID)
	})
	return out, nil
}
