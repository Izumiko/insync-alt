package engine

import (
	"slices"
	"strings"
	"sync"
	"time"

	"insync-alt/internal/state"
)

// EventType identifies the kind of real-time notification emitted on ProgressBus.
type EventType string

const (
	EventStateChanged     EventType = "state_changed"
	EventTransferProgress EventType = "transfer_progress"
	EventConflictDetected EventType = "conflict_detected"
	EventConflictResolved EventType = "conflict_resolved"
	EventActivityAdded    EventType = "activity_added"
)

// Mapping runtime states published by Coordinator and ProgressBus.
const (
	StateIdle     = state.StatusIdle
	StateScanning = "scanning"
	StateSyncing  = "syncing"
	StatePaused   = "paused"
	StateOffline  = "offline"
	StateDegraded = "degraded"
	StateConflict = "conflict"
)

const defaultProgressThrottle = 100 * time.Millisecond

// TransferItemProgress holds the live in-memory transfer progress for one active file.
type TransferItemProgress struct {
	MappingID        string    `json:"mapping_id"`
	RelPath          string    `json:"rel_path"`
	Direction        string    `json:"direction"`
	BytesTransferred int64     `json:"bytes_transferred"`
	TotalBytes       int64     `json:"total_bytes"`
	BytesPerSec      float64   `json:"bytes_per_sec"`
	ETASeconds       float64   `json:"eta_seconds"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// BusEvent represents an asynchronous event pushed to ProgressBus subscribers.
type BusEvent struct {
	Type       EventType              `json:"type"`
	MappingID  string                 `json:"mapping_id,omitempty"`
	State      string                 `json:"state,omitempty"`
	Error      string                 `json:"error,omitempty"`
	Transfers  []TransferItemProgress `json:"transfers,omitempty"`
	Conflict   *state.Conflict        `json:"conflict,omitempty"`
	Activity   *state.ActivityEvent   `json:"activity,omitempty"`
	OccurredAt time.Time              `json:"occurred_at"`
}

type transferKey struct {
	mappingID string
	relPath   string
}

type subscriber struct {
	ch chan BusEvent
}

// ProgressBus provides strictly in-memory, non-blocking pub/sub and ~10 Hz throttled
// transfer progress snapshots without ever writing progress ticks to SQLite.
type ProgressBus struct {
	throttleInterval time.Duration

	mu               sync.Mutex
	nextSubID        uint64
	subs             map[uint64]*subscriber
	active           map[transferKey]TransferItemProgress
	startedAt        map[transferKey]time.Time
	lastProgressEmit time.Time
	clearTimer       *time.Timer
	clearGen         uint64
}

// NewProgressBus constructs an in-memory ProgressBus throttled to ~10 Hz (100 ms).
func NewProgressBus() *ProgressBus {
	return &ProgressBus{
		throttleInterval: defaultProgressThrottle,
		subs:             make(map[uint64]*subscriber),
		active:           make(map[transferKey]TransferItemProgress),
		startedAt:        make(map[transferKey]time.Time),
	}
}

// Subscribe registers a non-blocking subscriber channel and returns an idempotent unsubscribe callback.
func (b *ProgressBus) Subscribe() (<-chan BusEvent, func()) {
	ch := make(chan BusEvent, 512)
	b.mu.Lock()
	b.nextSubID++
	id := b.nextSubID
	b.subs[id] = &subscriber{ch: ch}
	b.mu.Unlock()

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			b.mu.Lock()
			if sub, ok := b.subs[id]; ok {
				delete(b.subs, id)
				close(sub.ch)
			}
			b.mu.Unlock()
		})
	}
	return ch, unsub
}

// PublishState immediately broadcasts a mapping runtime state transition.
func (b *ProgressBus) PublishState(mappingID, st, errMsg string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.emitLocked(BusEvent{
		Type:       EventStateChanged,
		MappingID:  mappingID,
		State:      st,
		Error:      errMsg,
		OccurredAt: time.Now().UTC(),
	})
}

// PublishProgress updates in-memory active transfer state and emits throttled (~10 Hz) events.
func (b *ProgressBus) PublishProgress(item TransferItemProgress) {
	if b == nil {
		return
	}
	now := time.Now().UTC()
	if item.UpdatedAt.IsZero() {
		item.UpdatedAt = now
	}
	key := transferKey{mappingID: item.MappingID, relPath: item.RelPath}

	b.mu.Lock()
	defer b.mu.Unlock()

	start, ok := b.startedAt[key]
	if !ok {
		start = now
		b.startedAt[key] = start
	}
	if item.BytesPerSec == 0 && item.BytesTransferred > 0 {
		if elapsed := now.Sub(start).Seconds(); elapsed > 0.001 {
			item.BytesPerSec = float64(item.BytesTransferred) / elapsed
		}
	}
	if item.ETASeconds == 0 && item.TotalBytes > item.BytesTransferred && item.BytesPerSec > 0 {
		item.ETASeconds = float64(item.TotalBytes-item.BytesTransferred) / item.BytesPerSec
	}

	b.active[key] = item
	b.cancelClearTimerLocked()

	if b.lastProgressEmit.IsZero() || now.Sub(b.lastProgressEmit) >= b.throttleInterval {
		b.lastProgressEmit = now
		b.emitLocked(BusEvent{
			Type:       EventTransferProgress,
			MappingID:  item.MappingID,
			Transfers:  b.snapshotLocked(),
			OccurredAt: now,
		})
	}
}

// CompleteTransfer removes a finished or canceled transfer from the in-memory active snapshot.
// When the active set drains to empty within the throttle window, a trailing-edge timer guarantees
// the final clearing snapshot is delivered without breaking ~10 Hz throttling during bursts.
func (b *ProgressBus) CompleteTransfer(mappingID, relPath string) {
	if b == nil {
		return
	}
	key := transferKey{mappingID: mappingID, relPath: relPath}
	now := time.Now().UTC()

	b.mu.Lock()
	defer b.mu.Unlock()

	if _, ok := b.active[key]; !ok {
		delete(b.startedAt, key)
		return
	}
	delete(b.active, key)
	delete(b.startedAt, key)

	if len(b.active) != 0 {
		return
	}
	elapsed := now.Sub(b.lastProgressEmit)
	if b.lastProgressEmit.IsZero() || elapsed >= b.throttleInterval {
		b.cancelClearTimerLocked()
		b.lastProgressEmit = now
		b.emitLocked(BusEvent{
			Type:       EventTransferProgress,
			MappingID:  mappingID,
			Transfers:  nil,
			OccurredAt: now,
		})
		return
	}
	if b.clearTimer == nil {
		b.clearGen++
		gen := b.clearGen
		delay := b.throttleInterval - elapsed
		b.clearTimer = time.AfterFunc(delay, func() {
			b.mu.Lock()
			defer b.mu.Unlock()
			if b.clearGen != gen || len(b.active) != 0 {
				return
			}
			b.clearTimer = nil
			t := time.Now().UTC()
			b.lastProgressEmit = t
			b.emitLocked(BusEvent{
				Type:       EventTransferProgress,
				MappingID:  mappingID,
				Transfers:  nil,
				OccurredAt: t,
			})
		})
	}
}

// ClearMappingTransfers clears all active transfers belonging to mappingID.
func (b *ProgressBus) ClearMappingTransfers(mappingID string) {
	if b == nil {
		return
	}
	now := time.Now().UTC()
	b.mu.Lock()
	defer b.mu.Unlock()
	removed := false
	for k := range b.active {
		if k.mappingID == mappingID {
			delete(b.active, k)
			delete(b.startedAt, k)
			removed = true
		}
	}
	if removed {
		b.cancelClearTimerLocked()
		b.lastProgressEmit = now
		b.emitLocked(BusEvent{
			Type:       EventTransferProgress,
			MappingID:  mappingID,
			Transfers:  b.snapshotLocked(),
			OccurredAt: now,
		})
	}
}

func (b *ProgressBus) cancelClearTimerLocked() {
	b.clearGen++
	if b.clearTimer != nil {
		b.clearTimer.Stop()
		b.clearTimer = nil
	}
}

// PublishConflict broadcasts a conflict detection or resolution event.
func (b *ProgressBus) PublishConflict(evType EventType, conflict state.Conflict) {
	if b == nil {
		return
	}
	if evType != EventConflictDetected && evType != EventConflictResolved {
		evType = EventConflictDetected
	}
	cp := conflict
	b.mu.Lock()
	defer b.mu.Unlock()
	b.emitLocked(BusEvent{
		Type:       evType,
		MappingID:  cp.MappingID,
		Conflict:   &cp,
		OccurredAt: time.Now().UTC(),
	})
}

// PublishActivity broadcasts a durable activity entry notification.
func (b *ProgressBus) PublishActivity(activity state.ActivityEvent) {
	if b == nil {
		return
	}
	cp := activity
	b.mu.Lock()
	defer b.mu.Unlock()
	b.emitLocked(BusEvent{
		Type:       EventActivityAdded,
		MappingID:  cp.MappingID,
		Activity:   &cp,
		OccurredAt: time.Now().UTC(),
	})
}

// SnapshotProgress returns a sorted copy of all currently active in-memory transfers.
func (b *ProgressBus) SnapshotProgress() []TransferItemProgress {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.snapshotLocked()
}

func (b *ProgressBus) snapshotLocked() []TransferItemProgress {
	if len(b.active) == 0 {
		return nil
	}
	out := make([]TransferItemProgress, 0, len(b.active))
	for _, item := range b.active {
		out = append(out, item)
	}
	slices.SortFunc(out, func(a, c TransferItemProgress) int {
		if cmp := strings.Compare(a.MappingID, c.MappingID); cmp != 0 {
			return cmp
		}
		return strings.Compare(a.RelPath, c.RelPath)
	})
	return out
}

func (b *ProgressBus) emitLocked(ev BusEvent) {
	for _, sub := range b.subs {
		select {
		case sub.ch <- ev:
		default:
		}
	}
}
