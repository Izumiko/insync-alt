package ipcclient

import (
	"encoding/json"
	"slices"
	"time"

	"insync-alt/pkg/ipc"
)

const (
	DefaultActivityLimit    = 200
	DefaultReconnectBase    = 250 * time.Millisecond
	DefaultReconnectMax     = 10 * time.Second
	DefaultAutostartTimeout = 10 * time.Second
	DefaultRequestTimeout   = 30 * time.Second
)

// Snapshot is an immutable-by-convention copy of the UI client's cached daemon state.
type Snapshot struct {
	Connected       bool
	Connecting      bool
	LastError       string
	UpdatedAt       time.Time
	Status          ipc.DaemonStatusResult
	Accounts        []ipc.AccountInfo
	Mappings        []ipc.MappingInfo
	Conflicts       []ipc.ConflictInfo
	Activities      []ipc.ActivityInfo
	ActiveTransfers []ipc.TransferProgressItem
}

// PendingConflictCount returns the number of conflicts currently in pending status.
func (s Snapshot) PendingConflictCount() int {
	n := 0
	for _, c := range s.Conflicts {
		if c.Status == "pending" {
			n++
		}
	}
	return n
}

// Clone returns a deep copy of s so callers never race with or mutate cached state.
func (s Snapshot) Clone() Snapshot {
	out := s
	out.Accounts = slices.Clone(s.Accounts)
	out.Mappings = cloneMappings(s.Mappings)
	out.Conflicts = cloneConflicts(s.Conflicts)
	out.Activities = slices.Clone(s.Activities)
	out.ActiveTransfers = slices.Clone(s.ActiveTransfers)
	out.Status.Mappings = cloneMappings(s.Status.Mappings)
	out.Status.ActiveTransfers = slices.Clone(s.Status.ActiveTransfers)
	return out
}

func cloneMappings(in []ipc.MappingInfo) []ipc.MappingInfo {
	if in == nil {
		return nil
	}
	out := make([]ipc.MappingInfo, len(in))
	for i, m := range in {
		if m.LastSuccessAt != nil {
			t := *m.LastSuccessAt
			m.LastSuccessAt = &t
		}
		out[i] = m
	}
	return out
}

func cloneConflicts(in []ipc.ConflictInfo) []ipc.ConflictInfo {
	if in == nil {
		return nil
	}
	out := make([]ipc.ConflictInfo, len(in))
	for i, c := range in {
		if c.ResolvedAt != nil {
			t := *c.ResolvedAt
			c.ResolvedAt = &t
		}
		out[i] = c
	}
	return out
}

func capActivities(in []ipc.ActivityInfo, limit int) []ipc.ActivityInfo {
	if limit > 0 && len(in) > limit {
		return in[:limit]
	}
	return in
}

// aggregateDaemonState mirrors internal/rpc/handlers_daemon.go verbatim.
func aggregateDaemonState(globalPaused bool, mappings []ipc.MappingInfo) string {
	if len(mappings) == 0 {
		if globalPaused {
			return "paused"
		}
		return "idle"
	}

	var hasScanning, hasDegraded, hasOffline, hasConflict bool
	allPaused := true
	for _, m := range mappings {
		st := m.Status
		if m.Paused {
			st = "paused"
		}
		if st != "paused" {
			allPaused = false
		}
		switch st {
		case "syncing":
			return "syncing"
		case "scanning":
			hasScanning = true
		case "degraded":
			hasDegraded = true
		case "offline":
			hasOffline = true
		case "conflict":
			hasConflict = true
		}
	}
	switch {
	case hasScanning:
		return "scanning"
	case hasDegraded:
		return "degraded"
	case hasOffline:
		return "offline"
	case hasConflict:
		return "conflict"
	case allPaused:
		return "paused"
	default:
		return "idle"
	}
}

func applyNotification(snap *Snapshot, notif ipc.Notification, activityLimit int) bool {
	switch notif.Method {
	case ipc.EventStateChanged:
		var ev ipc.StateChangedEvent
		if err := json.Unmarshal(notif.Params, &ev); err != nil {
			return false
		}
		if ev.MappingID == "" {
			if ev.State != "" {
				snap.Status.State = ev.State
				snap.Status.GlobalPaused = ev.State == "paused"
			}
			snap.UpdatedAt = time.Now().UTC()
			return true
		}
		idx := -1
		for i := range snap.Mappings {
			if snap.Mappings[i].ID == ev.MappingID {
				idx = i
				break
			}
		}
		if idx < 0 {
			return false
		}
		snap.Mappings[idx].Status = ev.State
		snap.Mappings[idx].LastError = ev.Error
		if ev.State == "paused" {
			snap.Mappings[idx].Paused = true
		} else if ev.State != "" {
			snap.Mappings[idx].Paused = false
			snap.Status.GlobalPaused = false
		}
		snap.Status.Mappings = cloneMappings(snap.Mappings)
		snap.Status.State = aggregateDaemonState(snap.Status.GlobalPaused, snap.Mappings)
		snap.UpdatedAt = time.Now().UTC()
		return true

	case ipc.EventTransferProgress:
		var ev ipc.TransferProgressEvent
		if err := json.Unmarshal(notif.Params, &ev); err != nil {
			return false
		}
		snap.ActiveTransfers = slices.Clone(ev.Transfers)
		snap.Status.ActiveTransfers = slices.Clone(ev.Transfers)
		snap.UpdatedAt = time.Now().UTC()
		return true

	case ipc.EventConflictDetected, ipc.EventConflictResolved:
		var ev ipc.ConflictEvent
		if err := json.Unmarshal(notif.Params, &ev); err != nil {
			return false
		}
		conflict := ev.Conflict
		if conflict.ResolvedAt != nil {
			t := *conflict.ResolvedAt
			conflict.ResolvedAt = &t
		}
		replaced := false
		for i := range snap.Conflicts {
			if snap.Conflicts[i].ID == conflict.ID {
				snap.Conflicts[i] = conflict
				replaced = true
				break
			}
		}
		if !replaced {
			snap.Conflicts = append([]ipc.ConflictInfo{conflict}, snap.Conflicts...)
		}
		snap.Status.PendingConflicts = snap.PendingConflictCount()
		snap.UpdatedAt = time.Now().UTC()
		return true

	case ipc.EventActivityAdded:
		var ev ipc.ActivityAddedEvent
		if err := json.Unmarshal(notif.Params, &ev); err != nil {
			return false
		}
		act := ev.Activity
		if act.ID != 0 {
			for i := range snap.Activities {
				if snap.Activities[i].ID == act.ID {
					snap.Activities[i] = act
					snap.UpdatedAt = time.Now().UTC()
					return true
				}
			}
		}
		snap.Activities = capActivities(append([]ipc.ActivityInfo{act}, snap.Activities...), activityLimit)
		snap.UpdatedAt = time.Now().UTC()
		return true

	default:
		return false
	}
}
