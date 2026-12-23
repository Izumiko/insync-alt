package planner

import (
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/ignore"
	"insync-alt/internal/state"
	"insync-alt/internal/watcher"
)

// ActionKind identifies an atomic filesystem, remote, or state-tracking operation emitted by Plan.
type ActionKind string

const (
	MkdirLocal               ActionKind = "mkdir_local"
	MkdirRemote              ActionKind = "mkdir_remote"
	MoveLocal                ActionKind = "move_local"
	MoveRemote               ActionKind = "move_remote"
	Upload                   ActionKind = "upload"
	Download                 ActionKind = "download"
	DeleteLocal              ActionKind = "delete_local"
	DeleteRemote             ActionKind = "delete_remote"
	RecordConflict           ActionKind = "record_conflict"
	AutoRenameLocalConflict  ActionKind = "auto_rename_local_conflict"
	AutoRenameRemoteConflict ActionKind = "auto_rename_remote_conflict"
	MarkSynced               ActionKind = "mark_synced"
	SkipUnsyncProtected      ActionKind = "skip_unsync_protected"
)

// Conflict kinds matching state.Conflict.Kind.
const (
	ConflictLocalEditRemoteEdit   = "local_edit_remote_edit"
	ConflictLocalEditRemoteDelete = "local_edit_remote_delete"
	ConflictLocalDeleteRemoteEdit = "local_delete_remote_edit"
	ConflictPathCaseCollision     = "path_case_collision"
)

// Action represents a single planned sync, conflict, or snapshot-update step.
type Action struct {
	Kind          ActionKind
	RelPath       string
	TargetRelPath string
	IsDir         bool
	ConflictKind  string
	Reason        string
	Local         *watcher.LocalEntry
	Remote        *backend.RemoteEntry
	Base          *state.Entry
}

// PlanInput supplies the 3-way snapshots and mapping policy used to plan a reconciliation pass.
type PlanInput struct {
	Mapping                 state.Mapping
	EffectiveConflictPolicy string
	Hostname                string
	Now                     time.Time
	CaseInsensitiveFS       bool
	Base                    []state.Entry
	Local                   []watcher.LocalEntry
	Remote                  []backend.RemoteEntry
	SelectiveRules          []state.SelectiveRule
	IgnoreMatcher           *ignore.Matcher
	PendingConflicts        []state.Conflict
	IgnoredLocalPaths       []string
}

// PlanResult contains the deterministically ordered actions produced by Plan.
type PlanResult struct {
	Actions []Action
}
