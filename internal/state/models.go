package state

import (
	"database/sql"
	"errors"
	"time"
)

const (
	// Sync modes.
	ModeTwoWay   = "two_way"
	ModeBackup   = "backup"
	ModeDownload = "download"

	// Conflict resolution policies.
	PolicyInherit    = "inherit"
	PolicyQueue      = "queue"
	PolicyAutoRename = "auto_rename"

	// Conflict statuses.
	ConflictPending  = "pending"
	ConflictResolved = "resolved"

	// Entry kinds.
	EntryKindFile = "file"
	EntryKindDir  = "dir"

	// Selective sync rule types.
	SelectiveInclude = "include"
	SelectiveExclude = "exclude"

	// Selective sync default behaviors.
	SelectiveDefaultInclude = "include"
	SelectiveDefaultExclude = "exclude"

	// Ignore rule scope for global rules.
	ScopeGlobal = "global"

	// Ignore option states.
	IgnoreOptionInherit  = "inherit"
	IgnoreOptionEnabled  = "enabled"
	IgnoreOptionDisabled = "disabled"

	// Default mapping status.
	StatusIdle = "idle"
)

var (
	// ErrNotFound is returned when a requested entity does not exist in the store.
	ErrNotFound = errors.New("state: record not found")
	// ErrPathOverlap is returned when a mapping local_root equals or nests with another mapping.
	ErrPathOverlap = errors.New("state: mapping local_root overlaps existing mapping")
	// ErrInvalidArgument is returned when a caller passes invalid or missing required fields.
	ErrInvalidArgument = errors.New("state: invalid argument")
	// ErrBatchWriterClosed is returned when operations are issued to a closed BatchWriter.
	ErrBatchWriterClosed = errors.New("state: batch writer closed")
)

// OpenResult describes the opened Store and whether corruption recovery occurred.
type OpenResult struct {
	Store                   *Store
	RecoveredFromCorruption bool
	BackupPath              string
}

// Account represents a configured cloud/remote account without storing plaintext tokens.
type Account struct {
	ID            string
	Provider      string
	DisplayName   string
	CredentialKey string
	Status        string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// Mapping binds a local directory root to a remote drive/directory under an account.
type Mapping struct {
	ID                  string
	AccountID           string
	RemoteDriveID       string
	RemoteDriveType     string
	RemoteRootID        string
	LocalRoot           string
	RemoteRoot          string
	Mode                string
	BackupDeleteRemote  bool
	DownloadDeleteLocal bool
	SelectiveDefault    string
	ConflictPolicy      string
	PollIntervalSec     int
	Paused              bool
	Status              string
	CreatedAt           time.Time
	UpdatedAt           time.Time
}

// SelectiveRule represents an include/exclude rule for a relative path within a mapping.
type SelectiveRule struct {
	MappingID           string
	RelPath             string
	NormKey             string
	Rule                string
	AutoSyncNewChildren bool
}

// IgnoreRule stores a single .gitignore-style pattern scoped globally or to a mapping ID.
type IgnoreRule struct {
	ID        int64
	Scope     string
	Pattern   string
	SortOrder int
}

// IgnoreOptions stores per-scope feature toggles for .gitignore parsing and .syncignore folder exclusion.
type IgnoreOptions struct {
	Scope             string
	RespectGitignore  string
	RespectSyncignore string
}

// Entry represents a persisted 3-way snapshot item for a mapping.
type Entry struct {
	MappingID     string
	RelPath       string
	NormKey       string
	Kind          string
	LocalFileID   string
	RemoteID      string
	Size          int64
	LocalMtimeNS  int64
	RemoteMtimeNS int64
	ContentHash   string
	RemoteETag    string
	SyncState     string
	UpdatedAt     time.Time
}

// Conflict represents a queued or resolved sync conflict record.
type Conflict struct {
	ID             string
	MappingID      string
	RelPath        string
	NormKey        string
	Kind           string
	LocalMetaJSON  string
	RemoteMetaJSON string
	Status         string
	Resolution     string
	CreatedAt      time.Time
	ResolvedAt     time.Time
}

// MappingSyncState persists the latest reconciliation metadata for a mapping.
type MappingSyncState struct {
	MappingID           string
	LastMode            string
	LastSuccessAt       time.Time
	ConsecutiveFailures int
	LastError           string
	UpdatedAt           time.Time
}

// ActivityEvent represents a durable sync, conflict, or warning event.
type ActivityEvent struct {
	ID        int64
	MappingID string
	RelPath   string
	Kind      string
	Message   string
	CreatedAt time.Time
}

// Store wraps a single-writer / multi-reader SQLite WAL database handle pair.
type Store struct {
	writer *sql.DB
	reader *sql.DB
	dbPath string
}
