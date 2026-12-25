package backend

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"insync-alt/internal/state"
)

var (
	// ErrTransient indicates a retryable transient remote failure.
	ErrTransient = errors.New("backend: transient remote error")
	// ErrNotFound indicates the requested remote path or entry does not exist.
	ErrNotFound = errors.New("backend: remote entry not found")
	// ErrAuthRequired indicates missing, expired, or revoked remote authentication.
	ErrAuthRequired = errors.New("backend: authentication required")
	// ErrPermissionDenied indicates insufficient permissions for the remote operation.
	ErrPermissionDenied = errors.New("backend: permission denied")
)

// ErrRateLimit indicates the remote provider throttled a request and suggests a retry delay.
type ErrRateLimit struct {
	RetryAfter time.Duration
	Err        error
}

// Error formats the rate-limit error with its retry delay and optional underlying cause.
func (e *ErrRateLimit) Error() string {
	if e == nil {
		return "backend: rate limited"
	}
	if e.Err != nil {
		return fmt.Sprintf("backend: rate limited (retry after %s): %v", e.RetryAfter, e.Err)
	}
	return fmt.Sprintf("backend: rate limited (retry after %s)", e.RetryAfter)
}

// Unwrap returns the underlying error wrapped by ErrRateLimit, if any.
func (e *ErrRateLimit) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Capabilities describes optional features and semantics supported by a RemoteStore.
type Capabilities struct {
	SupportsChangeNotify bool
	SupportsServerMove   bool
	SupportsHash         bool
	CaseSensitive        bool
}

// RemoteDrive describes a discoverable cloud drive, team space, shared folder, or virtual space.
type RemoteDrive struct {
	ID        string
	DriveType string
	RootID    string
	Name      string
	WebURL    string
	Owner     string
	ReadOnly  bool
	IsShared  bool
	IsDefault bool
}

// RemoteSite describes a discoverable collaboration site (such as a SharePoint site).
type RemoteSite struct {
	ID     string
	Name   string
	WebURL string
}

// RemoteEntry describes a single file or directory stored in a RemoteStore.
type RemoteEntry struct {
	RelPath     string
	NormKey     string
	RemoteID    string
	IsDir       bool
	Size        int64
	ModTime     time.Time
	ContentHash string
	ETag        string
	ReadOnly    bool
	Owner       string
	DriveID     string
	DriveType   string
	RootID      string
}

// ChangeEvent notifies watchers that a remote path was created, updated, moved, or deleted.
type ChangeEvent struct {
	RelPath string
	IsDir   bool
}

// ProgressFunc receives byte-transfer progress during uploads and downloads.
type ProgressFunc func(written, total int64)

// DirLister is optionally implemented by RemoteStores that can list a single directory level
// without traversing subdirectories.
type DirLister interface {
	ListDir(ctx context.Context, remoteRelRoot string) ([]RemoteEntry, error)
}

// DirModTimeSetter is optionally implemented by RemoteStores that can set modification times on remote directories.
type DirModTimeSetter interface {
	SetDirModTime(ctx context.Context, remoteRelPath string, modTime time.Time) error
}

// TargetedLister is optionally implemented by RemoteStores that can list specific include targets
// without traversing unselected remote folders.
type TargetedLister interface {
	ListTargets(ctx context.Context, remoteRoot string, includePaths []string) ([]RemoteEntry, error)
}

// DriveDiscoverer discovers remote drives/spaces and searches collaboration sites for an account.
type DriveDiscoverer interface {
	ListDrives(ctx context.Context, account state.Account, siteID string) ([]RemoteDrive, error)
	SearchSites(ctx context.Context, account state.Account, query string) ([]RemoteSite, error)
}

// RemoteStore defines the provider-agnostic contract for remote cloud storage backends.
type RemoteStore interface {
	Capabilities() Capabilities
	List(ctx context.Context, remoteRelRoot string) ([]RemoteEntry, error)
	Stat(ctx context.Context, remoteRelPath string) (RemoteEntry, error)
	Upload(ctx context.Context, remoteRelPath string, r io.Reader, size int64, modTime time.Time, progress ProgressFunc) (RemoteEntry, error)
	Download(ctx context.Context, remoteRelPath string, w io.Writer, progress ProgressFunc) (RemoteEntry, error)
	Move(ctx context.Context, fromRelPath, toRelPath string) (RemoteEntry, error)
	Mkdir(ctx context.Context, remoteRelPath string) (RemoteEntry, error)
	Delete(ctx context.Context, remoteRelPath string) error
	WatchChanges(ctx context.Context) (<-chan ChangeEvent, error)
}
