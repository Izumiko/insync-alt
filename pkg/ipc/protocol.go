package ipc

import (
	"encoding/json"
	"fmt"
	"time"
)

const (
	// JSONRPCVersion is the wire protocol version required on every JSON-RPC 2.0 frame.
	JSONRPCVersion = "2.0"

	// MaxFrameSize bounds a single NDJSON frame payload to 16 MiB.
	MaxFrameSize = 16 * 1024 * 1024
)

// Standard JSON-RPC 2.0 error codes.
const (
	CodeParseError     = -32700
	CodeInvalidRequest = -32600
	CodeMethodNotFound = -32601
	CodeInvalidParams  = -32602
	CodeInternalError  = -32603
)

// Application-specific JSON-RPC error codes.
const (
	CodeNotFound         = -32001
	CodePathOverlap      = -32002
	CodeConflict         = -32003
	CodeAuthRequired     = -32004
	CodePermissionDenied = -32005
	CodeRateLimited      = -32006
	CodeTransient        = -32007
	CodePaused           = -32008
	CodeInvalidState     = -32009
)

// IPC RPC method names (32 total).
const (
	// Daemon lifecycle & event streaming.
	MethodDaemonPing      = "daemon.ping"
	MethodDaemonStatus    = "daemon.status"
	MethodDaemonSubscribe = "daemon.subscribe"
	MethodDaemonShutdown  = "daemon.shutdown"

	// Account management.
	MethodAccountList          = "account.list"
	MethodAccountStartOAuth    = "account.start_oauth"
	MethodAccountCompleteOAuth = "account.complete_oauth"
	MethodAccountAddWebDAV     = "account.add_webdav"
	MethodAccountRemove        = "account.remove"
	MethodAccountReauth        = "account.reauth"
	MethodAccountSetProxy      = "account.set_proxy"

	// Mapping management.
	MethodMappingList   = "mapping.list"
	MethodMappingCreate = "mapping.create"
	MethodMappingUpdate = "mapping.update"
	MethodMappingDelete = "mapping.delete"
	MethodMappingPause  = "mapping.pause"
	MethodMappingResume = "mapping.resume"

	// Remote browsing & rules.
	MethodRemoteListDrives  = "remote.list_drives"
	MethodRemoteSearchSites = "remote.search_sites"
	MethodRemoteListTree    = "remote.list_tree"
	MethodSelectiveSyncGet  = "selective_sync.get"
	MethodSelectiveSyncSet = "selective_sync.set"
	MethodIgnoreGet        = "ignore.get"
	MethodIgnoreSet        = "ignore.set"

	// Conflict queue & activity history.
	MethodConflictList      = "conflict.list"
	MethodConflictResolve   = "conflict.resolve"
	MethodConflictSetPolicy = "conflict.set_policy"
	MethodActivityList      = "activity.list"

	// Global & per-mapping sync control.
	MethodSyncTriggerScan = "sync.trigger_scan"
	MethodSyncPauseAll    = "sync.pause_all"
	MethodSyncResumeAll   = "sync.resume_all"
	MethodSyncRetryAll    = "sync.retry_all"
)

// Server push notification event names (5 total).
const (
	EventStateChanged     = "event.state_changed"
	EventTransferProgress = "event.transfer_progress"
	EventConflictDetected = "event.conflict_detected"
	EventConflictResolved = "event.conflict_resolved"
	EventActivityAdded    = "event.activity_added"
)

// Request is a JSON-RPC 2.0 request envelope.
type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// Response is a JSON-RPC 2.0 response envelope.
// Result and Error must never both be populated.
type Response struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

// Notification is a JSON-RPC 2.0 server-to-client notification (no id field).
type Notification struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// RPCError is a JSON-RPC 2.0 structured error object.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

// Error implements the error interface.
func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("ipc rpc error %d: %s", e.Code, e.Message)
}

// PingResult is returned by daemon.ping.
type PingResult struct {
	OK         bool      `json:"ok"`
	Version    string    `json:"version,omitempty"`
	PID        int       `json:"pid,omitempty"`
	ServerTime time.Time `json:"server_time"`
}

// DaemonStatusResult is returned by daemon.status.
type DaemonStatusResult struct {
	State                 string                 `json:"state"`
	Version               string                 `json:"version,omitempty"`
	PID                   int                    `json:"pid,omitempty"`
	UptimeSeconds         int64                  `json:"uptime_seconds"`
	DataDir               string                 `json:"data_dir,omitempty"`
	Endpoint              string                 `json:"endpoint,omitempty"`
	GlobalPaused          bool                   `json:"global_paused"`
	DefaultConflictPolicy string                 `json:"default_conflict_policy,omitempty"`
	AccountCount          int                    `json:"account_count"`
	MappingCount          int                    `json:"mapping_count"`
	PendingConflicts      int                    `json:"pending_conflicts"`
	ActiveTransfers       []TransferProgressItem `json:"active_transfers,omitempty"`
	Mappings              []MappingInfo          `json:"mappings,omitempty"`
}

// SubscribeParams configures optional event filtering for daemon.subscribe.
// An empty Events slice subscribes to all event types.
type SubscribeParams struct {
	Events []string `json:"events,omitempty"`
}

// SubscribeResult acknowledges daemon.subscribe.
type SubscribeResult struct {
	Subscribed bool     `json:"subscribed"`
	Events     []string `json:"events"`
}

// ShutdownResult acknowledges daemon.shutdown.
type ShutdownResult struct {
	Stopping bool `json:"stopping"`
}

// ProxyInfo is the sanitized public representation of an account's proxy configuration.
// It must never include the proxy password.
type ProxyInfo struct {
	Mode        string `json:"mode"`
	Address     string `json:"address,omitempty"`
	Username    string `json:"username,omitempty"`
	HasPassword bool   `json:"has_password"`
}

// ProxyInput supplies per-account proxy settings over the local secured IPC transport.
type ProxyInput struct {
	Mode          string `json:"mode"`
	Address       string `json:"address,omitempty"`
	Username      string `json:"username,omitempty"`
	Password      string `json:"password,omitempty"`
	ClearPassword bool   `json:"clear_password,omitempty"`
}

// AccountInfo is the sanitized public representation of an account.
// It must never include CredentialKey, OAuth tokens, client secrets, passwords, or bearer tokens.
type AccountInfo struct {
	ID          string    `json:"id"`
	Provider    string    `json:"provider"`
	DisplayName string    `json:"display_name"`
	Status      string    `json:"status"`
	Proxy       ProxyInfo `json:"proxy"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// AccountListResult is returned by account.list.
type AccountListResult struct {
	Accounts []AccountInfo `json:"accounts"`
}

// StartOAuthParams starts an OAuth2 authorization session.
type StartOAuthParams struct {
	AccountID    string      `json:"account_id,omitempty"`
	Provider     string      `json:"provider"`
	DisplayName  string      `json:"display_name,omitempty"`
	ClientID     string      `json:"client_id,omitempty"`
	ClientSecret string      `json:"client_secret,omitempty"`
	AuthURL      string      `json:"auth_url,omitempty"`
	TokenURL     string      `json:"token_url,omitempty"`
	Region       string      `json:"region,omitempty"`
	Tenant       string      `json:"tenant,omitempty"`
	ListenAddr   string      `json:"listen_addr,omitempty"`
	Headless     bool        `json:"headless,omitempty"`
	Proxy        *ProxyInput `json:"proxy,omitempty"`
}

// StartOAuthResult returns session metadata for completing an OAuth2 flow.
type StartOAuthResult struct {
	SessionID      string `json:"session_id"`
	AccountID      string `json:"account_id"`
	Mode           string `json:"mode"`
	AuthURL        string `json:"auth_url"`
	RedirectURL    string `json:"redirect_url"`
	State          string `json:"state,omitempty"`
	FallbackReason string `json:"fallback_reason,omitempty"`
}

// CompleteOAuthParams completes a pending OAuth2 session using an authorization code or callback URL.
type CompleteOAuthParams struct {
	SessionID         string `json:"session_id"`
	CodeOrCallbackURL string `json:"code_or_callback_url"`
}

// CompleteOAuthResult returns the sanitized account saved by OAuth2 completion.
type CompleteOAuthResult struct {
	Account AccountInfo `json:"account"`
}

// AddWebDAVParams creates a WebDAV account. Secrets are only accepted over the local secured IPC
// transport and are never returned in responses.
type AddWebDAVParams struct {
	AccountID   string      `json:"account_id,omitempty"`
	DisplayName string      `json:"display_name,omitempty"`
	URL         string      `json:"url"`
	Vendor      string      `json:"vendor,omitempty"`
	User        string      `json:"user,omitempty"`
	Password    string      `json:"password,omitempty"`
	BearerToken string      `json:"bearer_token,omitempty"`
	Proxy       *ProxyInput `json:"proxy,omitempty"`
}

// AddWebDAVResult returns the sanitized WebDAV account record.
type AddWebDAVResult struct {
	Account AccountInfo `json:"account"`
}

// AccountRemoveParams identifies an account to remove.
type AccountRemoveParams struct {
	AccountID string `json:"account_id"`
}

// AccountReauthParams initiates re-authentication for an existing OAuth or WebDAV account.
type AccountReauthParams struct {
	AccountID    string      `json:"account_id"`
	DisplayName  string      `json:"display_name,omitempty"`
	ClientID     string      `json:"client_id,omitempty"`
	ClientSecret string      `json:"client_secret,omitempty"`
	AuthURL      string      `json:"auth_url,omitempty"`
	TokenURL     string      `json:"token_url,omitempty"`
	Region       string      `json:"region,omitempty"`
	Tenant       string      `json:"tenant,omitempty"`
	ListenAddr   string      `json:"listen_addr,omitempty"`
	Headless     bool        `json:"headless,omitempty"`
	URL          string      `json:"url,omitempty"`
	Vendor       string      `json:"vendor,omitempty"`
	User         string      `json:"user,omitempty"`
	Password     string      `json:"password,omitempty"`
	BearerToken  string      `json:"bearer_token,omitempty"`
	Proxy        *ProxyInput `json:"proxy,omitempty"`
}

// AccountReauthResult returns the account record and, for OAuth providers, the started session.
type AccountReauthResult struct {
	Account AccountInfo       `json:"account"`
	OAuth   *StartOAuthResult `json:"oauth,omitempty"`
}

// AccountSetProxyParams updates an existing account's proxy configuration.
type AccountSetProxyParams struct {
	AccountID string      `json:"account_id"`
	Proxy     *ProxyInput `json:"proxy"`
}

// AccountSetProxyResult returns the sanitized account with updated proxy metadata.
type AccountSetProxyResult struct {
	Account AccountInfo `json:"account"`
}

// MappingInfo describes a configured directory mapping and its latest runtime status.
type MappingInfo struct {
	ID                  string     `json:"id"`
	AccountID           string     `json:"account_id"`
	RemoteDriveID       string     `json:"remote_drive_id,omitempty"`
	RemoteDriveType     string     `json:"remote_drive_type,omitempty"`
	RemoteRootID        string     `json:"remote_root_id,omitempty"`
	LocalRoot           string     `json:"local_root"`
	RemoteRoot          string     `json:"remote_root"`
	Mode                string     `json:"mode"`
	BackupDeleteRemote  bool       `json:"backup_delete_remote"`
	DownloadDeleteLocal bool       `json:"download_delete_local"`
	SelectiveDefault    string     `json:"selective_default"`
	ConflictPolicy      string     `json:"conflict_policy"`
	PollIntervalSec     int        `json:"poll_interval_sec"`
	Paused              bool       `json:"paused"`
	Status              string     `json:"status"`
	LastError           string     `json:"last_error,omitempty"`
	LastSuccessAt       *time.Time `json:"last_success_at,omitempty"`
	ConsecutiveFailures int        `json:"consecutive_failures,omitempty"`
	CreatedAt           time.Time  `json:"created_at"`
	UpdatedAt           time.Time  `json:"updated_at"`
}

// MappingListResult is returned by mapping.list.
type MappingListResult struct {
	Mappings []MappingInfo `json:"mappings"`
}

// MappingCreateParams creates a new mapping.
type MappingCreateParams struct {
	ID                    string             `json:"id,omitempty"`
	AccountID             string             `json:"account_id"`
	RemoteDriveID         string             `json:"remote_drive_id,omitempty"`
	RemoteDriveType       string             `json:"remote_drive_type,omitempty"`
	RemoteRootID          string             `json:"remote_root_id,omitempty"`
	LocalRoot             string             `json:"local_root"`
	RemoteRoot            string             `json:"remote_root"`
	Mode                  string             `json:"mode"`
	BackupDeleteRemote    bool               `json:"backup_delete_remote,omitempty"`
	DownloadDeleteLocal   bool               `json:"download_delete_local,omitempty"`
	SelectiveDefault      string             `json:"selective_default,omitempty"`
	InitialSelectiveRules []SelectiveRuleDTO `json:"initial_selective_rules,omitempty"`
	ConflictPolicy        string             `json:"conflict_policy,omitempty"`
	PollIntervalSec       int                `json:"poll_interval_sec,omitempty"`
	Paused                bool               `json:"paused,omitempty"`
}

// MappingUpdateParams updates selected fields on an existing mapping.
type MappingUpdateParams struct {
	MappingID           string              `json:"mapping_id"`
	LocalRoot           *string             `json:"local_root,omitempty"`
	RemoteRoot          *string             `json:"remote_root,omitempty"`
	RemoteDriveID       *string             `json:"remote_drive_id,omitempty"`
	RemoteDriveType     *string             `json:"remote_drive_type,omitempty"`
	RemoteRootID        *string             `json:"remote_root_id,omitempty"`
	Mode                *string             `json:"mode,omitempty"`
	BackupDeleteRemote  *bool               `json:"backup_delete_remote,omitempty"`
	DownloadDeleteLocal *bool               `json:"download_delete_local,omitempty"`
	SelectiveDefault    *string             `json:"selective_default,omitempty"`
	SelectiveRules      *[]SelectiveRuleDTO `json:"selective_rules,omitempty"`
	ConflictPolicy      *string             `json:"conflict_policy,omitempty"`
	PollIntervalSec     *int                `json:"poll_interval_sec,omitempty"`
	Paused              *bool               `json:"paused,omitempty"`
}

// MappingIDParams targets a single mapping.
type MappingIDParams struct {
	MappingID string `json:"mapping_id"`
}

// RemoteListDrivesParams requests discoverable remote drives or spaces for an account.
type RemoteListDrivesParams struct {
	AccountID string `json:"account_id"`
	SiteID    string `json:"site_id,omitempty"`
}

// RemoteDriveInfo describes a discoverable remote drive, team space, shared folder, or virtual space.
type RemoteDriveInfo struct {
	ID        string `json:"id"`
	DriveType string `json:"drive_type,omitempty"`
	RootID    string `json:"root_id,omitempty"`
	Name      string `json:"name"`
	WebURL    string `json:"web_url,omitempty"`
	Owner     string `json:"owner,omitempty"`
	ReadOnly  bool   `json:"read_only"`
	IsShared  bool   `json:"is_shared"`
	IsDefault bool   `json:"is_default"`
}

// RemoteListDrivesResult is returned by remote.list_drives.
type RemoteListDrivesResult struct {
	Drives []RemoteDriveInfo `json:"drives"`
}

// RemoteSearchSitesParams searches collaboration sites (such as SharePoint sites) for an account.
type RemoteSearchSitesParams struct {
	AccountID string `json:"account_id"`
	Query     string `json:"query"`
}

// RemoteSiteInfo describes a discoverable collaboration site.
type RemoteSiteInfo struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	WebURL string `json:"web_url,omitempty"`
}

// RemoteSearchSitesResult is returned by remote.search_sites.
type RemoteSearchSitesResult struct {
	Sites []RemoteSiteInfo `json:"sites"`
}

// RemoteListTreeParams requests a directory listing from a remote account.
type RemoteListTreeParams struct {
	AccountID       string `json:"account_id"`
	RemoteDriveID   string `json:"remote_drive_id,omitempty"`
	RemoteDriveType string `json:"remote_drive_type,omitempty"`
	RemoteRootID    string `json:"remote_root_id,omitempty"`
	Path            string `json:"path,omitempty"`
	Recursive       bool   `json:"recursive,omitempty"`
}

// RemoteTreeEntry describes a single remote file or directory entry.
type RemoteTreeEntry struct {
	RelPath   string     `json:"rel_path"`
	RemoteID  string     `json:"remote_id,omitempty"`
	IsDir     bool       `json:"is_dir"`
	Size      int64      `json:"size"`
	ModTime   *time.Time `json:"mod_time,omitempty"`
	ReadOnly  bool       `json:"read_only,omitempty"`
	Owner     string     `json:"owner,omitempty"`
	DriveID   string     `json:"drive_id,omitempty"`
	DriveType string     `json:"drive_type,omitempty"`
	RootID    string     `json:"root_id,omitempty"`
}

// RemoteListTreeResult is returned by remote.list_tree.
type RemoteListTreeResult struct {
	Entries []RemoteTreeEntry `json:"entries"`
}

// SelectiveRuleDTO describes one include or exclude selective sync rule.
type SelectiveRuleDTO struct {
	RelPath             string `json:"rel_path"`
	Rule                string `json:"rule"`
	AutoSyncNewChildren bool   `json:"auto_sync_new_children"`
}

// SelectiveSyncGetParams requests selective sync rules for a mapping.
type SelectiveSyncGetParams struct {
	MappingID string `json:"mapping_id"`
}

// SelectiveSyncGetResult returns selective sync rules for a mapping.
type SelectiveSyncGetResult struct {
	MappingID string             `json:"mapping_id"`
	Rules     []SelectiveRuleDTO `json:"rules"`
}

// SelectiveSyncSetParams replaces selective sync rules for a mapping.
type SelectiveSyncSetParams struct {
	MappingID string             `json:"mapping_id"`
	Rules     []SelectiveRuleDTO `json:"rules"`
}

// IgnoreGetParams requests ignore patterns for scope "global" or a mapping ID.
type IgnoreGetParams struct {
	Scope string `json:"scope"`
}

// IgnoreGetResult returns ignore patterns and options for the requested scope.
type IgnoreGetResult struct {
	Scope                      string   `json:"scope"`
	Patterns                   []string `json:"patterns"`
	RespectGitignore           string   `json:"respect_gitignore"`
	RespectSyncignore          string   `json:"respect_syncignore"`
	GlobalRespectGitignore     bool     `json:"global_respect_gitignore"`
	GlobalRespectSyncignore    bool     `json:"global_respect_syncignore"`
	EffectiveRespectGitignore  bool     `json:"effective_respect_gitignore"`
	EffectiveRespectSyncignore bool     `json:"effective_respect_syncignore"`
}

// IgnoreSetParams replaces ignore patterns and/or options for scope "global" or a mapping ID.
type IgnoreSetParams struct {
	Scope             string   `json:"scope"`
	Patterns          []string `json:"patterns"`
	RespectGitignore  *string  `json:"respect_gitignore,omitempty"`
	RespectSyncignore *string  `json:"respect_syncignore,omitempty"`
}

// ConflictInfo describes a queued or resolved sync conflict.
type ConflictInfo struct {
	ID             string     `json:"id"`
	MappingID      string     `json:"mapping_id"`
	RelPath        string     `json:"rel_path"`
	Kind           string     `json:"kind"`
	LocalMetaJSON  string     `json:"local_meta_json,omitempty"`
	RemoteMetaJSON string     `json:"remote_meta_json,omitempty"`
	Status         string     `json:"status"`
	Resolution     string     `json:"resolution,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	ResolvedAt     *time.Time `json:"resolved_at,omitempty"`
}

// ConflictListParams filters conflicts by mapping and/or status.
type ConflictListParams struct {
	MappingID string `json:"mapping_id,omitempty"`
	Status    string `json:"status,omitempty"`
}

// ConflictListResult is returned by conflict.list.
type ConflictListResult struct {
	Conflicts []ConflictInfo `json:"conflicts"`
}

// ConflictResolveParams resolves a single pending conflict.
type ConflictResolveParams struct {
	ConflictID string `json:"conflict_id"`
	Resolution string `json:"resolution"`
}

// ConflictSetPolicyParams sets the conflict policy globally (empty MappingID) or for a mapping.
type ConflictSetPolicyParams struct {
	MappingID string `json:"mapping_id,omitempty"`
	Policy    string `json:"policy"`
}

// ActivityInfo describes a persisted sync or conflict activity event.
type ActivityInfo struct {
	ID        int64     `json:"id"`
	MappingID string    `json:"mapping_id,omitempty"`
	RelPath   string    `json:"rel_path,omitempty"`
	Kind      string    `json:"kind"`
	Message   string    `json:"message"`
	CreatedAt time.Time `json:"created_at"`
}

// ActivityListParams filters and pages activity events.
type ActivityListParams struct {
	MappingID string `json:"mapping_id,omitempty"`
	Limit     int    `json:"limit,omitempty"`
	Offset    int    `json:"offset,omitempty"`
}

// ActivityListResult is returned by activity.list.
type ActivityListResult struct {
	Activities []ActivityInfo `json:"activities"`
}

// SyncTriggerScanParams triggers a scan for one mapping or all mappings when MappingID is empty.
type SyncTriggerScanParams struct {
	MappingID string `json:"mapping_id,omitempty"`
}

// TransferProgressItem mirrors engine.TransferItemProgress JSON fields.
type TransferProgressItem struct {
	MappingID        string    `json:"mapping_id"`
	RelPath          string    `json:"rel_path"`
	Direction        string    `json:"direction"`
	BytesTransferred int64     `json:"bytes_transferred"`
	TotalBytes       int64     `json:"total_bytes"`
	BytesPerSec      float64   `json:"bytes_per_sec"`
	ETASeconds       float64   `json:"eta_seconds"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// StateChangedEvent is emitted on event.state_changed.
type StateChangedEvent struct {
	MappingID  string    `json:"mapping_id,omitempty"`
	State      string    `json:"state"`
	Error      string    `json:"error,omitempty"`
	OccurredAt time.Time `json:"occurred_at"`
}

// TransferProgressEvent is emitted on event.transfer_progress.
type TransferProgressEvent struct {
	MappingID  string                 `json:"mapping_id,omitempty"`
	Transfers  []TransferProgressItem `json:"transfers"`
	OccurredAt time.Time              `json:"occurred_at"`
}

// ConflictEvent is emitted on event.conflict_detected and event.conflict_resolved.
type ConflictEvent struct {
	MappingID  string       `json:"mapping_id,omitempty"`
	Conflict   ConflictInfo `json:"conflict"`
	OccurredAt time.Time    `json:"occurred_at"`
}

// ActivityAddedEvent is emitted on event.activity_added.
type ActivityAddedEvent struct {
	MappingID  string       `json:"mapping_id,omitempty"`
	Activity   ActivityInfo `json:"activity"`
	OccurredAt time.Time    `json:"occurred_at"`
}
