package rcloneadapter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/state"

	"github.com/dropbox/dropbox-sdk-go-unofficial/v6/dropbox"
	dropboxauth "github.com/dropbox/dropbox-sdk-go-unofficial/v6/dropbox/auth"
	"github.com/dropbox/dropbox-sdk-go-unofficial/v6/dropbox/common"
	"github.com/dropbox/dropbox-sdk-go-unofficial/v6/dropbox/sharing"
	"github.com/dropbox/dropbox-sdk-go-unofficial/v6/dropbox/users"
)

func (m *Manager) newDropboxConfig(
	ctx context.Context,
	fsName string,
	credKey string,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
) (dropbox.Config, error) {
	httpClient, err := m.oauthHTTPClient(ctx, fsName, credKey, "dropbox", creds, proxyCfg, nil, m.dropboxHTTPClient)
	if err != nil {
		return dropbox.Config{}, err
	}
	cfg := dropbox.Config{
		LogLevel: dropbox.LogOff,
		Client:   httpClient,
	}
	if m.dropboxURLGenerator != nil {
		cfg.URLGenerator = m.dropboxURLGenerator
	}
	return cfg, nil
}

func mapDropboxError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if mapped := mapError(err); mapped != err {
		return mapped
	}

	var metaErr sharing.GetSharedLinkMetadataAPIError
	var metaErrPtr *sharing.GetSharedLinkMetadataAPIError
	if errors.As(err, &metaErr) {
		return mapSharedLinkMetadataErr(err, metaErr.EndpointError)
	}
	if errors.As(err, &metaErrPtr) && metaErrPtr != nil {
		return mapSharedLinkMetadataErr(err, metaErrPtr.EndpointError)
	}

	var fileErr sharing.GetSharedLinkFileAPIError
	var fileErrPtr *sharing.GetSharedLinkFileAPIError
	if errors.As(err, &fileErr) {
		return mapSharedLinkFileErr(err, fileErr.EndpointError)
	}
	if errors.As(err, &fileErrPtr) && fileErrPtr != nil {
		return mapSharedLinkFileErr(err, fileErrPtr.EndpointError)
	}

	var listFilesErr sharing.ListReceivedFilesAPIError
	var listFilesErrPtr *sharing.ListReceivedFilesAPIError
	if errors.As(err, &listFilesErr) && listFilesErr.EndpointError != nil && listFilesErr.EndpointError.Tag == sharing.SharingUserErrorEmailUnverified {
		return fmt.Errorf("%w: %w", backend.ErrPermissionDenied, err)
	}
	if errors.As(err, &listFilesErrPtr) && listFilesErrPtr != nil && listFilesErrPtr.EndpointError != nil && listFilesErrPtr.EndpointError.Tag == sharing.SharingUserErrorEmailUnverified {
		return fmt.Errorf("%w: %w", backend.ErrPermissionDenied, err)
	}

	var sdkErr dropbox.SDKInternalError
	if errors.As(err, &sdkErr) {
		return mapDropboxSDKStatusError(err, sdkErr.StatusCode)
	}
	var sdkErrPtr *dropbox.SDKInternalError
	if errors.As(err, &sdkErrPtr) && sdkErrPtr != nil {
		return mapDropboxSDKStatusError(err, sdkErrPtr.StatusCode)
	}
	return err
}

func mapSharedLinkMetadataErr(err error, ep *sharing.SharedLinkMetadataError) error {
	if ep == nil {
		return err
	}
	switch ep.Tag {
	case sharing.SharedLinkMetadataErrorSharedLinkNotFound:
		return fmt.Errorf("%w: %w", backend.ErrNotFound, err)
	case sharing.SharedLinkMetadataErrorSharedLinkAccessDenied:
		return fmt.Errorf("%w: %w", backend.ErrPermissionDenied, err)
	default:
		return err
	}
}

func mapSharedLinkFileErr(err error, ep *sharing.GetSharedLinkFileError) error {
	if ep == nil {
		return err
	}
	switch ep.Tag {
	case sharing.GetSharedLinkFileErrorSharedLinkNotFound, sharing.GetSharedLinkFileErrorSharedLinkIsDirectory:
		return fmt.Errorf("%w: %w", backend.ErrNotFound, err)
	case sharing.GetSharedLinkFileErrorSharedLinkAccessDenied:
		return fmt.Errorf("%w: %w", backend.ErrPermissionDenied, err)
	default:
		return err
	}
}

func mapDropboxSDKStatusError(err error, statusCode int) error {
	switch statusCode {
	case http.StatusTooManyRequests:
		return &backend.ErrRateLimit{Err: err}
	case http.StatusUnauthorized:
		return fmt.Errorf("%w: %w", backend.ErrAuthRequired, err)
	case http.StatusForbidden:
		return fmt.Errorf("%w: %w", backend.ErrPermissionDenied, err)
	case http.StatusNotFound:
		return fmt.Errorf("%w: %w", backend.ErrNotFound, err)
	default:
		if isTransientHTTPStatus(statusCode) {
			return fmt.Errorf("%w: %w", backend.ErrTransient, err)
		}
		return err
	}
}

func isSharedLinkMetaUnavailableError(err error) bool {
	if err == nil {
		return false
	}
	var metaErr sharing.GetSharedLinkMetadataAPIError
	if errors.As(err, &metaErr) && metaErr.EndpointError != nil {
		switch metaErr.EndpointError.Tag {
		case sharing.SharedLinkMetadataErrorUnsupportedLinkType,
			sharing.SharedLinkMetadataErrorUnsupportedParameterField,
			sharing.SharedLinkMetadataErrorOther:
			return true
		}
	}
	var metaErrPtr *sharing.GetSharedLinkMetadataAPIError
	if errors.As(err, &metaErrPtr) && metaErrPtr != nil && metaErrPtr.EndpointError != nil {
		switch metaErrPtr.EndpointError.Tag {
		case sharing.SharedLinkMetadataErrorUnsupportedLinkType,
			sharing.SharedLinkMetadataErrorUnsupportedParameterField,
			sharing.SharedLinkMetadataErrorOther:
			return true
		}
	}
	var badReq dropboxauth.BadRequest
	var badReqPtr *dropboxauth.BadRequest
	if errors.As(err, &badReq) || (errors.As(err, &badReqPtr) && badReqPtr != nil) {
		return true
	}
	var sdkErr dropbox.SDKInternalError
	if errors.As(err, &sdkErr) && sdkErr.StatusCode == http.StatusNotFound {
		return true
	}
	return false
}

func dropboxAccountOwner(acct *users.FullAccount) string {
	if acct == nil {
		return ""
	}
	if acct.Name != nil && strings.TrimSpace(acct.Name.DisplayName) != "" {
		return strings.TrimSpace(acct.Name.DisplayName)
	}
	return strings.TrimSpace(acct.Email)
}

func dropboxOwnersString(names []string, team *users.Team) string {
	var clean []string
	for _, n := range names {
		if t := strings.TrimSpace(n); t != "" {
			clean = append(clean, t)
		}
	}
	if len(clean) > 0 {
		return strings.Join(clean, ", ")
	}
	if team != nil && strings.TrimSpace(team.Name) != "" {
		return strings.TrimSpace(team.Name)
	}
	return ""
}

func isDropboxAccessReadOnly(access *sharing.AccessLevel) bool {
	if access == nil {
		return false
	}
	switch access.Tag {
	case sharing.AccessLevelViewer, sharing.AccessLevelViewerNoComment:
		return true
	default:
		return false
	}
}

func (m *Manager) listDropboxDrives(
	ctx context.Context,
	account state.Account,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
) ([]backend.RemoteDrive, error) {
	dbxCfg, err := m.newDropboxConfig(ctx, sanitizeFsName(account.ID, "dropbox-drives"), account.CredentialKey, creds, proxyCfg)
	if err != nil {
		return nil, err
	}

	usersClient := users.NewContext(dbxCfg)
	sharingClient := sharing.NewContext(dbxCfg)

	curAcct, err := usersClient.GetCurrentAccountContext(ctx)
	if err != nil {
		return nil, mapDropboxError(err)
	}

	out := []backend.RemoteDrive{{
		ID:        "",
		DriveType: "",
		Name:      "Personal",
		Owner:     dropboxAccountOwner(curAcct),
		IsDefault: true,
	}}

	seenIDs := make(map[string]struct{})
	if teamRoot, ok := curAcct.RootInfo.(*common.TeamRootInfo); ok && teamRoot != nil && strings.TrimSpace(teamRoot.RootNamespaceId) != "" {
		nsID := strings.TrimSpace(teamRoot.RootNamespaceId)
		seenIDs[nsID] = struct{}{}
		out = append(out, backend.RemoteDrive{
			ID:        nsID,
			DriveType: "dropbox_namespace",
			Name:      "Team Space",
			IsShared:  true,
		})
	}

	folders, err := listAllDropboxSharedFolders(ctx, sharingClient)
	if err != nil {
		return nil, err
	}
	for _, f := range folders {
		if f == nil {
			continue
		}
		sfID := strings.TrimSpace(f.SharedFolderId)
		if sfID == "" {
			continue
		}
		if _, dup := seenIDs[sfID]; dup {
			continue
		}
		seenIDs[sfID] = struct{}{}
		name := strings.TrimSpace(f.Name)
		if name == "" {
			name = sfID
		}
		out = append(out, backend.RemoteDrive{
			ID:        sfID,
			DriveType: "dropbox_namespace",
			Name:      name,
			WebURL:    strings.TrimSpace(f.PreviewUrl),
			Owner:     dropboxOwnersString(f.OwnerDisplayNames, f.OwnerTeam),
			ReadOnly:  isDropboxAccessReadOnly(f.AccessType),
			IsShared:  true,
		})
	}

	out = append(out, backend.RemoteDrive{
		ID:        "",
		DriveType: "shared_with_me",
		Name:      "Shared with me",
		IsShared:  true,
	})
	return out, nil
}

func listAllDropboxSharedFolders(ctx context.Context, client sharing.ContextClient) ([]*sharing.SharedFolderMetadata, error) {
	var all []*sharing.SharedFolderMetadata
	res, err := client.ListFoldersContext(ctx, sharing.NewListFoldersArgs())
	if err != nil {
		return nil, mapDropboxError(err)
	}
	for {
		all = append(all, res.Entries...)
		if res.Cursor == "" {
			break
		}
		res, err = client.ListFoldersContinueContext(ctx, sharing.NewListFoldersContinueArg(res.Cursor))
		if err != nil {
			return nil, mapDropboxError(err)
		}
	}
	return all, nil
}

func listAllDropboxReceivedFiles(ctx context.Context, client sharing.ContextClient) ([]*sharing.SharedFileMetadata, error) {
	var all []*sharing.SharedFileMetadata
	res, err := client.ListReceivedFilesContext(ctx, sharing.NewListFilesArg())
	if err != nil {
		return nil, mapDropboxError(err)
	}
	for {
		all = append(all, res.Entries...)
		if res.Cursor == "" {
			break
		}
		res, err = client.ListReceivedFilesContinueContext(ctx, sharing.NewListFilesContinueArg(res.Cursor))
		if err != nil {
			return nil, mapDropboxError(err)
		}
	}
	return all, nil
}

type dropboxSharedStore struct {
	mgr     *Manager
	account state.Account
	mapping state.Mapping
	sharing sharing.ContextClient

	mu          sync.Mutex
	hasTopIndex bool
	topItems    map[string]sharedTopItem
	topList     []backend.RemoteEntry
	childStores map[string]*Store
}

var (
	_ backend.RemoteStore    = (*dropboxSharedStore)(nil)
	_ backend.DirLister      = (*dropboxSharedStore)(nil)
	_ backend.TargetedLister = (*dropboxSharedStore)(nil)
)

func newDropboxSharedStore(
	ctx context.Context,
	mgr *Manager,
	account state.Account,
	mapping state.Mapping,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
) (*dropboxSharedStore, error) {
	fsName := sanitizeFsName(account.ID, mapping.RemoteDriveID, mapping.RemoteDriveType, mapping.RemoteRootID)
	cacheCtx := context.WithoutCancel(ctx)
	dbxCfg, err := mgr.newDropboxConfig(cacheCtx, fsName, account.CredentialKey, creds, proxyCfg)
	if err != nil {
		return nil, err
	}
	return &dropboxSharedStore{
		mgr:         mgr,
		account:     account,
		mapping:     mapping,
		sharing:     sharing.NewContext(dbxCfg),
		topItems:    make(map[string]sharedTopItem),
		childStores: make(map[string]*Store),
	}, nil
}

func (d *dropboxSharedStore) Capabilities() backend.Capabilities {
	return backend.Capabilities{
		SupportsChangeNotify: false,
		SupportsServerMove:   false,
		SupportsHash:         false,
		CaseSensitive:        false,
	}
}

func (d *dropboxSharedStore) WatchChanges(context.Context) (<-chan backend.ChangeEvent, error) {
	return nil, errors.New("rcloneadapter: remote does not support change notifications")
}

func (d *dropboxSharedStore) ListDir(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	root, err := normalizeRemoteRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}
	if root == "" {
		if _, err := d.refreshTopLevel(ctx); err != nil {
			return nil, err
		}
		d.mu.Lock()
		out := slices.Clone(d.topList)
		d.mu.Unlock()
		return out, nil
	}

	item, subRel, err := d.resolvePath(ctx, root, false)
	if err != nil {
		return nil, err
	}
	if !item.IsDir {
		return nil, fmt.Errorf("%w: %q is not a directory", backend.ErrNotFound, root)
	}
	child, err := d.childStoreFor(ctx, item)
	if err != nil {
		return nil, err
	}
	entries, err := child.ListDir(ctx, subRel)
	if err != nil {
		return nil, err
	}
	return prefixSharedEntries(item, entries), nil
}

func (d *dropboxSharedStore) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	root, err := normalizeRemoteRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}
	if root != "" {
		item, subRel, err := d.resolvePath(ctx, root, false)
		if err != nil {
			return nil, err
		}
		if !item.IsDir {
			return nil, fmt.Errorf("%w: %q is not a directory", backend.ErrNotFound, root)
		}
		child, err := d.childStoreFor(ctx, item)
		if err != nil {
			return nil, err
		}
		entries, err := child.List(ctx, subRel)
		if err != nil {
			return nil, err
		}
		return prefixSharedEntries(item, entries), nil
	}

	topItems, err := d.refreshTopLevel(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]backend.RemoteEntry, 0, len(topItems))
	seen := make(map[string]struct{}, len(topItems))
	for _, it := range topItems {
		k := pathutil.NormKey(it.Entry.RelPath)
		if _, dup := seen[k]; !dup {
			seen[k] = struct{}{}
			out = append(out, it.Entry)
		}
		if !it.IsDir {
			continue
		}
		child, err := d.childStoreFor(ctx, it)
		if err != nil {
			return nil, err
		}
		sub, err := child.List(ctx, "")
		if err != nil {
			return nil, err
		}
		for _, e := range prefixSharedEntries(it, sub) {
			ek := pathutil.NormKey(e.RelPath)
			if _, dup := seen[ek]; dup {
				continue
			}
			seen[ek] = struct{}{}
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b backend.RemoteEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out, nil
}

func (d *dropboxSharedStore) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if remoteRelPath == "" || remoteRelPath == "." {
		return backend.RemoteEntry{IsDir: true}, nil
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	_, subRel := splitTopSegment(rel)
	item, _, err := d.resolvePath(ctx, rel, subRel == "")
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if subRel == "" {
		if item.IsDir {
			return item.Entry, nil
		}
		return d.statReceivedFile(ctx, item)
	}
	if !item.IsDir {
		return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
	}
	child, err := d.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Stat(ctx, subRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (d *dropboxSharedStore) Download(ctx context.Context, remoteRelPath string, w io.Writer, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if w == nil {
		return backend.RemoteEntry{}, errors.New("rcloneadapter: download writer must not be nil")
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	item, subRel, err := d.resolvePath(ctx, rel, false)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if subRel != "" {
		if !item.IsDir {
			return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
		}
		child, err := d.childStoreFor(ctx, item)
		if err != nil {
			return backend.RemoteEntry{}, err
		}
		entry, err := child.Download(ctx, subRel, w, progress)
		if err != nil {
			return backend.RemoteEntry{}, err
		}
		return prefixSharedEntry(item, entry), nil
	}
	if item.IsDir {
		return backend.RemoteEntry{}, fmt.Errorf("%w: %q is a directory", backend.ErrNotFound, rel)
	}
	return d.downloadReceivedFile(ctx, rel, item, w, progress)
}

func (d *dropboxSharedStore) Upload(ctx context.Context, remoteRelPath string, r io.Reader, size int64, modTime time.Time, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil {
		return backend.RemoteEntry{}, errors.New("rcloneadapter: upload reader must not be nil")
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	item, subRel, err := d.resolveWritableSubpath(ctx, rel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	child, err := d.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Upload(ctx, subRel, r, size, modTime, progress)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (d *dropboxSharedStore) Move(ctx context.Context, fromRelPath, toRelPath string) (backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	fromRel, err := pathutil.NormalizeRelPath(fromRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	toRel, err := pathutil.NormalizeRelPath(toRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	fromItem, fromSub, err := d.resolveWritableSubpath(ctx, fromRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	toItem, toSub, err := d.resolveWritableSubpath(ctx, toRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if fromItem.DriveID != toItem.DriveID {
		return backend.RemoteEntry{}, fmt.Errorf("%w: cannot move across shared roots", backend.ErrPermissionDenied)
	}
	child, err := d.childStoreFor(ctx, fromItem)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Move(ctx, fromSub, toSub)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(fromItem, entry), nil
}

func (d *dropboxSharedStore) Mkdir(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	rel, err := normalizeRemoteRoot(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if rel == "" {
		return backend.RemoteEntry{}, fmt.Errorf("%w: virtual shared root is read-only", backend.ErrPermissionDenied)
	}
	item, subRel, err := d.resolveWritableSubpath(ctx, rel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	child, err := d.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Mkdir(ctx, subRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (d *dropboxSharedStore) Delete(ctx context.Context, remoteRelPath string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	rel, err := normalizeRemoteRoot(remoteRelPath)
	if err != nil {
		return err
	}
	if rel == "" {
		return fmt.Errorf("%w: virtual shared root is read-only", backend.ErrPermissionDenied)
	}
	item, subRel, err := d.resolveWritableSubpath(ctx, rel)
	if err != nil {
		return err
	}
	child, err := d.childStoreFor(ctx, item)
	if err != nil {
		return err
	}
	return child.Delete(ctx, subRel)
}

func (d *dropboxSharedStore) resolveWritableSubpath(ctx context.Context, rel string) (sharedTopItem, string, error) {
	_, sub := splitTopSegment(rel)
	if sub == "" {
		return sharedTopItem{}, "", fmt.Errorf("%w: virtual shared root is read-only", backend.ErrPermissionDenied)
	}
	item, subRel, err := d.resolvePath(ctx, rel, false)
	if err != nil {
		if errors.Is(err, backend.ErrNotFound) {
			return sharedTopItem{}, "", fmt.Errorf("%w: virtual shared root is read-only", backend.ErrPermissionDenied)
		}
		return sharedTopItem{}, "", err
	}
	if !item.IsDir || item.Entry.ReadOnly {
		return sharedTopItem{}, "", fmt.Errorf("%w: target shared folder is read-only", backend.ErrPermissionDenied)
	}
	return item, subRel, nil
}

// ListTargets fetches only the requested include paths and their ancestor directories
// without traversing unselected shared folders.
func (d *dropboxSharedStore) ListTargets(ctx context.Context, remoteRoot string, includePaths []string) ([]backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	targets := pruneIncludePaths(includePaths, true)
	if len(targets) == 0 {
		return nil, nil
	}
	if _, err := d.refreshTopLevel(ctx); err != nil {
		return nil, err
	}
	view := &dropboxSnapshotTargetStore{store: d}
	return listTargetsGeneric(ctx, view, remoteRoot, targets, true)
}

type dropboxSnapshotTargetStore struct {
	store *dropboxSharedStore
}

func (v *dropboxSnapshotTargetStore) Capabilities() backend.Capabilities {
	return v.store.Capabilities()
}

func (v *dropboxSnapshotTargetStore) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	root, err := normalizeRemoteRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}
	if root == "" {
		return v.store.List(ctx, "")
	}
	item, subRel, err := v.store.lookupCachedTop(root)
	if err != nil {
		return nil, err
	}
	if !item.IsDir {
		return nil, fmt.Errorf("%w: %q is not a directory", backend.ErrNotFound, root)
	}
	child, err := v.store.childStoreFor(ctx, item)
	if err != nil {
		return nil, err
	}
	entries, err := child.List(ctx, subRel)
	if err != nil {
		return nil, err
	}
	return prefixSharedEntries(item, entries), nil
}

func (v *dropboxSnapshotTargetStore) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
	if remoteRelPath == "" || remoteRelPath == "." {
		return backend.RemoteEntry{IsDir: true}, nil
	}
	rel, err := pathutil.NormalizeRelPath(remoteRelPath)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	item, subRel, err := v.store.lookupCachedTop(rel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if subRel == "" {
		if item.IsDir {
			return item.Entry, nil
		}
		return v.store.statReceivedFile(ctx, item)
	}
	if !item.IsDir {
		return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
	}
	child, err := v.store.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Stat(ctx, subRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (v *dropboxSnapshotTargetStore) Upload(context.Context, string, io.Reader, int64, time.Time, backend.ProgressFunc) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *dropboxSnapshotTargetStore) Download(context.Context, string, io.Writer, backend.ProgressFunc) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *dropboxSnapshotTargetStore) Move(context.Context, string, string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *dropboxSnapshotTargetStore) Mkdir(context.Context, string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *dropboxSnapshotTargetStore) Delete(context.Context, string) error {
	return backend.ErrPermissionDenied
}
func (v *dropboxSnapshotTargetStore) WatchChanges(context.Context) (<-chan backend.ChangeEvent, error) {
	return nil, errors.New("rcloneadapter: remote does not support change notifications")
}

func (d *dropboxSharedStore) refreshTopLevel(ctx context.Context) ([]sharedTopItem, error) {
	folders, err := listAllDropboxSharedFolders(ctx, d.sharing)
	if err != nil {
		return nil, err
	}
	receivedFiles, err := listAllDropboxReceivedFiles(ctx, d.sharing)
	if err != nil {
		return nil, err
	}

	items := make([]sharedTopItem, 0, len(folders)+len(receivedFiles))
	seenFolders := make(map[string]struct{}, len(folders))
	for _, f := range folders {
		if f == nil {
			continue
		}
		sfID := strings.TrimSpace(f.SharedFolderId)
		if sfID == "" {
			continue
		}
		if _, dup := seenFolders[sfID]; dup {
			continue
		}
		seenFolders[sfID] = struct{}{}

		var modTime time.Time
		if !time.Time(f.TimeInvited).IsZero() {
			modTime = time.Time(f.TimeInvited).UTC()
		}
		readOnly := isDropboxAccessReadOnly(f.AccessType)
		owner := dropboxOwnersString(f.OwnerDisplayNames, f.OwnerTeam)
		entry := backend.RemoteEntry{
			RelPath:   f.Name,
			NormKey:   pathutil.NormKey(f.Name),
			RemoteID:  sfID,
			IsDir:     true,
			ModTime:   modTime,
			ReadOnly:  readOnly,
			Owner:     owner,
			DriveID:   sfID,
			DriveType: "dropbox_namespace",
			RootID:    "",
		}
		items = append(items, sharedTopItem{
			RawName:   f.Name,
			RemoteID:  sfID,
			IsDir:     true,
			Entry:     entry,
			DriveID:   sfID,
			DriveType: "dropbox_namespace",
			TargetID:  sfID,
		})
	}

	for _, rf := range receivedFiles {
		if rf == nil {
			continue
		}
		previewURL := strings.TrimSpace(rf.PreviewUrl)
		if previewURL == "" {
			continue
		}
		var modTime time.Time
		if rf.TimeInvited != nil && !time.Time(*rf.TimeInvited).IsZero() {
			modTime = time.Time(*rf.TimeInvited).UTC()
		}
		disambigID := strings.TrimSpace(rf.Id)
		if disambigID == "" {
			disambigID = previewURL
		}
		entry := backend.RemoteEntry{
			RelPath:  rf.Name,
			NormKey:  pathutil.NormKey(rf.Name),
			RemoteID: strings.TrimSpace(rf.Id),
			IsDir:    false,
			Size:     -1,
			ModTime:  modTime,
			ReadOnly: isDropboxAccessReadOnly(rf.AccessType),
			Owner:    dropboxOwnersString(rf.OwnerDisplayNames, rf.OwnerTeam),
		}
		items = append(items, sharedTopItem{
			RawName:    rf.Name,
			RemoteID:   disambigID,
			IsDir:      false,
			Entry:      entry,
			PreviewURL: previewURL,
		})
	}

	disambiguated := disambiguateTopLevelNames(items)
	topMap := make(map[string]sharedTopItem, len(disambiguated))
	topList := make([]backend.RemoteEntry, 0, len(disambiguated))
	for _, it := range disambiguated {
		topMap[pathutil.NormKey(it.VirtualName)] = it
		topList = append(topList, it.Entry)
	}

	d.mu.Lock()
	d.hasTopIndex = true
	d.topItems = topMap
	d.topList = topList
	d.mu.Unlock()

	return disambiguated, nil
}

func (d *dropboxSharedStore) resolvePath(ctx context.Context, normRel string, forceRefresh bool) (sharedTopItem, string, error) {
	if forceRefresh {
		if _, err := d.refreshTopLevel(ctx); err != nil {
			return sharedTopItem{}, "", err
		}
		return d.lookupCachedTop(normRel)
	}

	d.mu.Lock()
	hasIndex := d.hasTopIndex
	d.mu.Unlock()
	if !hasIndex {
		if _, err := d.refreshTopLevel(ctx); err != nil {
			return sharedTopItem{}, "", err
		}
	}

	item, subRel, err := d.lookupCachedTop(normRel)
	if err == nil {
		return item, subRel, nil
	}
	if !errors.Is(err, backend.ErrNotFound) {
		return sharedTopItem{}, "", err
	}

	if _, rErr := d.refreshTopLevel(ctx); rErr != nil {
		return sharedTopItem{}, "", rErr
	}
	return d.lookupCachedTop(normRel)
}

func (d *dropboxSharedStore) lookupCachedTop(normRel string) (sharedTopItem, string, error) {
	topName, subRel := splitTopSegment(normRel)
	topKey := pathutil.NormKey(topName)

	d.mu.Lock()
	item, ok := d.topItems[topKey]
	d.mu.Unlock()
	if !ok {
		return sharedTopItem{}, "", fmt.Errorf("%w: %q", backend.ErrNotFound, normRel)
	}
	return item, subRel, nil
}

func (d *dropboxSharedStore) childStoreFor(ctx context.Context, item sharedTopItem) (*Store, error) {
	d.mu.Lock()
	if existing, ok := d.childStores[item.DriveID]; ok {
		d.mu.Unlock()
		return existing, nil
	}
	d.mu.Unlock()

	creds, err := d.mgr.credentials.Get(d.account.CredentialKey)
	if err != nil {
		return nil, fmt.Errorf("rcloneadapter: load credentials for account %q: %w", d.account.ID, err)
	}
	proxyCfg := ProxyConfigFromCredentials(creds)
	proxyURL, err := BuildProxyURL(proxyCfg)
	if err != nil {
		return nil, err
	}

	// Shared folders use non-destructive root_namespace; shared_files is NEVER enabled.
	built, err := d.mgr.buildRcloneStore(ctx, "dropbox", d.account, item.DriveID, "dropbox_namespace", "", creds, proxyCfg, proxyURL, nil)
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()
	if existing, ok := d.childStores[item.DriveID]; ok {
		return existing, nil
	}
	d.childStores[item.DriveID] = built
	return built, nil
}

func fileLinkModTime(flm *sharing.FileLinkMetadata, fallback time.Time) time.Time {
	if flm != nil {
		if t := time.Time(flm.ServerModified); !t.IsZero() {
			return t.UTC()
		}
		if t := time.Time(flm.ClientModified); !t.IsZero() {
			return t.UTC()
		}
	}
	return fallback
}

func fileLinkEntry(item sharedTopItem, flm *sharing.FileLinkMetadata) backend.RemoteEntry {
	entry := item.Entry
	entry.RelPath = item.VirtualName
	entry.NormKey = pathutil.NormKey(item.VirtualName)
	if flm == nil {
		entry.Size = -1
		return entry
	}
	if strings.TrimSpace(flm.Id) != "" {
		entry.RemoteID = strings.TrimSpace(flm.Id)
	}
	entry.Size = int64(flm.Size)
	entry.ModTime = fileLinkModTime(flm, entry.ModTime)
	if rev := strings.TrimSpace(flm.Rev); rev != "" {
		entry.ETag = "rev:" + rev
	} else {
		entry.ETag = fmt.Sprintf("sz%d-mt%d", entry.Size, entry.ModTime.UTC().UnixNano())
	}
	return entry
}

func (d *dropboxSharedStore) statReceivedFile(ctx context.Context, item sharedTopItem) (backend.RemoteEntry, error) {
	res, err := d.sharing.GetSharedLinkMetadataContext(ctx, &sharing.GetSharedLinkMetadataArg{
		Url: item.PreviewURL,
	})
	if err != nil {
		if isSharedLinkMetaUnavailableError(err) {
			fallback := item.Entry
			fallback.Size = -1
			return fallback, nil
		}
		return backend.RemoteEntry{}, mapDropboxError(err)
	}
	switch meta := res.(type) {
	case *sharing.FileLinkMetadata:
		return fileLinkEntry(item, meta), nil
	case *sharing.FolderLinkMetadata:
		return backend.RemoteEntry{}, fmt.Errorf("%w: %q is a folder", backend.ErrNotFound, item.VirtualName)
	default:
		fallback := item.Entry
		fallback.Size = -1
		return fallback, nil
	}
}

func (d *dropboxSharedStore) downloadReceivedFile(
	ctx context.Context,
	rel string,
	item sharedTopItem,
	w io.Writer,
	progress backend.ProgressFunc,
) (backend.RemoteEntry, error) {
	tmpFile, err := os.CreateTemp("", "insync-dbx-dl-*")
	if err != nil {
		return backend.RemoteEntry{}, fmt.Errorf("rcloneadapter: create temp file for dropbox download: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
	}()

	var (
		finalEntry  backend.RemoteEntry
		maxReported int64
		retries     int
	)
	for {
		if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
			return backend.RemoteEntry{}, err
		}
		if err := tmpFile.Truncate(0); err != nil {
			return backend.RemoteEntry{}, err
		}

		res, content, err := d.sharing.GetSharedLinkFileContext(ctx, &sharing.GetSharedLinkMetadataArg{
			Url: item.PreviewURL,
		})
		if err != nil {
			mapped := mapDropboxError(err)
			if errors.Is(mapped, backend.ErrTransient) && ctx.Err() == nil && retries < maxRangeResumes {
				retries++
				continue
			}
			return backend.RemoteEntry{}, mapped
		}

		var flm *sharing.FileLinkMetadata
		switch meta := res.(type) {
		case *sharing.FileLinkMetadata:
			flm = meta
		case *sharing.FolderLinkMetadata:
			_ = content.Close()
			return backend.RemoteEntry{}, fmt.Errorf("%w: %q is a folder", backend.ErrNotFound, rel)
		}

		expectedSize := int64(-1)
		if flm != nil {
			expectedSize = int64(flm.Size)
		}

		var attemptWritten int64
		attemptWriter := &monotonicProgressWriter{
			w: tmpFile,
			onWrite: func(n int64) {
				attemptWritten += n
				if progress != nil && attemptWritten > maxReported {
					maxReported = attemptWritten
					progress(maxReported, expectedSize)
				}
			},
		}

		_, copyErr := io.Copy(attemptWriter, content)
		closeErr := content.Close()
		if copyErr != nil {
			mapped := mapDropboxError(copyErr)
			if errors.Is(mapped, backend.ErrTransient) && ctx.Err() == nil && retries < maxRangeResumes {
				retries++
				continue
			}
			return backend.RemoteEntry{}, mapped
		}
		if closeErr != nil {
			mapped := mapDropboxError(closeErr)
			if errors.Is(mapped, backend.ErrTransient) && ctx.Err() == nil && retries < maxRangeResumes {
				retries++
				continue
			}
			return backend.RemoteEntry{}, mapped
		}
		if expectedSize >= 0 && attemptWritten != expectedSize {
			shortErr := fmt.Errorf("%w: short download for %q: got %d, want %d", backend.ErrTransient, rel, attemptWritten, expectedSize)
			if ctx.Err() == nil && retries < maxRangeResumes {
				retries++
				continue
			}
			return backend.RemoteEntry{}, shortErr
		}

		finalEntry = fileLinkEntry(item, flm)
		if finalEntry.Size < 0 {
			finalEntry.Size = attemptWritten
		}
		break
	}

	if _, err := tmpFile.Seek(0, io.SeekStart); err != nil {
		return backend.RemoteEntry{}, err
	}
	if _, err := io.Copy(w, tmpFile); err != nil {
		return backend.RemoteEntry{}, err
	}
	if finalEntry.Size == 0 && progress != nil {
		progress(0, 0)
	}
	return finalEntry, nil
}

type monotonicProgressWriter struct {
	w       io.Writer
	onWrite func(n int64)
}

func (m *monotonicProgressWriter) Write(p []byte) (int, error) {
	n, err := m.w.Write(p)
	if n > 0 && m.onWrite != nil {
		m.onWrite(int64(n))
	}
	return n, err
}
