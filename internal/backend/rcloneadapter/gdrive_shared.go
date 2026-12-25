package rcloneadapter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"insync-alt/internal/backend"
	"insync-alt/internal/backend/credentials"
	"insync-alt/internal/pathutil"
	"insync-alt/internal/state"

	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

const (
	gdriveFolderMIME    = "application/vnd.google-apps.folder"
	gdriveShortcutMIME  = "application/vnd.google-apps.shortcut"
	gdriveAppMIMEPrefix = "application/vnd.google-apps."
	gdriveFileFields    = "id,name,mimeType,size,md5Checksum,sha256Checksum,modifiedTime,resourceKey,owners(displayName,emailAddress),capabilities(canEdit),shortcutDetails(targetId,targetMimeType,targetResourceKey),trashed"
)

func (m *Manager) newGDriveService(
	ctx context.Context,
	fsName string,
	credKey string,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
) (*drive.Service, *http.Client, error) {
	httpClient, err := m.oauthHTTPClient(ctx, fsName, credKey, "drive", creds, proxyCfg, nil, m.gdriveHTTPClient)
	if err != nil {
		return nil, nil, err
	}
	opts := []option.ClientOption{option.WithHTTPClient(httpClient)}
	if m.gdriveBaseURL != nil {
		if base := strings.TrimSpace(m.gdriveBaseURL()); base != "" {
			opts = append(opts, option.WithEndpoint(strings.TrimRight(base, "/")+"/"))
		}
	}
	svc, err := drive.NewService(ctx, opts...)
	if err != nil {
		return nil, nil, fmt.Errorf("rcloneadapter: create google drive client: %w", err)
	}
	return svc, httpClient, nil
}

func (m *Manager) listGDriveDrives(
	ctx context.Context,
	account state.Account,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
) ([]backend.RemoteDrive, error) {
	svc, _, err := m.newGDriveService(ctx, sanitizeFsName(account.ID, "discover"), account.CredentialKey, creds, proxyCfg)
	if err != nil {
		return nil, err
	}

	out := []backend.RemoteDrive{{
		ID:        "",
		DriveType: "",
		Name:      "My Drive",
		IsDefault: true,
	}}

	pageToken := ""
	for {
		call := svc.Drives.List().
			PageSize(100).
			Fields("nextPageToken,drives(id,name,capabilities(canEdit,canAddChildren))").
			Context(ctx)
		if pageToken != "" {
			call = call.PageToken(pageToken)
		}
		resp, err := call.Do()
		if err != nil {
			return nil, mapError(err)
		}
		for _, d := range resp.Drives {
			if d == nil || d.Id == "" {
				continue
			}
			readOnly := d.Capabilities != nil && !d.Capabilities.CanEdit && !d.Capabilities.CanAddChildren
			out = append(out, backend.RemoteDrive{
				ID:        d.Id,
				DriveType: "team_drive",
				Name:      d.Name,
				ReadOnly:  readOnly,
				IsShared:  true,
			})
		}
		if resp.NextPageToken == "" {
			break
		}
		pageToken = resp.NextPageToken
	}

	out = append(out, backend.RemoteDrive{
		ID:        "",
		DriveType: "shared_with_me",
		Name:      "Shared with me",
		IsShared:  true,
	})
	return out, nil
}

func (m *Manager) buildSharedWithMeStore(
	ctx context.Context,
	rcloneName string,
	account state.Account,
	mapping state.Mapping,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
) (backend.RemoteStore, error) {
	switch rcloneName {
	case "drive":
		return newGDriveSharedStore(context.WithoutCancel(ctx), m, account, mapping, creds, proxyCfg)
	default:
		return nil, fmt.Errorf("rcloneadapter: shared_with_me store for provider %q is not implemented", account.Provider)
	}
}

type gdriveSharedStore struct {
	mgr        *Manager
	account    state.Account
	mapping    state.Mapping
	httpClient *http.Client
	svc        *drive.Service

	mu          sync.Mutex
	hasTopIndex bool
	topItems    map[string]sharedTopItem
	topList     []backend.RemoteEntry
	childStores map[string]*Store
}

var (
	_ backend.RemoteStore    = (*gdriveSharedStore)(nil)
	_ backend.DirLister      = (*gdriveSharedStore)(nil)
	_ backend.TargetedLister = (*gdriveSharedStore)(nil)
)

func newGDriveSharedStore(
	ctx context.Context,
	mgr *Manager,
	account state.Account,
	mapping state.Mapping,
	creds credentials.Credentials,
	proxyCfg ProxyConfig,
) (*gdriveSharedStore, error) {
	fsName := sanitizeFsName(account.ID, mapping.RemoteDriveID, mapping.RemoteDriveType, mapping.RemoteRootID)
	cacheCtx := context.WithoutCancel(ctx)
	svc, httpClient, err := mgr.newGDriveService(cacheCtx, fsName, account.CredentialKey, creds, proxyCfg)
	if err != nil {
		return nil, err
	}
	return &gdriveSharedStore{
		mgr:         mgr,
		account:     account,
		mapping:     mapping,
		httpClient:  httpClient,
		svc:         svc,
		topItems:    make(map[string]sharedTopItem),
		childStores: make(map[string]*Store),
	}, nil
}

func (g *gdriveSharedStore) Capabilities() backend.Capabilities {
	return backend.Capabilities{
		SupportsChangeNotify: false,
		SupportsServerMove:   false,
		SupportsHash:         true,
		CaseSensitive:        true,
	}
}

func (g *gdriveSharedStore) WatchChanges(context.Context) (<-chan backend.ChangeEvent, error) {
	return nil, errors.New("rcloneadapter: remote does not support change notifications")
}

func (g *gdriveSharedStore) ListDir(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	root, err := normalizeRemoteRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}
	if root == "" {
		if _, err := g.refreshTopLevel(ctx); err != nil {
			return nil, err
		}
		g.mu.Lock()
		out := slices.Clone(g.topList)
		g.mu.Unlock()
		return out, nil
	}

	item, subRel, err := g.resolvePath(ctx, root, false)
	if err != nil {
		return nil, err
	}
	if !item.IsDir {
		return nil, fmt.Errorf("%w: %q is not a directory", backend.ErrNotFound, root)
	}
	child, err := g.childStoreFor(ctx, item)
	if err != nil {
		return nil, err
	}
	entries, err := child.ListDir(ctx, subRel)
	if err != nil {
		return nil, err
	}
	return prefixSharedEntries(item, entries), nil
}

func (g *gdriveSharedStore) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	root, err := normalizeRemoteRoot(remoteRelRoot)
	if err != nil {
		return nil, err
	}
	if root != "" {
		item, subRel, err := g.resolvePath(ctx, root, false)
		if err != nil {
			return nil, err
		}
		if !item.IsDir {
			return nil, fmt.Errorf("%w: %q is not a directory", backend.ErrNotFound, root)
		}
		child, err := g.childStoreFor(ctx, item)
		if err != nil {
			return nil, err
		}
		entries, err := child.List(ctx, subRel)
		if err != nil {
			return nil, err
		}
		return prefixSharedEntries(item, entries), nil
	}

	topItems, err := g.refreshTopLevel(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]backend.RemoteEntry, 0, len(topItems))
	seen := make(map[string]struct{}, len(topItems))
	for _, it := range topItems {
		if _, dup := seen[it.Entry.RelPath]; !dup {
			seen[it.Entry.RelPath] = struct{}{}
			out = append(out, it.Entry)
		}
		if !it.IsDir {
			continue
		}
		child, err := g.childStoreFor(ctx, it)
		if err != nil {
			return nil, err
		}
		sub, err := child.List(ctx, "")
		if err != nil {
			return nil, err
		}
		for _, e := range prefixSharedEntries(it, sub) {
			if _, dup := seen[e.RelPath]; dup {
				continue
			}
			seen[e.RelPath] = struct{}{}
			out = append(out, e)
		}
	}
	slices.SortFunc(out, func(a, b backend.RemoteEntry) int {
		return strings.Compare(a.RelPath, b.RelPath)
	})
	return out, nil
}

func (g *gdriveSharedStore) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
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
	item, _, err := g.resolvePath(ctx, rel, subRel == "")
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if subRel == "" {
		return item.Entry, nil
	}
	if !item.IsDir {
		return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
	}
	child, err := g.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Stat(ctx, subRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (g *gdriveSharedStore) Download(ctx context.Context, remoteRelPath string, w io.Writer, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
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
	item, subRel, err := g.resolvePath(ctx, rel, false)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if subRel != "" {
		if !item.IsDir {
			return backend.RemoteEntry{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
		}
		child, err := g.childStoreFor(ctx, item)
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

	return downloadWithRangeResume(ctx, rel, w, progress, rangeDownloadOps{
		Stat: func(ctx context.Context) (rangeDownloadMeta, error) {
			f, err := g.getDriveFileByID(ctx, item.TargetID, item.ResourceKey)
			if err != nil {
				return rangeDownloadMeta{}, err
			}
			if f.Trashed || isGoogleNativeNonFolder(f.MimeType) {
				return rangeDownloadMeta{}, fmt.Errorf("%w: %q", backend.ErrNotFound, rel)
			}
			entry := driveFileToRemoteEntry(f, item.VirtualName, f.Id, false)
			return rangeDownloadMeta{
				Size:    entry.Size,
				ModTime: entry.ModTime,
				Entry:   entry,
			}, nil
		},
		Open: func(ctx context.Context, startOffset, totalSize int64) (io.ReadCloser, error) {
			return g.openMediaStream(ctx, item.TargetID, item.ResourceKey, startOffset, totalSize)
		},
	})
}

func (g *gdriveSharedStore) Upload(ctx context.Context, remoteRelPath string, r io.Reader, size int64, modTime time.Time, progress backend.ProgressFunc) (backend.RemoteEntry, error) {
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
	item, subRel, err := g.resolveWritableSubpath(ctx, rel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	child, err := g.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Upload(ctx, subRel, r, size, modTime, progress)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (g *gdriveSharedStore) Move(ctx context.Context, fromRelPath, toRelPath string) (backend.RemoteEntry, error) {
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
	fromItem, fromSub, err := g.resolveWritableSubpath(ctx, fromRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	toItem, toSub, err := g.resolveWritableSubpath(ctx, toRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	if fromItem.TargetID != toItem.TargetID {
		return backend.RemoteEntry{}, fmt.Errorf("%w: cannot move across shared roots", backend.ErrPermissionDenied)
	}
	child, err := g.childStoreFor(ctx, fromItem)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Move(ctx, fromSub, toSub)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(fromItem, entry), nil
}

func (g *gdriveSharedStore) Mkdir(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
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
	item, subRel, err := g.resolveWritableSubpath(ctx, rel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	child, err := g.childStoreFor(ctx, item)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	entry, err := child.Mkdir(ctx, subRel)
	if err != nil {
		return backend.RemoteEntry{}, err
	}
	return prefixSharedEntry(item, entry), nil
}

func (g *gdriveSharedStore) Delete(ctx context.Context, remoteRelPath string) error {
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
	item, subRel, err := g.resolveWritableSubpath(ctx, rel)
	if err != nil {
		return err
	}
	child, err := g.childStoreFor(ctx, item)
	if err != nil {
		return err
	}
	return child.Delete(ctx, subRel)
}

func (g *gdriveSharedStore) resolveWritableSubpath(ctx context.Context, rel string) (sharedTopItem, string, error) {
	_, sub := splitTopSegment(rel)
	if sub == "" {
		return sharedTopItem{}, "", fmt.Errorf("%w: virtual shared root is read-only", backend.ErrPermissionDenied)
	}
	item, subRel, err := g.resolvePath(ctx, rel, false)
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
// without scanning unselected shared folders.
func (g *gdriveSharedStore) ListTargets(ctx context.Context, remoteRoot string, includePaths []string) ([]backend.RemoteEntry, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	targets := pruneIncludePaths(includePaths, false)
	if len(targets) == 0 {
		return nil, nil
	}
	if _, err := g.refreshTopLevel(ctx); err != nil {
		return nil, err
	}
	view := &gdriveSnapshotTargetStore{store: g}
	return listTargetsGeneric(ctx, view, remoteRoot, targets, false)
}

type gdriveSnapshotTargetStore struct {
	store *gdriveSharedStore
}

func (v *gdriveSnapshotTargetStore) Capabilities() backend.Capabilities {
	return v.store.Capabilities()
}

func (v *gdriveSnapshotTargetStore) List(ctx context.Context, remoteRelRoot string) ([]backend.RemoteEntry, error) {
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

func (v *gdriveSnapshotTargetStore) Stat(ctx context.Context, remoteRelPath string) (backend.RemoteEntry, error) {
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
		return item.Entry, nil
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

func (v *gdriveSnapshotTargetStore) Upload(context.Context, string, io.Reader, int64, time.Time, backend.ProgressFunc) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *gdriveSnapshotTargetStore) Download(context.Context, string, io.Writer, backend.ProgressFunc) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *gdriveSnapshotTargetStore) Move(context.Context, string, string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *gdriveSnapshotTargetStore) Mkdir(context.Context, string) (backend.RemoteEntry, error) {
	return backend.RemoteEntry{}, backend.ErrPermissionDenied
}
func (v *gdriveSnapshotTargetStore) Delete(context.Context, string) error {
	return backend.ErrPermissionDenied
}
func (v *gdriveSnapshotTargetStore) WatchChanges(context.Context) (<-chan backend.ChangeEvent, error) {
	return nil, errors.New("rcloneadapter: remote does not support change notifications")
}

func (g *gdriveSharedStore) refreshTopLevel(ctx context.Context) ([]sharedTopItem, error) {
	var raw []*drive.File
	pageToken := ""
	for {
		call := g.svc.Files.List().
			Q("sharedWithMe=true and trashed=false").
			SupportsAllDrives(true).
			IncludeItemsFromAllDrives(true).
			PageSize(1000).
			Fields("nextPageToken,files(" + gdriveFileFields + ")").
			Context(ctx)
		if pageToken != "" {
			call = call.PageToken(pageToken)
		}
		resp, err := call.Do()
		if err != nil {
			return nil, mapError(err)
		}
		raw = append(raw, resp.Files...)
		if resp.NextPageToken == "" {
			break
		}
		pageToken = resp.NextPageToken
	}

	items := make([]sharedTopItem, 0, len(raw))
	for _, f := range raw {
		if f == nil || f.Trashed {
			continue
		}
		displayName := f.Name
		resolved := f
		targetID := f.Id
		resourceKey := f.ResourceKey

		if f.MimeType == gdriveShortcutMIME {
			if f.ShortcutDetails == nil || f.ShortcutDetails.TargetId == "" {
				continue
			}
			if isGoogleNativeNonFolder(f.ShortcutDetails.TargetMimeType) {
				continue
			}
			targetID = f.ShortcutDetails.TargetId
			targetRK := f.ShortcutDetails.TargetResourceKey
			target, err := g.getDriveFileByID(ctx, targetID, targetRK)
			if err != nil {
				if errors.Is(err, backend.ErrNotFound) || errors.Is(err, backend.ErrPermissionDenied) {
					// Skip dangling or unreadable shortcuts cleanly.
					continue
				}
				return nil, err
			}
			if target.Trashed {
				continue
			}
			resolved = target
			if displayName == "" {
				displayName = target.Name
			}
			if target.ResourceKey != "" {
				resourceKey = target.ResourceKey
			} else {
				resourceKey = targetRK
			}
		}

		if isGoogleNativeNonFolder(resolved.MimeType) {
			continue
		}

		isDir := resolved.MimeType == gdriveFolderMIME
		entry := driveFileToRemoteEntry(resolved, displayName, targetID, isDir)
		disambigID := targetID
		if disambigID == "" {
			disambigID = f.Id
		}
		items = append(items, sharedTopItem{
			RawName:     displayName,
			RemoteID:    disambigID,
			IsDir:       isDir,
			Entry:       entry,
			DriveType:   entry.DriveType,
			TargetID:    targetID,
			ResourceKey: resourceKey,
		})
	}

	disambiguated := disambiguateTopLevelNames(items)
	topMap := make(map[string]sharedTopItem, len(disambiguated))
	topList := make([]backend.RemoteEntry, 0, len(disambiguated))
	for _, it := range disambiguated {
		topMap[pathutil.NormKey(it.VirtualName)] = it
		topList = append(topList, it.Entry)
	}

	g.mu.Lock()
	g.hasTopIndex = true
	g.topItems = topMap
	g.topList = topList
	g.mu.Unlock()

	return disambiguated, nil
}

func (g *gdriveSharedStore) resolvePath(ctx context.Context, normRel string, forceRefresh bool) (sharedTopItem, string, error) {
	if forceRefresh {
		if _, err := g.refreshTopLevel(ctx); err != nil {
			return sharedTopItem{}, "", err
		}
		return g.lookupCachedTop(normRel)
	}

	g.mu.Lock()
	hasIndex := g.hasTopIndex
	g.mu.Unlock()
	if !hasIndex {
		if _, err := g.refreshTopLevel(ctx); err != nil {
			return sharedTopItem{}, "", err
		}
	}

	item, subRel, err := g.lookupCachedTop(normRel)
	if err == nil {
		return item, subRel, nil
	}
	if !errors.Is(err, backend.ErrNotFound) {
		return sharedTopItem{}, "", err
	}

	if _, rErr := g.refreshTopLevel(ctx); rErr != nil {
		return sharedTopItem{}, "", rErr
	}
	return g.lookupCachedTop(normRel)
}

func (g *gdriveSharedStore) lookupCachedTop(normRel string) (sharedTopItem, string, error) {
	topName, subRel := splitTopSegment(normRel)
	topKey := pathutil.NormKey(topName)

	g.mu.Lock()
	item, ok := g.topItems[topKey]
	g.mu.Unlock()
	if !ok || item.VirtualName != topName {
		return sharedTopItem{}, "", fmt.Errorf("%w: %q", backend.ErrNotFound, normRel)
	}
	return item, subRel, nil
}

func (g *gdriveSharedStore) childStoreFor(ctx context.Context, item sharedTopItem) (*Store, error) {
	g.mu.Lock()
	if existing, ok := g.childStores[item.TargetID]; ok {
		g.mu.Unlock()
		return existing, nil
	}
	g.mu.Unlock()

	creds, err := g.mgr.credentials.Get(g.account.CredentialKey)
	if err != nil {
		return nil, fmt.Errorf("rcloneadapter: load credentials for account %q: %w", g.account.ID, err)
	}
	proxyCfg := ProxyConfigFromCredentials(creds)
	proxyURL, err := BuildProxyURL(proxyCfg)
	if err != nil {
		return nil, err
	}

	extra := map[string]string{
		"shared_with_me": "false",
	}
	if item.ResourceKey != "" {
		extra["resource_key"] = item.ResourceKey
	}

	built, err := g.mgr.buildRcloneStore(ctx, "drive", g.account, "", "shared_folder", item.TargetID, creds, proxyCfg, proxyURL, extra)
	if err != nil {
		return nil, err
	}

	g.mu.Lock()
	defer g.mu.Unlock()
	if existing, ok := g.childStores[item.TargetID]; ok {
		return existing, nil
	}
	g.childStores[item.TargetID] = built
	return built, nil
}

func (g *gdriveSharedStore) getDriveFileByID(ctx context.Context, fileID, resourceKey string) (*drive.File, error) {
	call := g.svc.Files.Get(fileID).
		SupportsAllDrives(true).
		Fields(gdriveFileFields).
		Context(ctx)
	if resourceKey != "" {
		call.Header().Set("X-Goog-Drive-Resource-Keys", fmt.Sprintf("%s/%s", fileID, resourceKey))
	}
	f, err := call.Do()
	if err != nil {
		return nil, mapError(err)
	}
	return f, nil
}

func (g *gdriveSharedStore) openMediaStream(ctx context.Context, fileID, resourceKey string, startOffset, totalSize int64) (io.ReadCloser, error) {
	base := strings.TrimRight(g.svc.BasePath, "/")
	mediaURL := fmt.Sprintf("%s/files/%s?alt=media&supportsAllDrives=true", base, url.PathEscape(fileID))

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, mediaURL, nil)
	if err != nil {
		return nil, fmt.Errorf("rcloneadapter: build google drive download request: %w", err)
	}
	if resourceKey != "" {
		req.Header.Set("X-Goog-Drive-Resource-Keys", fmt.Sprintf("%s/%s", fileID, resourceKey))
	}
	if startOffset > 0 {
		if totalSize > startOffset {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", startOffset, totalSize-1))
		} else {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", startOffset))
		}
	}

	resp, err := g.httpClient.Do(req)
	if err != nil {
		return nil, mapError(err)
	}

	if startOffset > 0 && resp.StatusCode == http.StatusOK {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("%w: remote ignored Range request with status %s", backend.ErrTransient, resp.Status)
	}
	if err := googleapi.CheckResponse(resp); err != nil {
		_ = resp.Body.Close()
		return nil, mapError(err)
	}
	return resp.Body, nil
}

func splitTopSegment(normRel string) (top string, sub string) {
	if idx := strings.IndexByte(normRel, '/'); idx >= 0 {
		return normRel[:idx], normRel[idx+1:]
	}
	return normRel, ""
}

func prefixSharedEntry(top sharedTopItem, e backend.RemoteEntry) backend.RemoteEntry {
	if e.RelPath == "" {
		e.RelPath = top.VirtualName
	} else {
		e.RelPath = top.VirtualName + "/" + e.RelPath
	}
	e.NormKey = pathutil.NormKey(e.RelPath)
	if top.Entry.ReadOnly {
		e.ReadOnly = true
	}
	return e
}

func prefixSharedEntries(top sharedTopItem, entries []backend.RemoteEntry) []backend.RemoteEntry {
	out := make([]backend.RemoteEntry, len(entries))
	for i, e := range entries {
		out[i] = prefixSharedEntry(top, e)
	}
	return out
}

func isGoogleNativeNonFolder(mimeType string) bool {
	return strings.HasPrefix(mimeType, gdriveAppMIMEPrefix) && mimeType != gdriveFolderMIME
}

func driveFileOwner(f *drive.File) string {
	if f == nil {
		return ""
	}
	for _, o := range f.Owners {
		if o == nil {
			continue
		}
		if name := strings.TrimSpace(o.DisplayName); name != "" {
			return name
		}
		if email := strings.TrimSpace(o.EmailAddress); email != "" {
			return email
		}
	}
	return ""
}

func driveFileToRemoteEntry(f *drive.File, relPath, remoteID string, isDir bool) backend.RemoteEntry {
	var modTime time.Time
	if f.ModifiedTime != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, f.ModifiedTime); err == nil {
			modTime = parsed.UTC()
		}
	}
	readOnly := f.Capabilities != nil && !f.Capabilities.CanEdit
	entry := backend.RemoteEntry{
		RelPath:  relPath,
		NormKey:  pathutil.NormKey(relPath),
		RemoteID: remoteID,
		IsDir:    isDir,
		ModTime:  modTime,
		ReadOnly: readOnly,
		Owner:    driveFileOwner(f),
	}
	if isDir {
		entry.DriveType = "shared_folder"
		entry.RootID = remoteID
		return entry
	}
	entry.Size = f.Size
	if f.Sha256Checksum != "" {
		entry.ContentHash = strings.ToLower(f.Sha256Checksum)
		entry.ETag = "sha256:" + entry.ContentHash
	} else if f.Md5Checksum != "" {
		entry.ETag = "md5:" + strings.ToLower(f.Md5Checksum)
	} else {
		entry.ETag = fmt.Sprintf("sz%d-mt%d", entry.Size, modTime.UTC().UnixNano())
	}
	return entry
}
